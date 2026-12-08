"""Telegram research alerts driven by the same Random Forest replay as the chart."""

import asyncio
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess

from operations import signal_id


FRAMES = (1, 3, 5)
MINUTE = 60_000
LIVE_BARS = 350
ANCHORS = ('RSI','MFI','스토캐스틱','표준점수')
ANCHOR_LOOKBACK = 2400
ANCHOR_REVIEW_SECONDS = 3600
ANCHOR_MIN_PER_PERIOD = 15
WS_CONFIRMED_SOURCES = frozenset(('ws', 'ws_price', 'ws_backup'))
RECOVERY_GRACE_MS = 16_000
MODEL_CONFIG = dict(anchor='RSI', anchorLen=14, trendLen=20, momLen=10, lookback=60,
                    numTrees=30, numTreesReg=20, probThreshold=.60, signalCooldown=10,
                    adaptiveOn=True, adaptLookback=5, adaptMaxBoost=.08, atrMultTP=2,
                    atrMultSL=2, tpSlLen=14, lineLookback=20, adxFilterOn=False,
                    adxLen=14, adxThreshold=25)

OBSERVATION_KEY = 'ops_rf:'
ALERT_HEADING = re.compile(r'(🟢 LONG \(롱\)|🔴 SHORT \(숏\)) · (?:BTC|ETH)USDT · ([135])분')


def parse_notification_frames(value):
    if not isinstance(value,list) or any(type(tf) is not int or tf not in FRAMES for tf in value):
        raise ValueError('RF 알림 시간봉')
    if len(set(value))!=len(value):
        raise ValueError('RF 알림 시간봉 중복')
    return tuple(tf for tf in FRAMES if tf in value)


def observation(stamp, tf, side, at):
    return dict(s=stamp, tf=tf, side=side, at=at, groups=[f'rf_{tf}'],
                id=signal_id('rf', stamp, tf, side))


def evaluation_records(db, since, end, prefix, alert_time):
    """Include earlier alerts only when their timestamp matches the recorded observation."""
    first = max(0, since-max(FRAMES)*MINUTE)
    records = {}
    for (payload,) in db.execute('SELECT v FROM meta922 WHERE k>=? AND k<?',
                                 (f'{OBSERVATION_KEY}{first:013d}:', f'{OBSERVATION_KEY}{end:013d}:')):
        record = json.loads(payload)
        if since <= record['at'] <= end:
            records[record['id']] = record
    alerts = {}
    for at,msg,status in db.execute('SELECT at,msg,status FROM outbox WHERE at BETWEEN ? AND ? AND msg LIKE ? ORDER BY id',
                                    (since,end,prefix+'%')):
        lines = msg.splitlines()
        heading = ALERT_HEADING.fullmatch(lines[0].removeprefix(prefix))
        if not heading or len(lines)<2:
            continue
        tf = int(heading[2])
        stamp = (at//(tf*MINUTE)-1)*tf*MINUTE
        if lines[1] != alert_time(stamp,tf)+' · 확정봉':
            continue
        item = observation(stamp,tf,1 if heading[1].startswith('🟢') else -1,at)
        records.setdefault(item['id'],item)
        alerts[item['id']] = status
    return list(records.values()), alerts


def run_model(mode, payload, timeout):
    engine = Path(__file__).with_name('rf-forest.js')
    result = subprocess.run([os.environ.get('RF_NODE', 'node'), str(engine), mode], input=json.dumps(payload),
                            capture_output=True, encoding='utf8', timeout=timeout, check=True)
    return json.loads(result.stdout)


def calculate(frames, anchors=None):
    return run_model('--survey',dict(config=MODEL_CONFIG,frames=frames,anchors=anchors or {}),12)


def compare_anchors(frames):
    return run_model('--anchors',dict(config=MODEL_CONFIG,frames=frames,anchors=ANCHORS,warmup=LIVE_BARS),25)


def choose_anchor(results, current):
    def qualified(blocks):
        return len(blocks)==2 and all(block['n']>=ANCHOR_MIN_PER_PERIOD for block in blocks)
    def win_rate(blocks):
        return sum(block['wins'] for block in blocks)/sum(block['n'] for block in blocks)
    baseline=results.get(current,[])
    if not qualified(baseline):
        return current
    contenders=[anchor for anchor in ANCHORS if anchor!=current and qualified(results.get(anchor,[]))
                and sum(block['pnl'] for block in results[anchor])>0
                and win_rate(results[anchor])>=win_rate(baseline)+.03
                and all(a['wins']*b['n']>=b['wins']*a['n'] for a,b in zip(results[anchor],baseline))]
    return max(contenders,key=lambda anchor:win_rate(results[anchor]),default=current)


class Alerts:
    def __init__(self, since, symbol='BTCUSDT'):
        self.since = since
        self.notify_since = since
        self.notify_frames = FRAMES
        self.enabled_at = {}
        self.symbol = symbol
        self.checked = {}
        self.checked_after_ms = {}
        self.wake = asyncio.Event()
        self.anchor_wake = asyncio.Event()
        self.auto_anchor = False
        self.anchor_revision = 0
        self.anchor_state = {}
        self.anchor_review = {}
        self.error = ''

    def set_notification_frames(self, frames, at):
        for tf in frames:
            if tf not in self.notify_frames:
                self.enabled_at[tf] = at
        self.notify_frames = frames

    def load_anchors(self, db):
        saved=dict(db.execute("SELECT k,v FROM meta922 WHERE k IN ('rf_auto_anchor','rf_anchor_state')"))
        self.auto_anchor=saved.get('rf_auto_anchor')=='1'
        if self.auto_anchor:
            try:
                choices=json.loads(saved.get('rf_anchor_state','{}'))
                self.anchor_state={tf:choices[str(tf)] for tf in FRAMES if str(tf) in choices
                                   and choices[str(tf)]['anchor'] in ANCHORS}
            except (KeyError,ValueError,TypeError):
                self.anchor_state={}

    def anchor_for(self, tf, close=None):
        choice=self.anchor_state.get(tf)
        if choice is None:
            return MODEL_CONFIG['anchor']
        if close is not None and close<=choice['at']:
            return choice['previous']
        return choice['anchor']

    def change_anchor(self, e, tf, anchor, at, blocks=None):
        previous=self.anchor_for(tf)
        if anchor==previous:
            return
        close=at//(tf*MINUTE)*tf*MINUTE
        self.anchor_state[tf]=dict(anchor=anchor,previous=self.anchor_for(tf,close),at=at)
        if tf in self.notify_frames and e.research_alerts['rf']:
            body=f'기준 지표 변경 · {self.symbol} · {tf}분\n{previous} → {anchor}'
            if blocks:
                n=sum(block['n'] for block in blocks)
                wins=sum(block['wins'] for block in blocks)
                body+=f'\n최근 모의 승률 {wins/n:.1%} · {n}건'
            e.queue_research('rf',body+'\n다음 확정봉부터 적용')

    def save_anchor_state(self, e):
        e.db.execute("INSERT OR REPLACE INTO meta922(k,v) VALUES('rf_anchor_state',?)",
                     (json.dumps(self.anchor_state),))

    def set_auto_anchor(self, e, enabled, at):
        if self.auto_anchor==enabled:
            return
        with e.db:
            e.db.execute("INSERT OR REPLACE INTO meta922(k,v) VALUES('rf_auto_anchor',?)",(str(int(enabled)),))
            if not enabled:
                for tf in FRAMES:
                    self.change_anchor(e,tf,MODEL_CONFIG['anchor'],at)
                self.save_anchor_state(e)
        self.auto_anchor=enabled
        self.anchor_revision+=1
        self.anchor_review={}
        self.anchor_wake.set()

    async def review_anchors(self,e,clock):
        if not self.auto_anchor:
            return
        revision=self.anchor_revision
        cutoff=clock()-RECOVERY_GRACE_MS
        frames={}
        for tf in FRAMES:
            rows=e.rows(tf,cutoff,ANCHOR_LOOKBACK)
            if len(rows)>=2*LIVE_BARS and cutoff-rows[-1]['s']<3*tf*MINUTE:
                frames[tf]=[{k:r[k] for k in ('s','o','h','l','c','v')} for r in rows]
        if not frames:
            return
        comparisons=await asyncio.to_thread(compare_anchors,frames)
        if self.anchor_revision!=revision:
            return
        at=clock()
        with e.db:
            for key,results in comparisons.items():
                tf=int(key)
                choice=choose_anchor(results,self.anchor_for(tf))
                blocks=results.get(choice,[])
                self.change_anchor(e,tf,choice,at,blocks)
                n=sum(b['n'] for b in blocks)
                enough=len(blocks)==2 and all(b['n']>=ANCHOR_MIN_PER_PERIOD for b in blocks)
                self.anchor_review[tf]=dict(n=n,win=(sum(b['wins'] for b in blocks)/n if enough else None),at=at)
            self.save_anchor_state(e)

    async def selector_loop(self,e,clock):
        while True:
            self.anchor_wake.clear()
            try:
                await self.review_anchors(e,clock)
            except (OSError,ValueError,TypeError,KeyError,subprocess.SubprocessError,sqlite3.Error):
                wait=60
            else:
                wait=ANCHOR_REVIEW_SECONDS
            try:
                await asyncio.wait_for(self.anchor_wake.wait(),timeout=wait)
            except TimeoutError:
                pass

    async def tick(self, e, clock, alert_time):
        t = clock()
        if not (e.connected and e.ack and 0 <= t-e.last < 30000):
            return
        frames = {}
        for tf in FRAMES:
            step = tf * MINUTE
            close = t // step * step
            stamp = close-step
            if close <= self.since or t-close >= MINUTE or self.checked.get(tf, -1) >= stamp:
                continue
            rows = e.contiguous(tf, close, LIVE_BARS)
            if len(rows) < MODEL_CONFIG['lookback'] + MODEL_CONFIG['trendLen']:
                continue
            if t-close < RECOVERY_GRACE_MS and rows[-1].get('source') not in WS_CONFIRMED_SOURCES:
                continue
            frames[tf] = [{k:r[k] for k in ('s','o','h','l','c','v')} for r in rows]
        if not frames:
            return
        since = self.since
        anchors={tf:self.anchor_for(tf,rows[-1]['s']+tf*MINUTE) for tf,rows in frames.items()}
        results = await asyncio.to_thread(calculate, frames, anchors)
        finished = clock()
        if (self.since != since or not e.connected or not e.ack
                or not 0 <= finished-e.last < 30000):
            return
        checked = {}
        with e.db:
            for tf, rows in frames.items():
                bar = rows[-1]
                stamp = bar['s']
                if finished-stamp-tf*MINUTE >= MINUTE:
                    continue
                signal = results[str(tf)]
                if signal:
                    self._observe(e, tf, bar, signal, finished, alert_time, anchors[tf])
                checked[tf] = stamp
        self.checked.update(checked)
        self.checked_after_ms.update({tf:finished-stamp-tf*MINUTE for tf,stamp in checked.items()})
        self.error = ''

    def _observe(self, e, tf, bar, signal, at, alert_time, anchor=None):
        stamp, side = bar['s'], signal['side']
        price, tp, sl, score = (signal[k] for k in ('entry','tp','sl','probability'))
        if (signal['s'] != stamp or side not in (1, -1) or price != bar['c']
                or not all(math.isfinite(v) for v in (price,tp,sl,score)) or not 0 <= score <= 1
                or min(price,tp,sl) <= 0 or side*(tp-price) <= 0 or side*(price-sl) <= 0):
            raise ValueError('Random Forest signal contract')
        anchor=anchor or self.anchor_for(tf,stamp+tf*MINUTE)
        record = dict(observation(stamp,tf,side,at),anchor=anchor)
        saved = e.db.execute('INSERT OR IGNORE INTO meta922(k,v) VALUES(?,?)',
                             (f'{OBSERVATION_KEY}{stamp:013d}:{tf}',json.dumps(record))).rowcount
        if (not saved or not e.telegram or not e.research_alerts['rf'] or tf not in self.notify_frames
                or stamp+tf*MINUTE <= max(self.notify_since,self.enabled_at.get(tf,0))):
            return
        key = f'rf_alert_last_{tf}'
        previous = e.db.execute('SELECT v FROM meta922 WHERE k=?',(key,)).fetchone()
        if previous and int(previous[0]) >= stamp:
            return
        direction = '🟢 LONG (롱)' if side == 1 else '🔴 SHORT (숏)'
        body = (f'{direction} · {self.symbol} · {tf}분\n'
                f'{alert_time(stamp,tf)} · 확정봉\n모델 점수 {score:.1%} · 기준 {anchor}\n\n'
                f'📍 진입가 {price:,.2f}\n🎯 목표가 {tp:,.2f}\n🛑 손절가 {sl:,.2f}\n신호 ID {record["id"]}')
        if e.queue_research('rf', body):
            e.db.execute('INSERT OR REPLACE INTO meta922(k,v) VALUES(?,?)',(key,str(stamp)))

    async def loop(self, e, clock, alert_time):
        while True:
            self.wake.clear()
            try:
                await self.tick(e, clock, alert_time)
            except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError, sqlite3.Error):
                self.error = '서버 계산 재시도 중'
                await asyncio.sleep(15)
            else:
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout=3)
                except TimeoutError:
                    pass
