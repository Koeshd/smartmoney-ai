"""Telegram research alerts driven by the same Random Forest replay as the chart."""

import asyncio
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess

import rf_cloud_eval
from operations import signal_id


FRAMES = (1, 3, 5)
MINUTE = 60_000
LIVE_BARS = 350
ANCHORS = ('RSI','MFI','스토캐스틱','표준점수')
ANCHOR_LOOKBACK = 2400
ANCHOR_REVIEW_SECONDS = 3600
ANCHOR_MIN_PER_PERIOD = 15
ANCHOR_MIN_WIN_GAIN = .03
WS_CONFIRMED_SOURCES = frozenset(('ws', 'ws_price', 'ws_backup'))
RECOVERY_GRACE_MS = 16_000
MODEL_CONFIG = dict(anchor='RSI', anchorLen=14, trendLen=20, momLen=10, lookback=60,
                    numTrees=30, numTreesReg=20, probThreshold=.60, signalCooldown=10,
                    adaptiveOn=True, adaptLookback=5, adaptMaxBoost=.08, atrMultTP=2,
                    atrMultSL=2, tpSlLen=14, lineLookback=20, adxFilterOn=False,
                    adxLen=14, adxThreshold=25)

OBSERVATION_KEY = 'ops_rf:'
CLOUD_MARK = '⭐⭐⭐ 구름 필터 일치 ⭐⭐⭐'   # second body line of an RF alert the leading cloud agrees with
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


def calculate(frames, anchors=None, *, cloud_trial=False):
    payload=dict(config=MODEL_CONFIG,frames=frames,anchors=anchors or {})
    if cloud_trial:
        payload['cloud_bonus']=rf_cloud_eval.BONUS_POINTS
    return run_model('--survey',payload,12)


def compare_anchors(frames):
    return run_model('--anchors',dict(config=MODEL_CONFIG,frames=frames,anchors=ANCHORS,warmup=LIVE_BARS),25)


def anchor_period(block=None):
    block=block or {}
    n,wins=block.get('n',0),block.get('wins',0)
    enough=n>=ANCHOR_MIN_PER_PERIOD
    return dict(n=n,wins=wins,win=wins/n if enough else None,
                mean=block['pnl']/n/100 if enough else None)


def anchor_review(window,current,at,validated_end):
    candidates={}
    for anchor in ANCHORS:
        blocks=(window or {}).get('candidates',{}).get(anchor,[])
        fit,holdout=blocks if len(blocks)==2 else (None,None)
        candidates[anchor]=dict(fit=anchor_period(fit),holdout=anchor_period(holdout))
    fit_pick=None
    selected=current
    baseline_fit=candidates[current]['fit']
    if not window:
        status='awaiting_bars'
    elif baseline_fit['win'] is None or all(r['fit']['win'] is None for a,r in candidates.items() if a!=current):
        status='insufficient_fit'
    else:
        fit_leaders=[(anchor,report['fit']) for anchor,report in candidates.items() if anchor!=current
                     and report['fit']['win'] is not None and report['fit']['mean']>0
                     and report['fit']['win']>=baseline_fit['win']+ANCHOR_MIN_WIN_GAIN]
        if fit_leaders:
            fit_pick=max(fit_leaders,key=lambda leader:(leader[1]['win'],leader[1]['mean']))[0]
        status='fit_no_gain'
    if fit_pick:
        candidate=candidates[fit_pick]['holdout']
        baseline=candidates[current]['holdout']
        if candidate['win'] is None or baseline['win'] is None:
            status='insufficient_holdout'
        elif window['holdout_start']<validated_end:
            status='holdout_reused'
        else:
            validated_end=window['end']
            if (candidate['win']>=baseline['win']+ANCHOR_MIN_WIN_GAIN and candidate['mean']>0
                    and candidate['mean']>=baseline['mean']):
                selected=fit_pick
                status='promoted'
            else:
                status='holdout_failed'
    active=candidates[selected]['holdout']
    return dict(at=at,n=active['n'],win=active['win'],fit_start=(window or {}).get('fit_start'),
                holdout_start=(window or {}).get('holdout_start'),end=(window or {}).get('end'),
                fit_pick=fit_pick,incumbent=current,selected=selected,status=status,
                candidates=candidates,validated_end=validated_end)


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
        self.anchor_validated_end = {}
        self.error = ''
        self.cloud_error = ''

    def set_notification_frames(self, frames, at):
        for tf in frames:
            if tf not in self.notify_frames:
                self.enabled_at[tf] = at
        self.notify_frames = frames

    def load_anchors(self, db):
        saved=dict(db.execute("SELECT k,v FROM meta922 WHERE k IN ('rf_auto_anchor','rf_anchor_state','rf_anchor_validated_end')"))
        try:
            ends=json.loads(saved.get('rf_anchor_validated_end','{}'))
            if isinstance(ends,dict):
                self.anchor_validated_end={tf:ends[str(tf)] for tf in FRAMES
                                           if type(ends.get(str(tf))) is int and ends[str(tf)]>0}
        except (ValueError,TypeError):
            self.anchor_validated_end={}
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

    def change_anchor(self,e,tf,anchor,at,holdout=None):
        previous=self.anchor_for(tf)
        if anchor==previous:
            return False
        close=at//(tf*MINUTE)*tf*MINUTE
        self.anchor_state[tf]=dict(anchor=anchor,previous=self.anchor_for(tf,close),at=at)
        if tf in self.notify_frames and e.research_alerts['rf']:
            body=f'기준 지표 변경 · {self.symbol} · {tf}분\n{previous} → {anchor}'
            if holdout:
                body+=f'\n독립 검증 모의 승률 {holdout["win"]:.1%} · {holdout["n"]}건'
            e.queue_research('rf',body+'\n다음 확정봉부터 적용')
        return True

    def save_anchor_state(self, e):
        e.db.executemany("INSERT OR REPLACE INTO meta922(k,v) VALUES(?,?)",
                         [('rf_anchor_state',json.dumps(self.anchor_state)),
                          ('rf_anchor_validated_end',json.dumps(self.anchor_validated_end))])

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
        comparisons=await asyncio.to_thread(compare_anchors,frames) if frames else {}
        if self.anchor_revision!=revision:
            return
        at=clock()
        updated=False
        with e.db:
            for tf in FRAMES:
                validated_end=self.anchor_validated_end.get(tf,0)
                review=anchor_review(comparisons.get(str(tf)),self.anchor_for(tf),at,validated_end)
                choice=review['selected']
                if self.change_anchor(e,tf,choice,at,review['candidates'][choice]['holdout']):
                    updated=True
                self.anchor_review[tf]=review
                if review['validated_end']!=validated_end:
                    self.anchor_validated_end[tf]=review['validated_end']
                    updated=True
            if updated:self.save_anchor_state(e)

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
        results = await asyncio.to_thread(calculate, frames, anchors, cloud_trial=True)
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
                result = results[str(tf)]
                signal = result['signal'] if result and 'signal' in result else result
                cloud = None
                if result and 'trial' in result and result['trial']:
                    try:
                        cloud = rf_cloud_eval.capture(e.db,tf,rows,result['trial'],finished)
                        self.cloud_error=''
                    except (ValueError,TypeError,KeyError,sqlite3.Error):
                        self.cloud_error='RF 구름 비교 기록 대기'
                if signal:
                    # 구름 필터: the leading cloud, confirmed on an earlier closed bar, points the same way.
                    agree = bool(cloud and cloud['filter'] and cloud['s'] == bar['s'] and cloud['side'] == signal.get('side'))
                    self._observe(e, tf, bar, signal, finished, alert_time, anchors[tf], cloud_filter=agree)
                checked[tf] = stamp
        self.checked.update(checked)
        self.checked_after_ms.update({tf:finished-stamp-tf*MINUTE for tf,stamp in checked.items()})
        self.error = ''

    def _observe(self, e, tf, bar, signal, at, alert_time, anchor=None, cloud_filter=False):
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
        special = (f'{CLOUD_MARK}\n☁️ 선행 구름도 같은 방향 · 특별 신호\n' if cloud_filter else '')
        body = (f'{direction} · {self.symbol} · {tf}분\n{special}'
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
