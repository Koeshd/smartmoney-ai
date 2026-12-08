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


def calculate(frames):
    engine = Path(__file__).with_name('rf-forest.js')
    result = subprocess.run([os.environ.get('RF_NODE', 'node'), str(engine), '--survey'],
                            input=json.dumps(dict(config=MODEL_CONFIG, frames=frames)),
                            capture_output=True, encoding='utf8', timeout=12, check=True)
    return json.loads(result.stdout)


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
        self.error = ''

    def set_notification_frames(self, frames, at):
        for tf in frames:
            if tf not in self.notify_frames:
                self.enabled_at[tf] = at
        self.notify_frames = frames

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
        results = await asyncio.to_thread(calculate, frames)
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
                    self._observe(e, tf, bar, signal, finished, alert_time)
                checked[tf] = stamp
        self.checked.update(checked)
        self.checked_after_ms.update({tf:finished-stamp-tf*MINUTE for tf,stamp in checked.items()})
        self.error = ''

    def _observe(self, e, tf, bar, signal, at, alert_time):
        stamp, side = bar['s'], signal['side']
        price, tp, sl, score = (signal[k] for k in ('entry','tp','sl','probability'))
        if (signal['s'] != stamp or side not in (1, -1) or price != bar['c']
                or not all(math.isfinite(v) for v in (price,tp,sl,score)) or not 0 <= score <= 1
                or min(price,tp,sl) <= 0 or side*(tp-price) <= 0 or side*(price-sl) <= 0):
            raise ValueError('Random Forest signal contract')
        record = observation(stamp,tf,side,at)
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
                f'{alert_time(stamp,tf)} · 확정봉\n모델 점수 {score:.1%} · 기본 설정\n\n'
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
