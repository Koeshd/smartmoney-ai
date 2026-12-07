"""Prospective evaluation of final-direction policies."""

from collections import Counter
import json
from statistics import fmean

from operations import MINUTE, signal_id


FRAMES = (1, 3, 5)
DAY = 1440 * MINUTE


def challenger_side(decision):
    # Use only experts admitted to the existing live decision process.
    model_votes = {decision['models'].get(name) for name in ('price','structure','flow')} & {-1,1}
    if len(model_votes) != 1:
        return 0
    side = next(iter(model_votes))
    market = decision['market']
    supporting = (market.get('spot'),market.get('interest'),market.get('liquidation'))
    if (market.get('futures') != side or side not in supporting or -side in supporting
            or decision['models'].get('combined') == -side or market.get('premium') == side):
        return 0
    return side


def latest_frame(db, tf):
    row = db.execute('SELECT v FROM meta922 WHERE k=?',(f'terminal_trial_{tf}',)).fetchone()
    return json.loads(row[0]) if row else []


def save(db,tf,stamp,t,stage,reason,reference,challenger):
    key = f'terminal_trial_{tf}'
    with db:
        history = latest_frame(db,tf)
        if history and history[-1]['s'] >= stamp:
            return
        rows = [row for row in history if row['at'] >= t-DAY]
        rows.append(dict(s=stamp,at=t,stage=stage,reason=reason,
                         reference=reference,challenger=challenger))
        db.execute('INSERT OR REPLACE INTO meta922(k,v) VALUES(?,?)',(key,json.dumps(rows,ensure_ascii=False)))


def snapshot(db,t):
    records, gates = [], []
    for tf in FRAMES:
        recent = [row for row in latest_frame(db,tf) if row['at'] >= t-DAY]
        counts = Counter(row['stage'] for row in recent)
        gates.append(dict(tf=tf,n=len(recent),counts=dict(counts)))
        for row in recent:
            for policy in ('reference','challenger'):
                side = row[policy]
                if side:
                    name = f'direction_{policy}_{tf}'
                    records.append(dict(s=row['s'],at=row['at'],side=side,tf=tf,groups=[name],
                                        id=signal_id(name,row['s'],tf,side)))
    return records,gates


def save_levels(db, close, observed, levels):
    row = db.execute("SELECT v FROM meta922 WHERE k='terminal_level_checks'").fetchone()
    history = json.loads(row[0]) if row else []
    if history and history[-1]['close'] >= close:
        return
    graded = [dict(price=z['price'], side=z['side'], atr=z['atr'], reach=z['p'],
                   bounce=z['reaction']['bounce'], breakout=z['reaction']['breakout'])
              for z in levels if z['p'] is not None or z['reaction']['bounce'] is not None]
    if not graded:
        return
    recent = [item for item in history if item['observed'] >= observed-7*DAY]
    recent.append(dict(close=close, observed=observed, levels=graded))
    with db:
        db.execute("INSERT OR REPLACE INTO meta922(k,v) VALUES('terminal_level_checks',?)",
                   (json.dumps(recent),))


def level_results(db, bars, end, reaction):
    row = db.execute("SELECT v FROM meta922 WHERE k='terminal_level_checks'").fetchone()
    observations = json.loads(row[0]) if row else []
    by_time = {bar['s']:bar for bar in bars}
    scores = {key:[] for key in ('reach','bounce','breakout')}
    pending = missing = ambiguous = 0
    step = 3*MINUTE
    for item in observations:
        first = (item['observed']//step+1)*step
        if first+13*step > end:
            pending += len(item['levels'])
            continue
        window = [by_time.get(first+i*step) for i in range(13)]
        if any(bar is None for bar in window):
            missing += len(item['levels'])
            continue
        for level in item['levels']:
            touch = next((i for i,bar in enumerate(window[:10])
                          if (bar['h']>=level['price'] if level['side']==1 else bar['l']<=level['price'])), None)
            if level['reach'] is not None:
                scores['reach'].append((level['reach'],int(touch is not None)))
            if touch is None or level['bounce'] is None:
                continue
            movement = reaction(level,window[touch+1:touch+4])
            if movement == 'ambiguous':
                ambiguous += 1
                continue
            scores['bounce'].append((level['bounce'],int(movement=='bounce')))
            scores['breakout'].append((level['breakout'],int(movement=='break')))
    return dict(metrics={key:dict(n=len(items), average=fmean(p for p,_ in items) if items else None,
                                  observed=fmean(y for _,y in items) if items else None,
                                  brier=fmean((p-y)**2 for p,y in items) if items else None)
                         for key,items in scores.items()}, pending=pending, missing=missing, ambiguous=ambiguous)


def footprint(db, end, minutes=3):
    start=end-minutes*MINUTE
    samples = db.execute("""SELECT s,bin,profile FROM profile2000 WHERE s>=? AND s<?
                            AND grade IN ('strict','anchored_open') ORDER BY s""",(start,end)).fetchall()
    result = dict(start=start,end=end,minutes=minutes,verified=len(samples),levels=[],delta=None)
    if len(samples) != minutes:
        return result
    # Keep the coarsest stored bin. Every volume is allocated exactly once.
    width = max(row['bin'] for row in samples)
    bins = {}
    for row in samples:
        for price,(buy,sell) in json.loads(row['profile']):
            key = round(price/width)*width
            amounts = bins.setdefault(key,[0,0])
            amounts[0] += buy
            amounts[1] += sell
    result.update(width=width,delta=sum(buy-sell for buy,sell in bins.values()),
                  levels=[dict(price=p,buy=b,sell=s) for p,(b,s) in sorted(bins.items(),reverse=True)])
    return result
