"""Comparable zero-fee signal evaluation and read-only operational coverage."""

from collections import Counter, defaultdict
from math import fsum
from statistics import fmean


MINUTE = 60_000
WEEK = 7 * 24 * 60 * MINUTE


def signal_id(kind, stamp, tf, side, strategy=''):
    suffix = '-' + strategy if strategy else ''
    return f'{kind}-{stamp}-{tf}-{side}{suffix}'


def anchored_minute_candidates(trades, prior_close, minutes, offset, anchor):
    """Return all OHLCV candidates consistent with a confirmed parent bar."""
    if not trades or prior_close is None or any(row is None for i,row in enumerate(minutes) if i!=offset):
        return set()
    first_time,last_time=trades[0][0],trades[-1][0]
    opens={p for ts,p,_ in trades if ts==first_time}
    closes={p for ts,p,_ in trades if ts==last_time}
    if len(opens)!=1 or len(closes)!=1:
        return set()
    op,close=next(iter(opens)),next(iter(closes))
    low=min(row[1] for row in trades)
    high=max(row[1] for row in trades)
    volume=fsum(row[2] for row in trades)
    confirmed=set()
    for opening in {op,prior_close}:
        candidate=(opening,max(high,opening),min(low,opening),close,volume)
        parts=list(minutes)
        parts[offset]=candidate
        joined=(parts[0][0],max(row[1] for row in parts),min(row[2] for row in parts),
                parts[-1][3],fsum(row[4] for row in parts))
        if all(abs(a-b)<=1e-6 for a,b in zip(joined[:4],anchor[:4])) and abs(joined[4]-anchor[4])<=.00001:
            confirmed.add(candidate)
    return confirmed


def study_candidates(marks, stamp, observed, known):
    studies = {('confluence', 'aligned', 1): 'confluence_live',
               ('breakout', 'retest', -1): 'breakout_live'}
    records = []
    for mark in marks:
        kind = studies.get((mark['kind'], mark['result'], mark['side']))
        if mark['s'] != stamp or kind is None:
            continue
        ref = signal_id(kind, stamp, 3, mark['side'])
        if ref not in known:
            if kind == 'confluence_live':
                subtype = 'confluence_trend' if mark.get('regime') == 1 else 'confluence_cross'
            else:
                subtype = {-1:'breakout_flow_aligned',1:'breakout_flow_opposite',
                           0:'breakout_flow_neutral',None:'breakout_flow_missing'}[mark.get('flow_direction')]
            records.append(dict(s=stamp, at=observed, side=mark['side'], groups=[kind,subtype],
                                subtype=subtype, id=ref))
            known.add(ref)
    return records


def comparison_groups(groups, micro=None, side=None):
    """Use the same measured cohort and outcome for included and excluded candidates."""
    result = list(groups)
    if 'matched_bybit' in result and 'matched_external' not in result:
        result.append('matched_external_rejected')
    if 'matched_external' in result and 'matched_liquidity' not in result:
        result.append('matched_liquidity_rejected')
        if micro is not None and side in (-1,1):
            result.extend('matched_veto_'+key for key in ('large','wall') if micro.get(key)==-side)
    return result


def evaluate(candidate, prices, end, *, target=.003, stop=.003, limit_offset=0):
    """Enter at the first entire minute after observation, then use symmetric barriers."""
    start = (candidate['at'] // MINUTE + 1) * MINUTE
    finish = start + 15 * MINUTE
    if finish > end:
        return dict(status='pending')
    bars = [prices.get(t) for t in range(start, finish, MINUTE)]
    if any(bar is None for bar in bars):
        return dict(status='gap')
    side = candidate['side']
    entry = bars[0]['o']
    intrabar = False
    if limit_offset:
        limit = entry*(1-side*limit_offset)
        for i, row in enumerate(bars[:3]):
            if side*(row['o']-limit)<=0:
                entry = row['o']
                break
            if side*((row['l'] if side==1 else row['h'])-limit)<=0:
                entry = limit
                intrabar = True
                break
        else:
            return dict(status='unfilled',start=start,limit=limit)
        bars = bars[i:]
        start=bars[0]['s']
    tp, sl = entry * (1 + side * target), entry * (1 - side * stop)
    status, price, event = 'timeout', bars[-1]['c'], finish
    for bar in bars:
        top, bottom = (bar['h'], bar['l']) if side == 1 else (bar['l'], bar['h'])
        opened = bar['o']
        fail = side * (bottom - sl) <= 0
        hit = side * (top - tp) >= 0
        if intrabar:
            if hit:
                return dict(status='ambiguous', start=start, entry=entry, tp=tp, sl=sl)
            opened = entry
            intrabar = False
        if side * (opened - sl) <= 0:
            status, price = 'sl', opened
        elif side * (opened - tp) >= 0:
            status, price = 'tp', tp
        elif fail and hit:
            return dict(status='ambiguous', start=start, entry=entry, tp=tp, sl=sl)
        elif fail:
            status, price = 'sl', sl
        elif hit:
            status, price = 'tp', tp
        else:
            continue
        event = bar['s'] + MINUTE
        break
    return dict(status=status, start=start, entry=entry, tp=tp, sl=sl, exit=price,
                end=event, gross=side * (price - entry) / entry)


def summary(results):
    complete = sorted((r for r in results if r.get('gross') is not None),
                      key=lambda r: (r['end'], r['start']))
    streak = longest = 0
    equity = peak = drawdown = 0
    for result in complete:
        streak = streak + 1 if result['gross'] < 0 else 0
        longest = max(streak, longest)
        equity += result['gross']
        peak = max(peak,equity)
        drawdown = max(drawdown,peak-equity)
    return dict(candidates=len(results), evaluated=len(complete),
                pending=sum(r['status']=='pending' for r in results),
                unverified=sum(r['status'] in ('ambiguous','gap') for r in results),
                tp=sum(r['status']=='tp' for r in complete),
                sl=sum(r['status']=='sl' for r in complete),
                unfilled=sum(r['status']=='unfilled' for r in results),
                drawdown=drawdown if complete else None,
                mean=fmean(r['gross'] for r in complete) if complete else None,
                loss_streak=longest if complete else None)


def route_report(records,prices,end):
    routes = {'base':{},'reward':dict(target=.004,stop=.002),'limit':dict(limit_offset=.001)}
    groups = defaultdict(list)
    for record in records:
        for name in ('confluence_live','breakout_live'):
            if name in record['groups']:
                for route,settings in routes.items():
                    groups[name,route].append(evaluate(record,prices,end,**settings))
    return [dict(engine=name,route=route,**summary(results))
            for (name,route),results in sorted(groups.items())]


def report(candidates, prices, end):
    groups, trace = defaultdict(list), []
    for candidate in sorted(candidates, key=lambda item: item['at']):
        result = evaluate(candidate, prices, end)
        for group in comparison_groups(candidate['groups'],candidate.get('micro'),candidate['side']):
            groups[group, candidate['side']].append(result)
        trace.append(dict(candidate, outcome=result))
    return (
        [dict(engine=name, side=side, **summary(values)) for (name, side), values in sorted(groups.items())],
        trace[-30:][::-1],
    )


def missing_price_window(db, tf, end, count=350):
    step = tf * MINUTE
    start = end - count * step
    found = {row[0] for row in db.execute(
        'SELECT s FROM candles WHERE tf=? AND s>=? AND s<?', (tf, start, end))}
    missing = [stamp for stamp in range(start, end, step) if stamp not in found]
    return (missing[0], end, len(missing)) if missing else None


def coverage(db, end, count=20):
    output = []
    first = end // (5 * MINUTE) * (5 * MINUTE) - count * 5 * MINUTE
    minute_quality = dict(db.execute(
        "SELECT s,grade FROM quality1210 WHERE kind='flow' AND s>=? AND s<?", (first, end)))
    minute_states = dict(db.execute('SELECT s,status FROM flow1200 WHERE tf=1 AND s>=? AND s<?',
                                    (first, end)))
    for tf in (1, 3, 5):
        step = tf * MINUTE
        closed = end // step * step
        start = closed - count * step
        verified = {r['s']: r for r in db.execute(
            "SELECT s,oi FROM flow1200 WHERE tf=? AND s>=? AND s<? AND status IN ('ok','anchored_open')"
            " AND buy IS NOT NULL AND sell IS NOT NULL", (tf, start, closed))}
        price = {r[0] for r in db.execute(
            'SELECT s FROM candles WHERE tf=? AND s>=? AND s<?', (tf, start, closed))}
        times = list(range(start, closed, step))
        causes = Counter()
        for stamp in times:
            if stamp not in price:
                causes['price_missing'] += 1
            elif stamp in verified:
                if verified[stamp]['oi'] is None:
                    causes['oi_missing'] += 1
            else:
                missing = {minute_quality.get(s, minute_states.get(s, 'pending'))
                           for s in range(stamp, stamp + step, MINUTE)
                           if minute_states.get(s) not in ('ok', 'anchored_open')}
                causes.update(missing or {'aggregate_unverified'})
        output.append(dict(tf=tf, total=count, price=len(price), trades=len(verified),
                           oi=sum(row['oi'] is not None for row in verified.values()),
                           causes=dict(causes),
                           gaps=[s for s in times if s not in price][-5:]))
    return output
