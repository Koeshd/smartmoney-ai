"""Closed 3-minute price and verified Bybit flow studies."""

from statistics import fmean


STEP = 180_000
BASE = 20
RETEST = 5
RECOVERY = 3
HOUR = 20 * STEP


def trend_cloud(rows, step, *, first=0, expected=None, decision=None):
    """Contemporaneous range cloud formed only from closed, contiguous candles."""
    run = 0
    previous = None
    points = []
    for i, row in enumerate(rows):
        stamp = row['s']
        run = run+1 if previous is not None and stamp-previous==step else 1
        previous = stamp
        if run<52 or stamp<first:
            continue
        fast = _range_mid(rows[i-8:i+1])
        base = _range_mid(rows[i-25:i+1])
        span_b = _range_mid(rows[i-51:i+1])
        points.append((stamp,(fast+base)/2,span_b))
    result = dict(points=points,side=0,structure=0,confirmed=0,asof=None)
    if not points or points[-1][0]!=previous:
        result['reason']='연속 확정봉 '+str(run)+'/52'
        return result
    stamp,a,b = points[-1]
    price = rows[-1]['c']
    structure = 1 if a>b and price>a else -1 if a<b and price<a else 0
    result.update(asof=stamp+step,upper=max(a,b),lower=min(a,b),structure=structure)
    if expected is None:
        return result
    if stamp!=expected:
        result['reason']='최신 확정봉 수신 대기'
    elif decision is None:
        result['reason']='검증 AI 방향은 1·3·5분 지원'
    elif not structure:
        result['reason']='가격·구름 방향 합의 대기'
    else:
        models=decision.get('models',{})
        votes=[models.get(name) for name in ('price','structure','flow')]
        if -structure in votes or models.get('combined')==-structure:
            result['reason']='검증 AI와 구름 방향 불일치'
        elif structure in votes:
            result.update(side=structure,confirmed=votes.count(structure),reason='검증 AI와 구름 방향 일치')
        else:
            result['reason']='검증 AI 방향 대기'
    return result


def _range_mid(rows):
    return (max(row['h'] for row in rows)+min(row['l'] for row in rows))/2


def delta(flow):
    if not flow or flow['status'] not in ('ok', 'anchored_open'):
        return None
    buy, sell = flow['buy'], flow['sell']
    return None if buy is None or sell is None else buy - sell


def liquidations(flow):
    if not flow or flow['status'] not in ('ok', 'anchored_open'):
        return None
    long, short = flow['liq_long'], flow['liq_short']
    return None if long is None or short is None else (long, short)


def replay(bars, flows, first, end):
    results = []
    breakout = []
    shocks = []
    segment = []
    for bar in bars:
        stamp = bar['s']
        if stamp + STEP > end:
            break
        if segment and segment[-1]['s'] + STEP != stamp:
            segment.clear()
            breakout.clear()
            shocks.clear()
        index = len(segment)
        current = flows.get(stamp)
        pressure = delta(current)
        marks = {}
        live = []
        for age, side, level in breakout:
            if index - age > RETEST:
                continue
            touched = bar['l'] <= level if side == 1 else bar['h'] >= level
            if side * (bar['c'] - level) < 0:
                marks['breakout'] = dict(kind='breakout', result='failed', side=side, level=level)
            elif touched and side * (bar['c'] - level) > 0:
                support = None if pressure is None else side * pressure > 0
                marks['breakout'] = dict(kind='breakout', result='retest', side=side, level=level, flow=support,
                                         flow_direction=None if pressure is None else (pressure > 0)-(pressure < 0))
            else:
                live.append((age, side, level))
        breakout = live
        live = []
        for age, side, level, extreme in shocks:
            adverse = bar['l'] if side == 1 else bar['h']
            if index - age > RECOVERY or side * (adverse - extreme) < 0:
                continue
            if side * (bar['c'] - level) >= 0:
                support = None if pressure is None else side * pressure > 0
                marks['absorption'] = dict(kind='absorption', result='reclaim', side=side, level=level, flow=support)
            else:
                live.append((age, side, level, extreme))
        shocks = live
        if index >= BASE:
            history = segment[-BASE:]
            previous = history[-1]['c']
            upper = max(item['h'] for item in history)
            lower = min(item['l'] for item in history)
            if bar['c'] > upper:
                breakout.append((index, 1, upper))
            elif bar['c'] < lower:
                breakout.append((index, -1, lower))
            event = liquidations(current)
            prior = [liquidations(flows.get(item['s'])) for item in history]
            if event is not None and all(pair is not None for pair in prior):
                for side, column, extreme in ((1, 0, bar['l']), (-1, 1, bar['h'])):
                    amount = event[column]
                    if (amount >= max(50_000, 3 * fmean(pair[column] for pair in prior))
                            and amount > event[1 - column] and side * (extreme - previous) < 0):
                        shocks.append((index, side, previous, extreme))
        if stamp >= first:
            results.extend(dict(mark, s=stamp) for mark in marks.values())
        segment.append(bar)
    return results


def confluence(bars, flows, failures, first, end):
    """Combine anchored price, market regime, and observed trading flow."""
    segment = []
    latest_failure = None
    previous_anchor = previous_position = None
    previous_side = 0
    marks, points = [], []
    detail = {}
    for bar in bars:
        s = bar['s']
        if s + STEP > end:
            break
        if segment and segment[-1]['s'] + STEP != s:
            segment.clear()
            latest_failure = previous_anchor = previous_position = None
            previous_side = 0
        segment.append(bar)
        if s in failures:
            latest_failure = s
        recent_failure = latest_failure is not None and s - latest_failure < HOUR
        anchor = latest_failure if recent_failure else s // HOUR * HOUR
        span = (s - anchor) // STEP + 1
        window = segment[-span:] if len(segment) >= span else []
        volume = sum(b['v'] for b in window)
        if not volume:
            previous_anchor = previous_position = None
            previous_side = 0
            detail = {}
            continue
        vwap = sum((b['h'] + b['l'] + b['c']) * b['v'] for b in window) / (3 * volume)
        position = bar['c'] - vwap
        if s >= first:
            points.append(dict(s=s, anchor=anchor, price=vwap))
        trend = 0
        if len(segment) >= 11:
            prices = [b['c'] for b in segment[-11:]]
            displacement = prices[-1] - prices[0]
            travelled = sum(abs(y - x) for x, y in zip(prices, prices[1:]))
            if travelled and abs(displacement) >= max(.001 * prices[0], .35 * travelled):
                trend = 1 if displacement > 0 else -1
        entries = [flows.get(s - i * STEP) for i in range(4)]
        deltas = [delta(row) for row in entries]
        cvd = sum(deltas[:3]) if all(value is not None for value in deltas[:3]) else None
        oi = None
        if all(value is not None for value in deltas):
            now_oi, prior_oi = entries[0]['oi'], entries[-1]['oi']
            if now_oi is not None and prior_oi is not None and prior_oi > 0:
                oi = (now_oi - prior_oi) / prior_oi
        side = 0
        if len(segment) >= 11 and span >= 3 and oi is not None and oi > 0 and cvd:
            direction = 1 if cvd > 0 else -1
            crossing = (previous_anchor == anchor and previous_position is not None
                        and direction * previous_position <= 0)
            if direction * position > 0 and (trend == direction or (not trend and crossing)):
                side = direction
        if s >= first and side and side != previous_side:
            marks.append(dict(kind='confluence', result='aligned', side=side, s=s,
                              level=vwap, regime=trend, flow=True))
        previous_anchor, previous_position, previous_side = anchor, position, side
        detail = dict(s=s, vwap=vwap, regime=trend if len(segment) >= 11 else None,
                      cvd=cvd, oi=oi, side=side, anchor=anchor,
                      anchor_kind='failure' if recent_failure else 'hour')
    return dict(signals=marks, vwap=points, confluence=detail)
