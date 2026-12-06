"""Closed 3-minute price and verified Bybit flow studies."""

from statistics import fmean


STEP = 180_000
BASE = 20
RETEST = 5
RECOVERY = 3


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
                marks['breakout'] = dict(kind='breakout', result='retest', side=side, level=level, flow=support)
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
