"""Replay XGBoost setups against confirmed 1m prices with trading costs set to zero."""

import argparse
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
from statistics import fmean

import xgb_reversal


MINUTE = 60_000
DAY = 1_440 * MINUTE
STEP = 3 * MINUTE
LIMIT_RISK_FRACTION = 0.25
LIMIT_LIFETIME = 2 * STEP


@dataclass(frozen=True)
class Outcome:
    status: str
    until: int
    pnl: float | None = None
    tp1_first: bool = False


def simulate(plan, minutes, end, *, pullback=False):
    """Keep original TP/SL levels and resolve ambiguous same-minute hits adversely."""
    confirmed = plan['s'] + STEP
    # Railway evaluates the signal 16 seconds after the signal candle closes.
    # Use the first entire minute available after that check.
    first = confirmed + MINUTE
    expires = confirmed + xgb_reversal.FORWARD * STEP
    cancel = first + LIMIT_LIFETIME
    side = plan['side']
    original_stop = plan['sl']
    stop = original_stop
    tp1, tp3 = plan['tp1'], plan['tp3']
    reference = plan['entry']
    limit = reference + (original_stop - reference) * LIMIT_RISK_FRACTION
    entry = None
    tp1_first = False

    for stamp in range(first, expires, MINUTE):
        if entry is None and stamp >= cancel:
            return Outcome('unfilled', stamp - MINUTE)
        if stamp + MINUTE > end:
            return Outcome('window_end', stamp)
        row = minutes.get(stamp)
        if row is None:
            return Outcome('missing_minute', expires - MINUTE)

        opened, closed = row['o'], row['c']
        adverse, favorable = (row['l'], row['h']) if side == 1 else (row['h'], row['l'])
        if entry is None:
            if side * (opened - stop) <= 0 or side * (opened - tp1) >= 0:
                return Outcome('invalidated_before_entry', stamp)
            if pullback:
                if side * (adverse - limit) >= 0:
                    if side * (favorable - tp1) >= 0:
                        return Outcome('target_before_entry', stamp)
                    continue
                entry = limit
                if side * (opened - limit) > 0:
                    # A resting limit filled inside this minute. Its high/low in
                    # the favorable direction may precede the fill.
                    favorable = closed
            else:
                entry = opened

        stop_at_open = side * (opened - stop) <= 0
        tp3_at_open = side * (opened - tp3) >= 0
        if stop_at_open or (not tp3_at_open and side * (adverse - stop) <= 0):
            tp1_first = tp1_first or (not stop_at_open and side * (opened - tp1) >= 0)
            exit_price = opened if stop_at_open else stop
            status = 'stop' if stop == original_stop else 'protected_stop'
            return Outcome(status, stamp, side * (exit_price - entry) / entry, tp1_first)
        if tp3_at_open or side * (favorable - tp3) >= 0:
            return Outcome('tp3', stamp, side * (tp3 - entry) / entry, True)
        tp1_first = tp1_first or side * (favorable - tp1) >= 0
        if tp1_first and (stamp + MINUTE - confirmed) % STEP == 0:
            stop = reference
        if stamp + MINUTE == expires:
            return Outcome('timeout', stamp, side * (closed - entry) / entry, tp1_first)
    return Outcome('window_end', first)


def evaluate(marks, minutes, start, end, *, pullback=False):
    last = start - 1
    results = []
    exclusions = Counter()
    setups = 0
    for plan in marks:
        close = plan['s'] + STEP
        if close < start:
            continue
        if close >= end:
            break
        setups += 1
        if close + MINUTE <= last:
            exclusions['overlap'] += 1
            continue
        out = simulate(plan, minutes, end, pullback=pullback)
        last = out.until
        if out.pnl is None:
            exclusions[out.status] += 1
        else:
            results.append(out)

    returns = [out.pnl for out in results]
    gain = sum(value for value in returns if value > 0)
    loss = -sum(value for value in returns if value < 0)
    count = len(returns)
    target_hits = sum(out.tp1_first for out in results)
    winners = sum(value > 0 for value in returns)
    return dict(
        setups=setups,
        trades=count,
        tp1_first=target_hits,
        tp1_pct=round(100 * target_hits / count, 2) if count else None,
        winners=winners,
        win_pct=round(100 * winners / count, 2) if count else None,
        average_pct=round(100 * fmean(returns), 5) if returns else None,
        profit_factor=round(gain / loss, 3) if loss else None,
        per_setup_pct=round(100 * sum(returns) / setups, 5) if setups else None,
        exclusions=exclusions,
    )


def read_rows(path):
    with path.open(encoding='utf-8-sig') as stream:
        if path.suffix.lower() == '.jsonl':
            source = [json.loads(line) for line in stream if line.strip()]
        else:
            source = json.load(stream)
    rows = sorted(source, key=lambda row: row['s'])
    previous = None
    for row in rows:
        stamp = row['s']
        opened, high, low, closed, volume = (row[k] for k in ('o', 'h', 'l', 'c', 'v'))
        if not (isinstance(stamp, int) and stamp > 0 and stamp % MINUTE == 0 and stamp != previous
                and all(math.isfinite(v) for v in (opened, high, low, closed, volume))
                and 0 < low <= min(opened, closed) <= max(opened, closed) <= high and volume >= 0):
            raise ValueError(f'invalid or repeated candle at {stamp}')
        previous = stamp
    return rows


def iso(stamp):
    return datetime.fromtimestamp(stamp / 1000, timezone.utc).isoformat(timespec='minutes')


def main():
    from app import v20_aggregate, v20_load

    parser = argparse.ArgumentParser(description=__doc__)
    sources = parser.add_mutually_exclusive_group(required=True)
    sources.add_argument('--candles', type=Path, help='Confirmed 1m OHLCV JSON/JSONL')
    sources.add_argument('--snapshot', type=Path, help='Local SQLite research snapshot')
    parser.add_argument('--history', type=Path, help='Companion SQLite history for --snapshot')
    parser.add_argument('--window-days', type=int, default=14)
    parser.add_argument('--windows', type=int, default=4)
    args = parser.parse_args()
    if args.window_days <= 0 or args.windows <= 0:
        parser.error('evaluation windows must be positive')
    if args.snapshot and args.history is None:
        parser.error('--snapshot requires --history')

    rows = read_rows(args.candles) if args.candles else v20_load(
        args.snapshot, args.history, int(datetime.now(timezone.utc).timestamp() * 1000),
    )
    if not rows:
        parser.error('no confirmed candles')
    end = rows[-1]['s'] + MINUTE
    first = end - (args.windows * args.window_days * DAY)
    first = max(rows[0]['s'] + 2 * DAY, first)
    if first >= end:
        parser.error('at least two warm-up days and one evaluation candle are needed')
    minutes = {row['s']: row for row in rows}
    bounds = [first] + [
        t for i in range(args.windows - 1, 0, -1)
        if (t := end - i * args.window_days * DAY) > first
    ] + [end]
    print(json.dumps(dict(source_rows=len(rows), source_start=iso(rows[0]['s']), source_end=iso(end),
                          fee=0, slippage=0, funding=0, timeframe=3)), flush=True)
    bars = v20_aggregate(rows, 3)
    marks, _ = xgb_reversal.replay(bars, step=STEP, first=first - STEP)
    for left, right in zip(bounds, bounds[1:]):
        report = dict(start=iso(left), end=iso(right), candles=sum(left <= s < right for s in minutes))
        report['original'] = evaluate(marks, minutes, left, right)
        report['pullback'] = evaluate(marks, minutes, left, right, pullback=True)
        print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main()
