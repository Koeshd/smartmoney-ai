"""Confirmed-bar KNN trend lines and directional background for the chart."""

from collections import deque
from dataclasses import asdict, dataclass
from heapq import nsmallest
from math import fsum, isclose, isfinite, isqrt
from typing import NamedTuple


DAY_MS = 86_400_000
PLOT_LIMIT = 900
CLASSIFIER_WINDOW = 10
MOVING_AVERAGES = frozenset(('sma', 'wma', 'ema', 'hma'))
PRICE_METHODS = MOVING_AVERAGES | {'hl2', 'vwap'}
TARGET_METHODS = MOVING_AVERAGES | {'price_action', 'volatility', 'vwap'}


@dataclass(frozen=True, slots=True)
class Settings:
    price: str = 'hl2'
    target: str = 'price_action'
    price_period: int = 5
    target_period: int = 5
    neighbors: int = 3
    smoothing: int = 50


def parse_settings(options):
    """Parse a chart request without accepting fractional periods or unknown keys."""
    raw = dict(options)
    defaults = asdict(Settings())
    if raw.keys() - defaults.keys() or len(raw) != len(options):
        raise ValueError('unknown or repeated navigator setting')

    chosen = {**defaults, **raw}
    if (not isinstance(chosen['price'], str) or chosen['price'] not in PRICE_METHODS
            or not isinstance(chosen['target'], str) or chosen['target'] not in TARGET_METHODS):
        raise ValueError('unknown navigator calculation method')
    for key, maximum in (('price_period', 200), ('target_period', 200),
                         ('neighbors', 200), ('smoothing', 500)):
        value = chosen[key]
        if isinstance(value, str) and 0 < len(value) <= 3 and value.isascii() and value.isdecimal():
            value = int(value)
        if type(value) is not int or not 2 <= value <= maximum:
            raise ValueError(f'{key} must be an integer from 2 to {maximum}')
        chosen[key] = value
    return Settings(**chosen)


class Candle(NamedTuple):
    stamp: int
    high: float
    low: float
    close: float
    volume: float


def _confirmed_candle(row, step, expected):
    stamp = row.get('s')
    if (type(stamp) is not int or stamp < 0 or stamp % step or row.get('forming')
            or expected is not None and stamp > expected):
        return None
    try:
        opening, high, low, close, volume = (float(row[key]) for key in ('o', 'h', 'l', 'c', 'v'))
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    if not (all(isfinite(value) for value in (opening, high, low, close, volume))
            and 0 < low <= min(opening, close) <= max(opening, close) <= high and volume >= 0):
        return None
    return Candle(stamp, high, low, close, volume)


def _average(values, period, method):
    if method == 'hma':
        values = tuple(values)
        short = _average(values, max(1, period // 2), 'wma')
        long = _average(values, period, 'wma')
        difference = (None if slow is None or fast is None else 2 * fast - slow
                      for fast, slow in zip(short, long))
        return _average(difference, isqrt(period), 'wma')

    factor = {'ema': 2 / (period + 1), 'rma': 1 / period}.get(method)
    divisor = period * (period + 1) / 2 if method == 'wma' else period
    prior = None
    window = deque(maxlen=period)
    total = weighted = 0.0
    output = []
    for value in values:
        if value is None:
            window.clear()
            total = weighted = 0.0
            prior = None
        elif factor is not None and (prior is not None or method == 'ema'):
            prior = value if prior is None else prior + factor * (value - prior)
        else:
            if len(window) == period:
                weighted -= total
                total -= window.popleft()
            window.append(value)
            total += value
            weighted += len(window) * value
            if len(window) == period:
                prior = (weighted if method == 'wma' else total) / divisor
        output.append(prior)
    return output


def _daily_vwap(candles, period):
    day = None
    complete = False
    weighted = volumes = 0.0
    output = []
    for index, candle in enumerate(candles):
        session = candle.stamp // DAY_MS
        if session != day:
            day = session
            weighted = volumes = 0.0
            complete = candle.stamp % DAY_MS == 0 and index >= period
        if complete:
            weighted += candles[index - period].close * candle.volume
            volumes += candle.volume
        output.append(weighted / volumes if volumes else None)
    return output


def _series(candles, method, period):
    if method == 'vwap':
        return _daily_vwap(candles, period)
    if method == 'hl2':
        return _average(((bar.high + bar.low) / 2 for bar in candles), period, 'sma')
    if method == 'volatility':
        true_ranges = [candles[0].high - candles[0].low]
        true_ranges.extend(max(bar.high, previous.close) - min(bar.low, previous.close)
                           for previous, bar in zip(candles, candles[1:]))
        return _average(true_ranges, 14, 'rma')
    return _average((bar.close for bar in candles), period, 'rma' if method == 'price_action' else method)


def _neighbor_means(values, targets, neighbors):
    lookback = max(neighbors, 30)
    output = []
    for index, target in enumerate(targets):
        if target is None:
            output.append(None)
            continue
        available = [value for value in reversed(values[max(0, index-lookback):index])
                     if value is not None]
        if len(available) < neighbors:
            output.append(None)
            continue
        nearest = available if len(available) == neighbors else nsmallest(
            neighbors, available, key=lambda value: abs(target - value))
        output.append(fsum(nearest) / neighbors)
    return output


def _side(current, previous):
    if current is None or previous is None:
        return None
    if isclose(current, previous, rel_tol=1e-12, abs_tol=1e-12):
        return 0
    return 1 if current > previous else -1


def _directional_votes(features, slopes):
    votes = [None] * len(features)
    for index in range(CLASSIFIER_WINDOW, len(features)):
        current = features[index]
        values = features[index-CLASSIFIER_WINDOW:index]
        labels = slopes[index-CLASSIFIER_WINDOW:index]
        if current is None or None in values or None in labels:
            continue
        closest = float('inf')
        vote = 0
        for value, label in zip(reversed(values), reversed(labels)):
            distance = abs(value - current)
            if distance < closest:
                closest = distance
                vote += label
        votes[index] = (vote > 0) - (vote < 0)
    return _average(votes, 3, 'wma')


def _plot_segment(candles, settings):
    values = _series(candles, settings.price, settings.price_period)
    targets = _series(candles, settings.target, settings.target_period)
    means = _neighbor_means(values, targets, settings.neighbors)
    fast = _average(means, 5, 'wma')
    slow = _average(means, settings.smoothing, 'rma')
    features = [None if value is None else (candle.close + value) / 2
                for candle, value in zip(candles, means)]
    slopes = [None] + [_side(current, previous) for previous, current in zip(slow, slow[1:])]
    votes = _directional_votes(features, slopes)
    for index, (candle, short, long, vote) in enumerate(zip(candles, fast, slow, votes)):
        prediction = None if vote is None else 1 if vote >= .5 else -1 if vote <= -.5 else 0
        yield {'s': candle.stamp, 'fast': short, 'slow': long,
               'side': _side(short, fast[index - 1]) if index else None,
               'prediction': prediction}


def build(rows, tf, settings, *, expected=None):
    """Calculate each point with confirmed information up to that candle only."""
    step = tf * 60_000
    if step <= 0:
        raise ValueError('timeframe must be positive')

    points = deque(maxlen=PLOT_LIMIT)
    segment = []
    for row in rows:
        candle = _confirmed_candle(row, step, expected)
        if candle is None:
            continue
        if segment:
            distance = candle.stamp - segment[-1].stamp
            if distance <= 0:
                continue
            if distance != step:
                points.extend(_plot_segment(segment, settings))
                segment = []
        segment.append(candle)
    if segment:
        points.extend(_plot_segment(segment, settings))

    last = points[-1] if points else None
    stamp = last['s'] if last else None
    direction = None
    if last is None:
        status = 'waiting'
    elif expected is not None and stamp != expected:
        status = 'gap'
    elif last['prediction'] is None:
        status = 'warming'
    else:
        status = 'ready'
        direction = last['prediction']
    return {'status': status, 'tf': tf, 's': stamp, 'settings': asdict(settings),
            'direction': direction, 'points': list(points)}
