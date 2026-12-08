"""Causal trend scores from similar, already resolved candle patterns."""

from collections import Counter, deque
from functools import lru_cache
from heapq import nsmallest
from math import isfinite, sqrt


HORIZON = 6
FEATURE_BARS = 18
MIN_SAMPLES = 60
MIN_PER_DIRECTION = 3
TRAIN_LIMIT = 192
NEIGHBORS = 21
CHART_POINTS = 64
DIRECTIONS = ('down', 'neutral', 'up')


def _candle(row, step, expected):
    stamp = row.get('s')
    if (type(stamp) is not int or stamp < 0 or stamp % step or row.get('forming')
            or (expected is not None and stamp > expected)):
        return None
    try:
        opening, high, low, close, volume = (float(row[key]) for key in ('o', 'h', 'l', 'c', 'v'))
    except (KeyError, ValueError, TypeError, OverflowError):
        return None
    if not (all(isfinite(value) for value in (opening, high, low, close, volume))
            and 0 < low <= min(opening, close) <= max(opening, close) <= high and volume >= 0):
        return None
    return stamp, opening, high, low, close, volume


def _clip(value):
    return max(-3.0, min(3.0, value))


def _features(window):
    close, volume = window[-1][3:5]
    range_mean = sum(row[5] for row in window) / FEATURE_BARS
    scale = max(range_mean, close * 1e-8)
    ceiling = max(row[1] for row in window)
    floor = min(row[2] for row in window)
    recent = list(window)[-5:]
    recent_range = sum(row[5] for row in recent) / len(recent)
    typical_volume = sum(row[4] for row in window) / FEATURE_BARS
    imbalance = sum(row[3] - row[0] for row in recent) / (len(recent) * scale)
    return (
        _clip((close - window[-4][3]) / (scale * sqrt(3))),
        _clip((close - window[-13][3]) / (scale * sqrt(12))),
        2.0 * (close - floor) / (ceiling - floor) - 1.0 if ceiling > floor else 0.0,
        _clip(imbalance),
        (volume - typical_volume) / (volume + typical_volume) if volume + typical_volume else 0.0,
        (recent_range - range_mean) / (recent_range + range_mean) if recent_range + range_mean else 0.0,
    ), scale


def _score(features, samples):
    def distance(sample):
        prior, _ = sample
        # Features are unitless; shorter-term price and volume differences receive less weight.
        return sum(weight * (a - b) ** 2 for a, b, weight in
                   zip(features, prior, (0.7, 1.0, 1.0, 0.8, 0.5, 0.8)))

    votes = dict.fromkeys(DIRECTIONS, 0.25)
    for sample in nsmallest(NEIGHBORS, reversed(samples), key=distance):
        votes[sample[1]] += 1.0 / (1.0 + distance(sample))
    total = sum(votes.values())
    scores = {direction: votes[direction] / total for direction in DIRECTIONS}
    first, second, _ = sorted(scores, key=scores.get, reverse=True)
    side = 0
    if scores[first] >= .48 and scores[first] - scores[second] >= .08:
        side = {'down': -1, 'neutral': 0, 'up': 1}[first]
    return side, scores


def build(rows, tf, *, expected=None):
    """Return the latest and recent scores, using only labels resolved by each origin."""
    step = tf * 60_000
    if step <= 0:
        raise ValueError('timeframe must be positive')
    candles = tuple(candle for row in rows if (candle := _candle(row, step, expected)) is not None)
    report = _replay(candles, tf, expected)
    return dict(report, scores=report['scores'].copy() if report['scores'] else None,
                points=[dict(point, scores=point['scores'].copy()) for point in report['points']])


def build_follow(rows, tf, *, expected=None):
    """Use the learned direction only when it agrees with the confirmed EMA trend."""
    rows = list(rows)
    forecast = build(rows, tf, expected=expected)
    points = {point['s']: point for point in forecast['points']}
    step = tf * 60_000
    fast = slow = None
    contiguous = 0
    last = previous_side = None
    trend = side = 0
    signals = []
    for row in rows:
        candle = _candle(row, step, expected)
        if candle is None:
            continue
        stamp, _, high, low, close, _ = candle
        if last is not None and stamp <= last:
            continue
        if last is None or stamp - last != step:
            fast = slow = close
            previous_side = None
            contiguous = 0
        previous_fast = fast
        fast += 2 / 13 * (close - fast)
        slow += 2 / 37 * (close - slow)
        contiguous += 1
        last = stamp
        trend = 0
        if contiguous >= 36:
            if close >= fast > slow and fast > previous_fast:
                trend = 1
            elif close <= fast < slow and fast < previous_fast:
                trend = -1
        point = points.get(stamp)
        side = trend if point and point['side'] == trend else 0
        if side and previous_side is not None and side != previous_side:
            signals.append(dict(s=stamp, side=side, price=low if side == 1 else high))
        previous_side = side if point else None
    forecast.pop('points')
    forecast['model_side'] = forecast['side']
    forecast['trend'] = trend if forecast['status'] != 'gap' else None
    forecast['side'] = side if forecast['status'] == 'ready' else None
    forecast['signals'] = signals
    return forecast


@lru_cache(maxsize=12)
def _replay(candles, tf, expected):
    step = tf * 60_000
    window = deque(maxlen=FEATURE_BARS)
    samples = deque(maxlen=TRAIN_LIMIT)
    pending = deque()
    counts = Counter()
    points = []
    last_stamp = previous_close = None
    start_scoring = max(0, len(candles) - CHART_POINTS)
    for index, (stamp, opening, high, low, close, volume) in enumerate(candles):
        if last_stamp is not None and stamp <= last_stamp:
            continue
        if last_stamp is not None and stamp - last_stamp != step:
            # Resolved samples remain useful, but no feature or target may span a missing candle.
            window.clear()
            pending.clear()
            previous_close = None
        anchor = close if previous_close is None else previous_close
        window.append((opening, high, low, close, volume, max(high, anchor) - min(low, anchor)))
        if pending and pending[0][0] == stamp:
            _, old_features, old_close, band = pending.popleft()
            move = close - old_close
            direction = 'up' if move > band else 'down' if move < -band else 'neutral'
            if len(samples) == TRAIN_LIMIT:
                counts[samples[0][1]] -= 1
            samples.append((old_features, direction))
            counts[direction] += 1
        if len(window) == FEATURE_BARS:
            features, scale = _features(window)
            pending.append((stamp + HORIZON * step, features, close, .6 * sqrt(HORIZON) * scale))
            if (index >= start_scoring and len(samples) >= MIN_SAMPLES
                    and all(counts[direction] >= MIN_PER_DIRECTION for direction in DIRECTIONS)):
                side, scores = _score(features, samples)
                points.append(dict(s=stamp, side=side, scores=scores))
        last_stamp, previous_close = stamp, close

    latest = points[-1] if points and points[-1]['s'] == last_stamp else None
    status = 'waiting' if last_stamp is None else 'ready' if latest else 'warming'
    if last_stamp is not None and expected is not None and last_stamp != expected:
        latest, status = None, 'gap'
    reason = None
    if status == 'warming':
        if len(window) < FEATURE_BARS:
            reason = f'연속 확정봉 부족 · {len(window)}/{FEATURE_BARS}봉'
        elif len(samples) >= MIN_SAMPLES:
            reason = '상승·중립·하락 중 일부 방향의 학습 표본 부족'
    return dict(status=status, tf=tf, horizon=HORIZON, samples=len(samples), min_samples=MIN_SAMPLES,
                s=last_stamp, reason=reason, side=latest['side'] if latest else None,
                scores=latest['scores'] if latest else None, points=points)
