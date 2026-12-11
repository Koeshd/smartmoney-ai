"""Walk-forward harmonic reversal research from confirmed OHLCV candles."""

from collections import deque
from dataclasses import dataclass
from functools import lru_cache
from math import exp, isfinite, sqrt
from typing import NamedTuple


HORIZON = 12
MIN_SAMPLES = 40
MIN_PER_CLASS = 8
ATR_LENGTH = 20
PIVOT_RADII = (2, 4, 7)
PATTERN_LIMIT = 32
# How far outside a family's ratio band a leg may sit, in half-band widths (1 = inside the band).
BAND_TOLERANCE = 2.5
# Kept for older callers; patterns are no longer filtered by the learned score.
SCORE_MARGIN = 0.
# Share of drawn 1-minute patterns that reached +1 ATR before -1 ATR within HORIZON bars, Dec 2025 - Aug 2026
# (BTCUSDT 49.2%, ETHUSDT 49.6%). No learned score beat this base rate out of sample, so every pattern carries it.
HISTORICAL_RATE = .49

# B/XA, D/XA, CD/BC and CD/AB tolerances for OHLC swing high/low measurements.
# The common C/AB retracement band is checked separately.
FAMILIES = (
    ('gartley', '가틀리', ((.568, .668), (.726, .846), (1.12, 1.75), (.85, 1.30))),
    ('bat', '박쥐', ((.34, .55), (.826, .946), (1.55, 2.75), (.90, 1.65))),
    ('butterfly', '나비', ((.736, .836), (1.17, 1.37), (1.55, 2.75), (.95, 1.85))),
    ('crab', '크랩', ((.34, .66), (1.498, 1.738), (2.20, 3.85), (1.00, 4.75))),
)


class Candle(NamedTuple):
    s: int
    o: float
    h: float
    l: float
    c: float
    v: float


class Pivot(NamedTuple):
    s: int
    price: float
    kind: int


@dataclass(frozen=True)
class Geometry:
    points: tuple
    side: int
    features: tuple
    fit: float
    family: tuple | None

    @property
    def d(self):
        return self.points[-1].s


@dataclass
class Evaluation:
    expires: int
    entry: float
    atr: float
    geometry: Geometry
    score: float | None
    baseline: float
    train: bool
    validate: bool
    pattern: dict | None
    outcome: str = 'pending'


def _read_candle(row, step, expected):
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
    return Candle(stamp, opening, high, low, close, volume)


def _pivot(candles, index, radius, contiguous):
    if contiguous < radius * 2 + 1:
        return None
    center_index = index - radius
    center = candles[center_index]
    high = low = True
    for offset in range(1, radius + 1):
        older, newer = candles[center_index - offset], candles[center_index + offset]
        high = high and older.h < center.h >= newer.h
        low = low and older.l > center.l <= newer.l
        if not (high or low):
            return None
    if high == low:
        return None
    return Pivot(center.s, center.h if high else center.l, 1 if high else -1)


def _add_pivot(swings, pivot):
    if swings and swings[-1].kind == pivot.kind:
        if (pivot.price - swings[-1].price) * pivot.kind <= 0:
            return False
        swings.pop()
    swings.append(pivot)
    return len(swings) == 5


def _clip(value):
    return max(-1., min(1., value))


def _family(ratios, c_ratio):
    # Nearest-family distance is also an input for candidates outside the display bands.
    nearest = 0.
    match = None
    match_fit = 0.
    for key, name, bands in FAMILIES:
        deviations = tuple(abs(2 * value - low - high) / (high - low)
                           for value, (low, high) in zip(ratios, bands))
        fit = 1. / (1. + sum(deviations) / len(deviations))
        nearest = max(fit, nearest)
        if .34 <= c_ratio <= .94 and max(deviations) <= BAND_TOLERANCE and fit > match_fit:
            match, match_fit = (key, name), fit
    return match, match_fit if match else nearest


def _geometry(swings, candle, atr, older_close, typical_volume, step):
    points = tuple(swings)
    side = -points[-1].kind
    x, a, b, c, d = (point.price * side for point in points)
    if not (x < b < c < a and d < b):
        return None
    xa, ab, bc, cd = a - x, a - b, c - b, c - d
    b_ratio, c_ratio, d_ratio = ab / xa, bc / ab, (a - d) / xa
    if not (.12 <= b_ratio <= .97 and .1 <= c_ratio <= .98 and .40 <= d_ratio <= 2.25):
        return None
    duration = (points[-1].s - points[0].s) / step
    if duration > 125 or xa < atr:
        return None
    family, fit = _family((b_ratio, d_ratio, cd / bc, cd / ab), c_ratio)
    vol_sum = candle.v + typical_volume
    features = (
        1., 2 * fit - 1., _clip((b_ratio - .58) / .40), _clip((c_ratio - .56) / .46),
        _clip((d_ratio - 1.1) / .8), _clip(xa / (atr * sqrt(duration)) - 1.),
        _clip((side * candle.c - d) / (3 * atr)), _clip(side * (candle.c - older_close) / (4 * atr)),
        _clip((candle.v - typical_volume) / vol_sum) if vol_sum else 0.,
        float(side),
    )
    return Geometry(points, side, features, fit, family)


def _band(value_range, tolerance):
    low, high = value_range
    middle, half = (low + high) / 2, (high - low) / 2 * tolerance
    return middle - half, middle + half


def _forming(swings, candles, atr, step):
    """Patterns whose X, A, B and C are confirmed and whose D has not formed yet.

    For each family the D zone (PRZ) is where the D/XA, CD/BC and CD/AB bands overlap.
    A pattern is dropped once price makes a new C extreme or runs past the far side of the zone.
    """
    if not candles or atr <= 0:
        return []
    last = candles[-1]
    best = {}
    for scale, radius in zip(swings, PIVOT_RADII):
        if len(scale) < 4:
            continue
        points = tuple(scale)[-4:]
        side = points[-1].kind
        x, a, b, c = (point.price * side for point in points)
        if not (x < b < c < a):
            continue
        xa, ab, bc = a - x, a - b, c - b
        b_ratio, c_ratio = ab / xa, bc / ab
        if xa < atr or not .34 <= c_ratio <= .94 or (last.s - points[0].s) / step > 125:
            continue
        after = [candle for candle in candles if candle.s > points[-1].s]
        # Normalized: higher is towards C, lower is towards D.
        top_since = max(((candle.l if side == -1 else candle.h) * side for candle in after), default=None)
        low_since = min(((candle.h if side == -1 else candle.l) * side for candle in after), default=None)
        if top_since is not None and top_since > c:
            continue
        # D candidate: the first bar with the most extreme price since C (towards D). It becomes a pivot once
        # `radius` later bars have closed without going further.
        d_price = d_wait = d_s = None
        if after:
            towards = [(candle.h if side == -1 else candle.l) * side for candle in after]
            first = towards.index(min(towards))
            d_price = after[first].h if side == -1 else after[first].l
            d_s = after[first].s
            d_wait = max(0, radius - (len(after) - 1 - first))
        for key, name, bands in FAMILIES:
            b_low, b_high = _band(bands[0], BAND_TOLERANCE)
            if not b_low <= b_ratio <= b_high:
                continue
            d_low, d_high = _band(bands[1], BAND_TOLERANCE)
            bc_low, bc_high = _band(bands[2], BAND_TOLERANCE)
            ab_low, ab_high = _band(bands[3], BAND_TOLERANCE)
            near = min(a - d_low * xa, c - bc_low * bc, c - ab_low * ab, b)
            far = max(a - d_high * xa, c - bc_high * bc, c - ab_high * ab)
            if far >= near:
                continue
            if low_since is not None and low_since < far:
                continue
            fit = 1. / (1. + abs(2 * b_ratio - bands[0][0] - bands[0][1]) / (bands[0][1] - bands[0][0]))
            item = dict(
                id=f'{key}-{side}-{points[0].s}-{points[-1].s}', type=key, name=name, side=side,
                s=last.s, fit=fit, prz=sorted((near * side, far * side)),
                touched=low_since is not None and low_since <= near, radius=radius, d_price=d_price, d_wait=d_wait, d_s=d_s,
                points=[dict(label=label, s=point.s, price=point.price) for label, point in zip('XABC', points)],
            )
            if side not in best or fit > best[side]['fit']:
                best[side] = item
    return [best[side] for side in sorted(best, reverse=True)]


def _sigmoid(value):
    return 1. / (1. + exp(-max(-30., min(30., value))))


class OnlineClassifier:
    """Regularized logistic regression updated with matured examples."""

    def __init__(self):
        self.weights = [0.] * 10
        self.samples = self.positives = 0

    @property
    def ready(self):
        return (self.samples >= MIN_SAMPLES and self.positives >= MIN_PER_CLASS
                and self.samples - self.positives >= MIN_PER_CLASS)

    @property
    def baseline(self):
        return (self.positives + 1) / (self.samples + 2)

    def estimate(self, features):
        return _sigmoid(sum(weight * value for weight, value in zip(self.weights, features)))

    def learn(self, features, label):
        error = label - self.estimate(features)
        rate = .20 / sqrt(1. + self.samples / 120.)
        for index, value in enumerate(features):
            weight = self.weights[index]
            self.weights[index] = weight + rate * (error * value - .015 * weight)
        self.samples += 1
        self.positives += label


def _update_outcome(evaluation, candle):
    if evaluation.outcome != 'pending':
        return
    if evaluation.geometry.side == 1:
        favorable = candle.h - evaluation.entry
        adverse = evaluation.entry - candle.l
    else:
        favorable = evaluation.entry - candle.l
        adverse = candle.h - evaluation.entry
    if favorable >= evaluation.atr and adverse >= evaluation.atr:
        evaluation.outcome = 'ambiguous'
    elif favorable >= evaluation.atr:
        evaluation.outcome = 'reversed'
    elif adverse >= evaluation.atr:
        evaluation.outcome = 'failed'


def _close_out(evaluation, model, validation):
    if evaluation.outcome == 'pending':
        evaluation.outcome = 'expired'
    _write_outcome(evaluation, evaluation.outcome)
    if evaluation.outcome == 'ambiguous':
        return
    label = int(evaluation.outcome == 'reversed')
    if evaluation.validate and evaluation.score is not None:
        validation.append(((evaluation.score - label) ** 2, (evaluation.baseline - label) ** 2))
    if evaluation.train:
        model.learn(evaluation.geometry.features, label)


def _write_outcome(evaluation, outcome):
    if evaluation.pattern is not None:
        evaluation.pattern['outcome'] = outcome


def _pattern(geometry, candle, score, samples, atr=None):
    key, name = geometry.family
    return dict(
        id=f'{key}-{geometry.side}-{geometry.d}',
        type=key, name=name, side=geometry.side, confirmed_s=candle.s, entry=candle.c, atr=atr,
        score=score, samples=samples, fit=geometry.fit, outcome='pending',
        points=[dict(label=label, s=point.s, price=point.price)
                for label, point in zip('XABCD', geometry.points)],
    )


def _replay(candles, step):
    swings = [deque(maxlen=5) for _ in PIVOT_RADII]
    volatility, volumes = deque(maxlen=ATR_LENGTH), deque(maxlen=ATR_LENGTH)
    model, pending = OnlineClassifier(), []
    validation, patterns = [], deque(maxlen=PATTERN_LIMIT)
    seen_training, seen_matches = set(), set()
    contiguous = candidates = scored = 0
    atr_sum = volume_sum = atr = 0.
    previous = None
    for index, candle in enumerate(candles):
        if previous and candle.s - previous.s != step:
            for evaluation in pending:
                _write_outcome(evaluation, 'unobserved')
            pending.clear()
            for scale in swings:
                scale.clear()
            volatility.clear()
            volumes.clear()
            contiguous = 0
            atr_sum = volume_sum = 0.
            previous = None
        active = []
        for evaluation in pending:
            _update_outcome(evaluation, candle)
            if candle.s == evaluation.expires:
                _close_out(evaluation, model, validation)
            else:
                active.append(evaluation)
        pending = active
        contiguous += 1
        anchor = previous.c if previous else candle.o
        previous = candle
        true_range = max(candle.h, anchor) - min(candle.l, anchor)
        if len(volatility) == ATR_LENGTH:
            atr_sum -= volatility[0]
            volume_sum -= volumes[0]
        volatility.append(true_range)
        volumes.append(candle.v)
        atr_sum += true_range
        volume_sum += candle.v
        atr = atr_sum / len(volatility)
        formations = {}
        for scale, radius in zip(swings, PIVOT_RADII):
            pivot = _pivot(candles, index, radius, contiguous)
            if pivot is None or not _add_pivot(scale, pivot) or contiguous < ATR_LENGTH or atr <= 0:
                continue
            geometry = _geometry(scale, candle, atr, candles[index - 6].c, volume_sum / len(volumes), step)
            if geometry is not None:
                formations.setdefault(geometry.side, []).append(geometry)
        for group in formations.values():
            unseen = [g for g in group if (g.side, g.d) not in seen_training]
            train = max(unseen, key=lambda g: (bool(g.family), g.fit), default=None)
            if train is not None:
                seen_training.update((g.side, g.d) for g in unseen)
            matches = [g for g in group if g.family and (g.side, g.d) not in seen_matches]
            if matches:
                seen_matches.update((g.side, g.d) for g in matches)
                candidates += 1
                scored += model.ready
            match = max(matches, key=lambda g: g.fit, default=None)
            score = model.estimate(match.features) if match is not None and model.ready else None
            baseline = model.baseline
            pattern = None
            if match is not None:
                pattern = _pattern(match, candle, HISTORICAL_RATE, None, atr)
                patterns.append(pattern)
            expires = candle.s + HORIZON * step
            if match is not None:
                pending.append(Evaluation(expires, candle.c, atr, match, score, baseline,
                                          train is match, True, pattern))
            if train is not None and train is not match:
                pending.append(Evaluation(expires, candle.c, atr, train, None, baseline, True, False, None))
    forming = _forming(swings, candles, atr if contiguous >= ATR_LENGTH else 0., step) if candles else []
    # A forming pattern whose D candidate is already the D of a drawn pattern on the same side adds nothing.
    drawn = {(p['side'], p['points'][-1]['s']) for p in patterns}
    forming = [item for item in forming if (item['side'], item['d_s']) not in drawn]
    return model, validation, patterns, candidates, scored, forming


@lru_cache(maxsize=8)
def _report(candles, tf, expected):
    model, validation, patterns, candidates, scored, forming = _replay(candles, tf * 60_000)
    last = candles[-1].s if candles else None
    if last is None:
        status = 'waiting'
    elif expected is not None and last != expected:
        status = 'gap'
    else:
        status = 'ready'
    count = len(validation)
    return dict(
        status=status, tf=tf, s=last, horizon=HORIZON, samples=model.samples, min_samples=MIN_SAMPLES,
        candidates=candidates, scored=scored, patterns=tuple(patterns), forming=tuple(forming),
        validation=dict(scope='harmonic_matches', count=count,
                        model_brier=sum(value[0] for value in validation) / count if count else None,
                        baseline_brier=sum(value[1] for value in validation) / count if count else None),
    )


def build(rows, tf, *, expected=None):
    """Read-only replay, newest candle expects its open timestamp in milliseconds."""
    step = tf * 60_000
    if step <= 0:
        raise ValueError('timeframe must be positive')
    candles = []
    for row in rows:
        candle = _read_candle(row, step, expected)
        if candle is not None and (not candles or candle.s > candles[-1].s):
            candles.append(candle)
    report = _report(tuple(candles), tf, expected)
    return dict(report, validation=report['validation'].copy(),
                patterns=[dict(item, points=[point.copy() for point in item['points']]) for item in report['patterns']],
                forming=[dict(item, prz=list(item['prz']), points=[point.copy() for point in item['points']])
                         for item in report['forming']])
