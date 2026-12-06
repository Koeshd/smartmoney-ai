"""Causal research indicator for the direction of a short BTC price expansion."""

from collections import deque
from math import ceil
from statistics import fmean

from xgb_reversal import FEATURES, _fit, _predict


MINUTE = 60_000
STEP = 3 * MINUTE
HORIZON = 15 * MINUTE
LOOKBACK = 1_200
RETRAIN_EVERY = 120
RETRAIN_STEP = RETRAIN_EVERY * STEP
MIN_TRAIN = 300
MIN_SIDE = 20
MIN_SCORE = .15
MIN_MARGIN = .08
SCORE_WINDOW = 480
MIN_SCORE_HISTORY = 120
SCORE_PERCENTILE = .92
COOLDOWN = 3 * STEP


def first_hit(minutes, confirmed, distance):
    """Return the first direction and 1m bar start, or None if order is unknown."""
    # The signal becomes available partway through the first following minute.
    # Start at the next full minute and stop at the 15-minute boundary.
    rows = [minutes.get(stamp)
            for stamp in range(confirmed + MINUTE, confirmed + HORIZON, MINUTE)]
    if any(row is None for row in rows):
        return None
    entry = rows[0]["o"]
    upper, lower = entry + distance, entry - distance
    for row in rows:
        opened = row["o"]
        if opened >= upper:
            return 1, row["s"]
        if opened <= lower:
            return -1, row["s"]
        up, down = row["h"] >= upper, row["l"] <= lower
        if up and down:
            return None
        if up or down:
            return (1 if up else -1), row["s"]
    return 0, None


def _split_orders(points):
    orders = []
    for feature in range(FEATURES):
        indices = sorted(range(len(points)), key=lambda i: points[i][feature])
        values = [points[i][feature] for i in indices]
        splits = [(a + b) / 2 if a < b else None for a, b in zip(values, values[1:])]
        orders.append((indices[:-1], splits))
    return orders


def _train(samples, minutes, stamp):
    first = stamp - LOOKBACK * STEP
    cutoff = stamp - STEP - HORIZON
    points, directions = [], []
    for timestamp, point, distance in samples:
        if not first <= timestamp <= cutoff:
            continue
        outcome = first_hit(minutes, timestamp + STEP, distance)
        if outcome is not None:
            points.append(point)
            directions.append(outcome[0])
    count = len(points)
    if count < MIN_TRAIN or min(directions.count(1), directions.count(-1)) < MIN_SIDE:
        return None, count
    orders = _split_orders(points)
    models = tuple(
        _fit(points, [float(direction == side) for direction in directions], orders, classifier=True)
        for side in (1, -1)
    )
    return models, count


class Tracker:
    """Incremental chart replay with fitting at fixed UTC 3m bar anchors."""

    def __init__(self):
        self._last_stamp = None
        self._last_anchor = None
        self._model_anchor = None
        self._samples = deque()
        self._models = None
        self._n = 0
        self._last_signal = None
        self._scores = deque(maxlen=SCORE_WINDOW)
        self._reset_features()
        self._latest = self._status(None, "연속 확정봉 수집 중")

    def _reset_features(self):
        self._history = deque(maxlen=20)
        self._ranges = deque(maxlen=14)

    def _features(self, bar):
        previous = self._history[-1] if self._history else bar
        high, low, close = bar["h"], bar["l"], bar["c"]
        previous_close = previous["c"]
        self._ranges.append(max(high - low, abs(high - previous_close), abs(low - previous_close)))
        if len(self._history) < self._history.maxlen:
            self._history.append(bar)
            return None

        atr = fmean(self._ranges)
        average_volume = fmean(row["v"] for row in self._history)
        if atr <= 0 or average_volume <= 0:
            self._history.append(bar)
            return None
        recent = list(self._history)[-12:]
        range_low = min(row["l"] for row in recent)
        range_high = max(row["h"] for row in recent)
        location = (close - range_low) / (range_high - range_low) if range_high > range_low else .5
        point = (
            fmean(list(self._ranges)[-4:]) / atr,
            (close - self._history[-3]["c"]) / atr,
            location,
            bar["v"] / average_volume,
        )
        self._history.append(bar)
        return point, max(.003 * close, 1.5 * atr)

    def _status(self, stamp, reason, scores=(None, None)):
        return dict(ready=self._models is not None, n=self._n,
                    as_of=None if stamp is None else stamp + STEP, reason=reason,
                    long_score=scores[0], short_score=scores[1])

    def _refit(self, anchor, minutes):
        while self._samples and self._samples[0][0] < anchor - LOOKBACK * STEP:
            self._samples.popleft()
        self._last_anchor = anchor
        models, count = _train(self._samples, minutes, anchor)
        if models is not None:
            self._models, self._n = models, count
            self._model_anchor = anchor
        elif self._model_anchor is None or anchor - self._model_anchor >= 2 * RETRAIN_STEP:
            self._models, self._n = None, count
            self._model_anchor = None

    def _passes_gate(self, long, short):
        score = max(long, short)
        count = len(self._scores)
        required = ceil(count * SCORE_PERCENTILE)
        passes = (
            count >= MIN_SCORE_HISTORY and score >= MIN_SCORE
            and abs(long - short) >= MIN_MARGIN
            and sum(prior <= score for prior in self._scores) >= required
        )
        self._scores.append(score)
        return passes

    def _step(self, bar, minutes):
        stamp = bar["s"]
        if self._last_stamp is not None and stamp != self._last_stamp + STEP:
            self._reset_features()
        self._last_stamp = stamp
        features = self._features(bar)
        anchor = stamp - stamp % RETRAIN_STEP
        if anchor != self._last_anchor:
            self._refit(anchor, minutes)

        if features is None:
            self._latest = self._status(stamp, "연속 확정봉 수집 중")
            return None
        point, distance = features
        if bar["h"] - bar["l"] >= distance:
            self._latest = self._status(stamp, "이미 변동 기준 폭에 도달한 봉")
            return None
        self._samples.append((stamp, point, distance))
        if self._models is None:
            self._latest = self._status(stamp, "완료된 급등·급락 학습 표본 수집 중")
            return None

        long, short = (_predict(model, point, classifier=True) for model in self._models)
        reason = ("15분 급등·급락 방향 감시 중" if len(self._scores) >= MIN_SCORE_HISTORY
                  else "과거 점수 기준 수집 중")
        self._latest = self._status(stamp, reason, (long, short))
        score = max(long, short)
        if not self._passes_gate(long, short):
            return None
        if self._last_signal is not None and stamp - self._last_signal < COOLDOWN:
            return None
        self._last_signal = stamp
        side = 1 if long > short else -1
        reference = bar["c"]
        return dict(s=stamp, confirmed=stamp + STEP, side=side, p=score,
                    entry=reference, threshold=distance, tp=reference + side * distance,
                    sl=reference - side * distance, n=self._n)

    def update(self, bars, minutes, *, first=None):
        """Consume new chronological confirmed 3m bars and return new marks and status."""
        marks = []
        for bar in bars:
            stamp = bar["s"]
            if self._last_stamp is not None and stamp <= self._last_stamp:
                continue
            mark = self._step(bar, minutes)
            if mark is not None and (first is None or stamp >= first):
                marks.append(mark)
        return marks, dict(self._latest)


def replay(bars, minutes, *, first=None):
    """Replay chronologically without passing future data into the fit or predictor."""
    return Tracker().update(bars, minutes, first=first)
