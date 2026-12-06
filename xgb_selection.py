"""A walk-forward return model for ranking confirmed 3m XGBoost reversal plans."""

from collections import deque
from math import sqrt
from statistics import fmean

from xgb_reversal import FORWARD


MINUTE = 60_000
DAY = 1_440 * MINUTE
STEP = 3 * MINUTE
HORIZON = FORWARD * STEP
TRAIN_DAYS = 28
MIN_TRAIN = 200
RIDGE = 25.0


def make_features(bars, marks):
    """Build feature vectors keyed by signal bar opening timestamp in ms."""
    marked = {plan['s']: plan for plan in marks}
    history = deque(maxlen=8)
    previous = None
    atr = ema = 0.0
    count = 0
    features = {}
    for bar in bars:
        stamp = bar['s']
        high, low, close = (bar[key] for key in ('h', 'l', 'c'))
        if previous is None or stamp - previous['s'] != STEP:
            history.clear()
            count = 0
            atr = high - low
            ema = close
        else:
            true_range = max(high - low, abs(high - previous['c']), abs(low - previous['c']))
            atr += (true_range - atr) / min(count + 1, 14)
            ema += (close - ema) * (2 / 21)
        count += 1
        plan = marked.get(stamp)
        if plan is not None and count >= 20 and atr > 0:
            side = plan['side']
            if side == 1:
                level = min(row['l'] for row in history)
                sweep_depth = level - low
            else:
                level = max(row['h'] for row in history)
                sweep_depth = high - level
            features[stamp] = (
                plan['p'],
                side * (close - level) / atr,
                sweep_depth / atr,
                (high - low) / atr,
                side * (close - ema) / atr,
            )
        history.append(bar)
        previous = bar
    return features


def make_samples(bars, marks, minutes, end):
    """Label valid fills whose entire evaluation window has elapsed by end."""
    from xgb_entry_research import simulate

    features = make_features(bars, marks)
    samples = []
    for plan in marks:
        stamp = plan['s']
        close = stamp + STEP
        if close + HORIZON > end or stamp not in features:
            continue
        outcome = simulate(plan, minutes, end)
        if outcome.pnl is not None:
            samples.append((close, features[stamp], outcome.pnl))
    return samples


def _solve(matrix, vector):
    augmented = [row[:] + [rhs] for row, rhs in zip(matrix, vector)]
    size = len(vector)
    for col in range(size):
        pivot = max(range(col, size), key=lambda index: abs(augmented[index][col]))
        augmented[col], augmented[pivot] = augmented[pivot], augmented[col]
        current = augmented[col]
        divisor = current[col]
        for index in range(col, size + 1):
            current[index] /= divisor
        for row in augmented[col + 1:]:
            factor = row[col]
            for index in range(col, size + 1):
                row[index] -= factor * current[index]
    result = [0.0] * size
    for col in range(size - 1, -1, -1):
        row = augmented[col]
        result[col] = row[-1] - sum(row[index] * result[index] for index in range(col + 1, size))
    return result


def eligible_samples(samples, day):
    """Return the prior 28 days of samples with complete labels by day."""
    start = day - TRAIN_DAYS * DAY
    cutoff = day - HORIZON
    return [sample for sample in samples if start <= sample[0] <= cutoff]


def fit_daily(samples, day):
    """Fit the walk-forward return model at a UTC session boundary."""
    pairs = [(feature, pnl) for _, feature, pnl in eligible_samples(samples, day)]
    if len(pairs) < MIN_TRAIN:
        return None
    columns = list(zip(*(feature for feature, _ in pairs)))
    means = [fmean(column) for column in columns]
    scales = [sqrt(fmean((value - mean) ** 2 for value in column)) or 1.0
              for column, mean in zip(columns, means)]
    standard = [tuple((value - mean) / scale for value, mean, scale in zip(feature, means, scales))
                for feature, _ in pairs]
    targets = [pnl for _, pnl in pairs]
    center = fmean(targets)
    size = len(means)
    gram = [[sum(row[i] * row[j] for row in standard) + (RIDGE if i == j else 0.0)
             for j in range(size)] for i in range(size)]
    rhs = [sum(row[i] * (target - center) for row, target in zip(standard, targets))
           for i in range(size)]
    return center, means, scales, _solve(gram, rhs)


def predict(model, features):
    """Predict the plan's fractional return before trading costs."""
    center, means, scales, weights = model
    return center + sum(weight * (value - mean) / scale
                        for value, mean, scale, weight in zip(features, means, scales, weights))
