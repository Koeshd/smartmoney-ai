"""Closed-candle web port of XG Boost Lite: Reversals, © GainzAlgo.

Signal rules and defaults adapted from the user-supplied Pine script, MPL 2.0
(https://mozilla.org/MPL/2.0/). The Python fit implements the documented Arbor
depth-one boosting algorithm with deterministic exhaustive split selection.
"""

import math
from statistics import fmean


LOOKBACK = 250
RETRAIN_EVERY = 50
ROUNDS = 20
LEARNING_RATE = 0.30
MIN_PROBABILITY = 0.65
MIN_ADX = 20
FORWARD = 15
PERIOD = 14
FEATURES = 4
REGULARIZATION = 1.0
MIN_CHILD_WEIGHT = 1.0


def _rma(values, period):
    """Wilder smoothing initialized by an SMA of the first valid samples."""
    result = []
    seed = []
    previous = None
    for value in values:
        if value is not None:
            if previous is None:
                seed.append(value)
                if len(seed) == period:
                    previous = fmean(seed)
            else:
                previous += (value - previous) / period
        result.append(previous)
    return result


def _features(bars):
    changes = [None]
    plus = [None]
    minus = [None]
    atr_ranges = [bars[0]["h"] - bars[0]["l"]]
    for old, bar in zip(bars, bars[1:]):
        changes.append(bar["c"] - old["c"])
        up = bar["h"] - old["h"]
        down = old["l"] - bar["l"]
        plus.append(up if up > down and up > 0 else 0.0)
        minus.append(down if down > up and down > 0 else 0.0)
        atr_ranges.append(max(bar["h"] - bar["l"], abs(bar["h"] - old["c"]),
                              abs(bar["l"] - old["c"])))
    atr = _rma(atr_ranges, PERIOD)
    dmi_ranges = _rma([None, *atr_ranges[1:]], PERIOD)
    avg_plus = _rma(plus, PERIOD)
    avg_minus = _rma(minus, PERIOD)
    moves_up = _rma([None, *(max(v, 0) for v in changes[1:])], PERIOD)
    moves_down = _rma([None, *(max(-v, 0) for v in changes[1:])], PERIOD)
    dx = []
    for tr, p, m in zip(dmi_ranges, avg_plus, avg_minus):
        if tr is None or p is None or m is None:
            dx.append(None)
        else:
            dx.append(100 * abs(p - m) / (p + m) if tr and p + m else 0.0)
    adx = _rma(dx, PERIOD)
    features = []
    for i, bar in enumerate(bars):
        if i < 19 or adx[i] is None or moves_up[i] is None:
            features.append(None)
            continue
        window = bars[i - 19:i + 1]
        up, down = moves_up[i], moves_down[i]
        rsi = 100 - 100 / (1 + up / down) if down else 100.0
        average_volume = fmean(r["v"] for r in window)
        relative_volume = bar["v"] / average_volume if average_volume else 1.0
        center = fmean(r["c"] for r in window)
        stdev = math.sqrt(fmean((r["c"] - center) ** 2 for r in window))
        features.append((rsi, relative_volume, (bar["c"] - center) / max(stdev, 0.0001), adx[i]))
    return features, [max(v, 0.0001) if v is not None else None for v in atr]


def _sigmoid(value):
    return 1 / (1 + math.exp(-max(-35, min(35, value))))


def _predict(model, point, classifier=False):
    base, stumps, _ = model
    score = base + sum(left if point[feature] < split else right
                       for feature, split, left, right in stumps)
    return _sigmoid(score) if classifier else score


def _fit(points, labels, orders, classifier, *, weights=None):
    base = fmean(labels, weights=weights)
    if classifier:
        probability = min(1 - 1e-6, max(1e-6, base))
        base = math.log(probability / (1 - probability))
    scores = [base] * len(labels)
    stumps = []
    importance = [0.0] * len(orders)
    for _ in range(ROUNDS):
        if classifier:
            predictions = [_sigmoid(score) for score in scores]
            hessian = [p * (1 - p) for p in predictions]
        else:
            predictions = scores
            hessian = [1.0] * len(labels)
        gradients = [value - prediction for value, prediction in zip(labels, predictions)]
        if weights is not None:
            gradients = [g * w for g, w in zip(gradients, weights)]
            hessian = [h * w for h, w in zip(hessian, weights)]
        total_g, total_h = sum(gradients), sum(hessian)
        parent_gain = total_g * total_g / (total_h + REGULARIZATION)
        best = None
        best_gain = 0.0
        for feature, (indices, splits) in enumerate(orders):
            left_g = left_h = 0.0
            for index, split in zip(indices, splits):
                left_g += gradients[index]
                left_h += hessian[index]
                right_h = total_h - left_h
                if split is None or left_h < MIN_CHILD_WEIGHT or right_h < MIN_CHILD_WEIGHT:
                    continue
                right_g = total_g - left_g
                gain = (left_g * left_g / (left_h + REGULARIZATION)
                        + right_g * right_g / (right_h + REGULARIZATION) - parent_gain) / 2
                if gain > best_gain:
                    best_gain = gain
                    best = (feature, split, LEARNING_RATE * left_g / (left_h + REGULARIZATION),
                            LEARNING_RATE * right_g / (right_h + REGULARIZATION))
        if best is None:
            break
        stumps.append(best)
        feature, split, left, right = best
        importance[feature] += best_gain
        scores = [v + (left if point[feature] < split else right)
                  for v, point in zip(scores, points)]
    return base, stumps, importance


def _excursions(bars, i, atr):
    """Fifteen bars after the candidate, excluding the candidate candle."""
    subsequent = bars[i + 1:i + 1 + FORWARD]
    close = bars[i]["c"]
    up = (max(b["h"] for b in subsequent) - close) / atr[i]
    down = (close - min(b["l"] for b in subsequent)) / atr[i]
    return float(up > 1), max(up, 0), float(down > 1), max(down, 0)


def _train(bars, features, atr, i):
    points = []
    outcomes = []
    # The most recent training outcome ends at i - 1, before scoring candle i.
    for j in range(i - LOOKBACK, i - FORWARD):
        if features[j] is None:
            continue
        points.append(features[j])
        outcomes.append(_excursions(bars, j, atr))
    if len(points) < 20:
        return None
    orders = []
    for feature in range(FEATURES):
        indices = sorted(range(len(points)), key=lambda j: points[j][feature])
        ordered = [points[j][feature] for j in indices]
        splits = [(a + b) / 2 if a < b else None for a, b in zip(ordered, ordered[1:])]
        orders.append((indices[:-1], splits))
    return tuple(_fit(points, labels, orders, classifier=k % 2 == 0)
                 for k, labels in enumerate(zip(*outcomes)))


def _make_signal(bar, side, probability, regression, atr, models):
    entry = bar["c"]
    wick = bar["l"] if side == 1 else bar["h"]
    risk = max(side * (entry - wick) + 0.25 * atr, 0.5 * atr)
    target = max(regression * atr, risk * 2)
    gain = [up + down for up, down in zip(models[0][2], models[2][2])]
    total = sum(gain)
    stamp = bar["s"]
    stop = entry - side * risk
    return dict(s=stamp, side=side, p=probability, entry=entry, sl=stop,
                tp1=entry + side * risk, tp2=entry + side * (risk + target) / 2,
                tp3=entry + side * target, stop=stop, active=True, status="open",
                hits=[False, False, False], closed_s=None, last_s=stamp,
                importance=[100 * value / total for value in gain] if total else [0.0] * FEATURES)


def advance(plan, row):
    """Evaluate a later confirmed OHLC bar and return a copied study plan."""
    updated = dict(plan, hits=list(plan["hits"]))
    if not plan["active"] or row["s"] <= plan.get("last_s", plan["s"]):
        return updated
    side = plan["side"]
    adverse = row["l"] if side == 1 else row["h"]
    favorable = row["h"] if side == 1 else row["l"]
    updated["last_s"] = row["s"]
    # Same-bar stop and target touches have no known order in OHLC.
    if side * (adverse - plan["stop"]) <= 0:
        return dict(updated, active=False, status="sl", closed_s=row["s"])
    for index, key in enumerate(("tp1", "tp2", "tp3")):
        if side * (favorable - plan[key]) >= 0:
            updated["hits"][index] = True
    if updated["hits"][2]:
        return dict(updated, active=False, status="tp3", closed_s=row["s"])
    if updated["hits"][0]:
        updated["stop"] = plan["entry"]
    return updated


def paper_summary(bars, plans, step):
    """Evaluate the original plans on confirmed candles with zero fees."""
    if not bars:
        return dict(bars=0, evaluated=0, wins=0, average=None, open=0, gaps=0)
    by_stamp = {bar['s']: bar for bar in bars}
    returns = []
    pending = gaps = 0
    for signal in plans:
        if signal['s'] not in by_stamp:
            continue
        plan = signal
        for stamp in range(signal['s'] + step, bars[-1]['s'] + step, step):
            row = by_stamp.get(stamp)
            if row is None:
                gaps += 1
                break
            updated = advance(plan, row)
            if not updated['active']:
                side, entry = signal['side'], signal['entry']
                stop = plan['stop']
                exit_price = signal['tp3'] if updated['status'] == 'tp3' else (
                    min(stop, row['o']) if side == 1 else max(stop, row['o']))
                returns.append(side * (exit_price - entry) / entry)
                break
            plan = updated
        else:
            pending += 1
    return dict(bars=len(bars), evaluated=len(returns), wins=sum(p > 0 for p in returns),
                average=fmean(returns) if returns else None, open=pending, gaps=gaps)


def _segment_replay(bars, step, first):
    if len(bars) <= LOOKBACK:
        return [], None
    features, atr = _features(bars)
    marks = []
    latest = None
    fitted = None
    warmup = first - RETRAIN_EVERY * step if first is not None else bars[0]["s"]
    for i in range(LOOKBACK, len(bars)):
        bar = bars[i]
        stamp = bar["s"]
        if stamp < warmup:
            continue
        if latest is not None:
            latest = advance(latest, bar)
        point = features[i]
        if point is None:
            continue
        if stamp // step % RETRAIN_EVERY == 0:
            fitted = _train(bars, features, atr, i)
        if fitted is None or point[3] < MIN_ADX:
            continue
        prior = bars[i - 8:i]
        mid = (bar["h"] + bar["l"]) / 2
        if bar["c"] > mid and bar["l"] < min(b["l"] for b in prior):
            side, index = 1, 0
        elif bar["c"] < mid and bar["h"] > max(b["h"] for b in prior):
            side, index = -1, 2
        else:
            continue
        probability = _predict(fitted[index], point, classifier=True)
        if probability < MIN_PROBABILITY:
            continue
        regression = max(0, _predict(fitted[index + 1], point))
        latest = _make_signal(bar, side, probability, regression, atr[i], fitted)
        if first is None or stamp >= first:
            marks.append(latest)
    return marks, latest


def replay(rows, *, step, first=None):
    """Replay only confirmed candles, resetting training and plans across gaps."""
    if step <= 0:
        raise ValueError("step must be positive")
    start = 0
    marks = []
    latest = None
    for end in range(1, len(rows) + 1):
        if end == len(rows) or rows[end]["s"] != rows[end - 1]["s"] + step:
            segment_marks, latest = _segment_replay(rows[start:end], step, first)
            marks.extend(segment_marks)
            start = end
    return marks, latest
