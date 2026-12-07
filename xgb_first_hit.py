"""A separate walk-forward reversal classifier using TP-before-SL labels."""

from statistics import fmean

import operations
import xgb_reversal as xgb


STEP = 3*operations.MINUTE
MIN_FIT = 40
MIN_CLASS = 8
MIN_CALIBRATION = 20


def pivot_side(rows,index):
    bar = rows[index]
    previous = rows[index-8:index]
    midpoint = (bar['h']+bar['l'])/2
    if bar['c']>midpoint and bar['l']<min(r['l'] for r in previous):
        return 1
    if bar['c']<midpoint and bar['h']>max(r['h'] for r in previous):
        return -1
    return 0


def _labeled_samples(rows, features, minutes, before):
    samples = {1:[], -1:[]}
    for j in range(28,len(rows)-1):
        if rows[j]['s']-rows[j-28]['s'] != 28*STEP or features[j] is None:
            continue
        point = features[j]
        if point[3] < xgb.MIN_ADX:
            continue
        side = pivot_side(rows,j)
        if not side:
            continue
        observed = rows[j]['s']+STEP+16000
        outcome = operations.evaluate(dict(at=observed,side=side),minutes,before)
        if outcome['status'] not in ('tp','sl','timeout'):
            continue
        available = (observed//operations.MINUTE+16)*operations.MINUTE
        samples[side].append((observed,available,point,int(outcome['status']=='tp')))
    return samples


def _fit_side(samples):
    if not samples:
        return None
    split = samples[int(len(samples)*.75)][0]
    train = [r for r in samples if r[1] <= split]
    calibration = [r for r in samples if r[0] >= split]
    labels = [label for _,_,_,label in train]
    if len(train)<MIN_FIT or min(sum(labels),len(labels)-sum(labels))<MIN_CLASS:
        return None
    points = [point for _,_,point,_ in train]
    orders = []
    for i in range(xgb.FEATURES):
        indices = sorted(range(len(points)),key=lambda index:points[index][i])
        values = [points[index][i] for index in indices]
        orders.append((indices[:-1],[(a+b)/2 if a<b else None for a,b in zip(values,values[1:])]))
    model = xgb._fit(points,labels,orders,True)
    bins = [[],[],[]]
    base = fmean(labels)
    brier_terms = []
    for _,_,point,label in calibration:
        score = xgb._predict(model,point,True)
        bins[min(2,int(score*3))].append(label)
        brier_terms.append(((score-label)**2,(base-label)**2))
    passed = len(calibration)>=MIN_CALIBRATION and sum(a for a,_ in brier_terms)<sum(b for _,b in brier_terms)
    return model,bins,passed,len(train),len(calibration)


def analyze(rows, minute_rows, before):
    head = len(rows)-1
    while head>0 and rows[head]['s']-rows[head-1]['s']==STEP:
        head -= 1
    rows = rows[head:]
    if len(rows)<30:
        return None
    side = pivot_side(rows,len(rows)-1)
    if not side:
        return None
    features,_ = xgb._features(rows)
    point = features[-1]
    if point is None or point[3]<xgb.MIN_ADX:
        return None
    samples = _labeled_samples(rows,features,{bar['s']:bar for bar in minute_rows},before)[side]
    fitted = _fit_side(samples)
    if fitted is None:
        return None
    model,bins,passed,n,calibration_n = fitted
    score = xgb._predict(model,point,True)
    matching = bins[min(2,int(score*3))]
    # Selection uses the score only. A probability needs a separate populated bin.
    probability = fmean(matching) if passed and len(matching)>=MIN_CALIBRATION else None
    return dict(side=side,score=score,p=probability,n=n,calibration_n=calibration_n,
                selected=score>=.65)
