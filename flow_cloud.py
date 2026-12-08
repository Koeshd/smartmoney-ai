"""A leading price overlay whose two spans are driven by measured flow."""

from bisect import bisect_right
from math import isfinite
from statistics import fmean
import json


EXTERNAL_STEP=180_000
EXTERNAL_MAX_AGE=2*EXTERNAL_STEP
HISTORY=7*86400000
WINDOWS=((9,5),(26,13),(52,26))
LEAD_BARS=26
WEIGHTS={'cvd':.40,'large':.25,'external':.20,'oi':.10,'book':.05}


def _bounded(value):
    return max(-1.,min(1.,value))


def external_pressure(values):
    signed=values.get('kraken_flow')
    candidates=(
        ('Coinbase',values.get('coinbase'),15,True),
        ('Binance',values.get('binance'),15,True),
        ('OKX',values.get('okx'),.12,False),
        ('Kraken',signed if signed is not None else values.get('kraken'),
         15 if signed is not None else .12,signed is not None),
    )
    observed=[(name,_bounded(raw/scale),trade)
              for name,raw,scale,trade in candidates if raw is not None and isfinite(raw)]
    if len(observed)<2 or not any(trade for _,_,trade in observed):
        return None,[name for name,_,_ in observed]
    return fmean(score for _,score,_ in observed),[name for name,_,_ in observed]


def external_history(db):
    row=db.execute("SELECT v FROM meta922 WHERE k='trend_cloud_external'").fetchone()
    return json.loads(row[0]) if row else []


def save_external(db,close,observed,values,wall):
    score,venues=external_pressure(values)
    # Capture one settled snapshot per window. Skipped readings stay unavailable.
    if score is None and (wall is None or observed-close<75000):
        return
    with db:
        history=external_history(db)
        if history and history[-1]['close']>=close:
            return
        recent=[r for r in history if r['at']>=observed-HISTORY]
        recent.append(dict(close=close,at=observed,score=score,venues=venues,wall=wall))
        db.execute("INSERT OR REPLACE INTO meta922(k,v) VALUES('trend_cloud_external',?)",
                   (json.dumps(recent,separators=(',',':')),))


def _imbalance(buy,sell,scale):
    if buy is None or sell is None or not (isfinite(buy) and isfinite(sell)) or buy<0 or sell<0:
        return None
    return _bounded((buy-sell)/(buy+sell)*scale) if buy+sell else 0.


def _components(flow,external,previous,price,prior_price):
    if flow is None:
        return {}
    cvd=_imbalance(flow.get('buy'),flow.get('sell'),3)
    large=_imbalance(flow.get('cluster_buy'),flow.get('cluster_sell'),1.5)
    oi=None
    interest=flow.get('oi')
    prior=previous.get('oi') if previous else None
    if interest is not None and prior is not None and all(isfinite(v) and v>0 for v in (interest,prior)):
        change=min(1.,max(0.,(interest/prior-1)*400))
        oi=change*((price>prior_price)-(price<prior_price))
    direct=flow.get('imb')
    wall=external.get('wall') if external else None
    book=wall if wall is not None else _bounded(direct) if direct is not None and isfinite(direct) else None
    return dict(cvd=cvd,large=large,external=external.get('score') if external else None,oi=oi,book=book)


def _mean_pressure(history,length,minimum):
    window=[value for value in history[-length:] if value is not None]
    return fmean(window) if len(window)>=minimum else None


def build(rows,step,flows,external,*,first=0,expected=None,decision=None):
    observed=[item['at'] for item in external]
    points,history,prices,ranges=[],[],[],[]
    result=dict(points=points,lead_bars=LEAD_BARS,side=0,structure=0,confirmed=0,asof=None,sources={},venues=[])
    previous=None
    last_point=None
    for row in rows:
        stamp=row['s']
        if previous is not None and stamp-previous['s']!=step:
            history.clear()
            prices.clear()
            ranges.clear()
            previous=None
        close=stamp+step
        position=bisect_right(observed,close)-1
        outside=external[position] if position>=0 and close-external[position]['close']<=EXTERNAL_MAX_AGE else None
        prior=previous['c'] if previous is not None else row['c']
        evidence=_components(flows.get(stamp),outside,flows.get(stamp-step) if previous else None,row['c'],prior)
        known={key:value for key,value in evidence.items() if value is not None and isfinite(value)}
        weight=sum(WEIGHTS[key] for key in known)
        score=(sum(known[key]*WEIGHTS[key] for key in known)/weight
               if 'cvd' in known and len(known)>=2 else None)
        history.append(score)
        prices.append(row['c'])
        ranges.append(max(row['h'],prior)-min(row['l'],prior))
        previous=row
        if stamp>=first:
            result.update(asof=close,sources=evidence,venues=outside['venues'] if outside else [],
                          external_at=outside['close'] if outside else None)
        if score is None or stamp<first:
            continue
        fast,mid,slow=(_mean_pressure(history,length,minimum) for length,minimum in WINDOWS)
        if fast is None or mid is None or slow is None:
            continue
        base=fmean(prices[-26:])
        atr=fmean(ranges[-14:])
        impulse=(fast+mid)/2
        span_a=base+2.2*atr*impulse
        span_b=base+1.1*atr*slow
        direction=1 if impulse>=.10 and slow>=0 else -1 if impulse<=-.10 and slow<=0 else 0
        points.append((stamp,span_a,span_b,direction))
        last_point=(stamp,direction,span_a,span_b)
    if previous is None or (expected is not None and previous['s']!=expected):
        result['reason']='최신 확정봉 수신 대기'
    elif last_point is None or last_point[0]!=previous['s']:
        result['reason']='검증 수급 표본 구름 형성 대기'
    else:
        _,direction,a,b=last_point
        result.update(structure=direction,upper=max(a,b),lower=min(a,b))
        if decision is None:
            result['reason']='수급 구름 기준 · 검증 AI 방향은 1·3·5분 지원'
        elif not direction:
            result['reason']='단기·장기 수급 중립 또는 불일치'
        else:
            models=decision.get('models',{})
            votes=[models.get(name) for name in ('price','structure','flow')]
            if -direction in votes or models.get('combined')==-direction:
                result['reason']='구름과 검증 AI 방향 불일치'
            elif direction in votes:
                result.update(side=direction,confirmed=votes.count(direction),reason='수급 구름과 검증 AI 방향 일치')
            else:
                result['reason']='검증 AI 방향 대기'
    return result
