"""SmartMoney market research, paper trading and gated Bybit execution server."""
import asyncio, base64, json, math, os, re, secrets, sqlite3, time, csv, gzip, tempfile, urllib.request, datetime, html
from collections import OrderedDict, defaultdict, deque
from contextlib import closing
from pathlib import Path
from aiohttp import web, ClientError, ClientResponseError, ClientSession, ClientTimeout, WSMsgType
import bybit_demo, bybit_live, bybit_performance, chart_research, external_ensemble, flow_cloud, operations, recovery_audit, terminal_trials, toobit_paper, xgb_bonus, xgb_burst, xgb_first_hit, xgb_reversal, xgb_selection
import book_heatmap, heat_ai, iv_wall, harmonic_detector, harmonic_stats, knn_navigator, rf_plus, smc_learning, smc_lux, smc_stats, trend_detector
VERSION='V50.1.35-REAL-CVD'; SYMBOL='BTCUSDT'; ETH_SYMBOL='ETHUSDT'; STEP=180000; TFS=(1,3,5,15,60,240)
RESEARCH_ALERT_PREFIX={'reversal':'반전 AI | 연구 후보 | ','multi':'다중 SMC | 연구 후보 | ',
                       'xgb':'XGBoost 반전 | 연구 후보 | ',
                       'confluence':'VWAP·수급 종합 | 연구 후보 | ',
                       'external':'외부시장 종합 | 연구 후보 | ',
                       'rf':'RF 강화 | 신호 | ',
                       'harmonic':'AI 하모닉 | 연구 후보 | ','smc':'SMC 구역 | 연구 후보 | ','heat_ai':'히트맵 AI | 연구 후보 | ','turn':'급등락 변곡점 | 연구 후보 | ','absorb':'흡수 | 연구 후보 | ','ivwall':'IV Wall | 연구 후보 | '}
HARMONIC_ALERT_TF=1
ALERT_TITLE={'reversal':'🔄 반전 AI','multi':'🧩 다중 SMC','xgb':'XGBoost 반전','confluence':'📊 VWAP·수급 종합','external':'🌐 외부시장 종합',
             'rf':'⚡ RF 강화','harmonic':'🦋 AI 하모닉','smc':'🧱 SMC 구역 진입','heat_ai':'🔥 히트맵 AI','turn':'↩️ 급등락 변곡점','absorb':'🧲 히트맵 흡수','ivwall':'🧱 IV Wall 도달'}
ALERT_SIDE={1:'🟢 LONG (롱)',-1:'🔴 SHORT (숏)'}
def alert_side_head(side,symbol,tf):
    """First line of every research alert: the position side, the symbol and the timeframe."""
    return f'{ALERT_SIDE[side]} · {symbol} · {tf}분'
RF_PLUS_PANEL='''<article id="rfPlusPanel"><h2>RF 강화 · 통계 (ETH 1분)</h2>
<label for="rfPlusPeriod">기간</label> <select id="rfPlusPeriod"><option value="day">24시간</option><option value="week">7일</option><option value="all">전체</option></select>
<label for="rfPlusSide">방향</label> <select id="rfPlusSide"><option value="0">전체</option><option value="1">롱</option><option value="-1">숏</option></select>
<div id="rfPlusBoard"><small>신호 수집 중</small></div></article>
'''
HARMONIC_STATS_PANEL='''<article id="harmonicStatsPanel"><h2>AI 하모닉 · 성과표 (__COIN__)</h2>
<label for="harmonicStatsTf">분봉</label> <select id="harmonicStatsTf"><option value="all">전체</option><option value="1" selected>1분</option><option value="3">3분</option><option value="5">5분</option><option value="15">15분</option><option value="60">1시간</option><option value="240">4시간</option></select>
<label for="harmonicStatsMode">방식</label> <select id="harmonicStatsMode"><option value="confirmed" selected>확정 진입</option><option value="early">빠른 알림</option></select>
<label for="harmonicStatsPeriod">기간</label> <select id="harmonicStatsPeriod"><option value="day">24시간</option><option value="week">7일</option><option value="all">전체</option></select>
<label for="harmonicStatsSide">방향</label> <select id="harmonicStatsSide"><option value="0">전체</option><option value="1">롱</option><option value="-1">숏</option></select>
<div id="harmonicStatsBoard"><small>패턴 수집 중</small></div></article>
<article id="smcStatsPanel"><h2>SMC 자리 알림 · 성과표 (__COIN__)</h2>
<label for="smcStatsTf">분봉</label> <select id="smcStatsTf"><option value="all" selected>전체</option><option value="1">1분</option><option value="3">3분</option><option value="5">5분</option><option value="15">15분</option><option value="60">1시간</option><option value="240">4시간</option></select>
<label for="smcStatsPeriod">기간</label> <select id="smcStatsPeriod"><option value="day">24시간</option><option value="week">7일</option><option value="all" selected>전체</option></select>
<label for="smcStatsSide">방향</label> <select id="smcStatsSide"><option value="0">전체</option><option value="1">롱</option><option value="-1">숏</option></select>
<div id="smcStatsBoard"><small>알림 수집 중</small></div></article>
'''
WS='wss://stream.bybit.com/v5/public/linear'; REST='https://api.bybit.com/v5/market/kline'
REST_BACKUP='https://api.bytick.com/v5/market/kline'
COST=.00095; HOLD=120; MIN_LIVE=40
TAPE_GAP_GRACE=300000

def now(): return int(time.time()*1000)
def bucket(t,tf=3): return t//(tf*60000)*(tf*60000)
def valid(o,h,l,c,v): return all(math.isfinite(x) for x in (o,h,l,c,v)) and 0<l<=min(o,c)<=max(o,c)<=h and v>=0
def minute_check1210(r, volume, lo, hi, opens, closes, previous, full=True, overflow=False):
    if overflow:return 'overflow'
    if not full:return 'session_partial'
    if r is None or lo is None or hi is None:return 'missing'
    if r['v']<=0 or abs(volume-r['v'])>max(1e-5,r['v']*.00001):return 'volume_mismatch'
    bad=[]
    if not any(abs(p-r['o'])<1e-6 for p in opens):bad.append('open')
    if abs(hi-r['h'])>1e-6:bad.append('high')
    if abs(lo-r['l'])>1e-6:bad.append('low')
    if not any(abs(p-r['c'])<1e-6 for p in closes):bad.append('close')
    if not bad:return 'strict'
    # Bybit 봉의 시가가 직전 종가이면 첫 체결 전 시가도 봉의 고가·저가에 포함될 수 있다.
    if ('open' in bad and 'close' not in bad and previous is not None
            and abs(previous-r['o']) < 1e-6
            and abs(max(hi, r['o'])-r['h']) <= 1e-6
            and abs(min(lo, r['o'])-r['l']) <= 1e-6):
        return 'anchored_open'
    return 'ohlc_'+ '_'.join(bad)

def record1210(db,kind,s,grade,r,v,lo,hi,opens,closes,previous):
    details=dict(expected=[r[k] for k in ('o','h','l','c','v')] if r else None, observed=dict(v=v,low=lo,high=hi,first=sorted(opens)[:8],last=sorted(closes)[:8]),previous_close=previous)
    if db.execute('INSERT OR IGNORE INTO quality1210 VALUES(?,?,?,?)',(kind,s,grade,json.dumps(details,allow_nan=False))).rowcount:
        db.execute('INSERT INTO quality1210_counts VALUES(?,?,1) ON CONFLICT(kind,grade) DO UPDATE SET n=n+1',(kind,grade))

def previous1210(db,s):
    q=db.execute('SELECT c FROM candles WHERE tf=1 AND s=?',(s-60000,)).fetchone();return q[0] if q else None

def sigmoid(x): return 1/(1+math.exp(-max(-35,min(35,x))))
def clip(x): return max(-1.,min(1.,x))
def avg(a): return sum(a)/len(a) if a else None


def pct_change(current, previous):
    return (current / previous - 1) * 100 if current is not None and previous is not None and previous > 0 else None


class CoinbaseFlow:
    """Coinbase 현물의 연속 확인된 체결 구간을 메모리에 유지한다."""
    def __init__(self,product='BTC-USD'):
        self.product = product
        self.error = ''
        self.reset()

    def reset(self):
        self.trade_id = None
        self.start = self.checked = self.last_heartbeat = 0
        self.minutes = {}

    def feed(self, payload, received):
        kind = payload.get('type')
        if payload.get('product_id') != self.product or kind not in ('last_match', 'match', 'heartbeat'):
            return
        stamp = int(datetime.datetime.fromisoformat(payload['time'].replace('Z', '+00:00')).timestamp() * 1000)
        if abs(stamp - received) > 10000 and kind != 'last_match':
            raise ValueError('현물 수신 시각 불일치')
        if kind == 'heartbeat':
            trade_id = int(payload['last_trade_id'])
            self.last_heartbeat = received
            if trade_id == self.trade_id:
                self.checked = max(self.checked, stamp)
            return
        trade_id = int(payload['trade_id'])
        if self.trade_id is not None and trade_id <= self.trade_id:
            return
        if kind == 'last_match' or self.trade_id is None:
            self.trade_id = trade_id
            self.start = bucket(received + 10000, 1) + 60000
            return
        if trade_id != self.trade_id + 1 or stamp < bucket(self.checked,1):
            raise ValueError('현물 체결 순서 공백')
        size = float(payload['size'])
        maker = payload['side']
        if not math.isfinite(size) or size <= 0 or maker not in ('buy', 'sell'):
            raise ValueError('현물 체결 값 오류')
        self.trade_id = trade_id
        minute = bucket(stamp, 1)
        if minute >= self.start:
            sizes = self.minutes.setdefault(minute, [0., 0.])
            sizes[0 if maker == 'sell' else 1] += size
        for old in list(self.minutes):
            if old < minute - 30*60000:
                del self.minutes[old]

    def window(self, start, end, t):
        if (not self.start or start < self.start or end > self.checked
                or not 0 <= t - self.last_heartbeat < 10000):
            return None
        buy = sell = 0.
        for minute in range(start, end, 60000):
            b, s = self.minutes.get(minute, (0., 0.))
            buy += b
            sell += s
        return (buy - sell, 100 * (buy - sell) / (buy + sell)) if buy + sell > 0 else None


def market_flow42(engine, t):
    end = bucket(t - 16000, 1)
    flow = {r['s']: r for r in engine.db.execute("""
        SELECT s,buy,sell,status,oi,liq_long,liq_short FROM flow1200
        WHERE tf=1 AND s>=? AND s<?
    """, (end-22*60000,end))}
    prices = dict(engine.db.execute(
        'SELECT s,c FROM candles WHERE tf=1 AND s>=? AND s<?', (end-22*60000,end)
    ))
    latest = end - 60000
    rows = []
    for minutes in (1, 3, 5):
        start = end - minutes*60000
        entries = [flow.get(stamp) for stamp in range(start,end,60000)]
        if all(r is not None and r['status'] in ('ok','anchored_open') and
               r['buy'] is not None and r['sell'] is not None for r in entries):
            buy = sum(r['buy'] for r in entries)
            sell = sum(r['sell'] for r in entries)
            futures = (buy-sell, 100*(buy-sell)/(buy+sell)) if buy+sell > 0 else (None,None)
        else:
            futures = (None,None)
        spot = engine.coinbase42.window(start,end,t)
        previous = start - 60000
        old_oi, new_oi = flow.get(previous), flow.get(latest)
        rows.append(dict(minutes=minutes,futures_cvd=futures[0],futures_delta=futures[1],
                         spot_cvd=spot[0] if spot else None,spot_delta=spot[1] if spot else None,
                         price=pct_change(prices.get(latest),prices.get(previous)),
                         oi=pct_change(new_oi['oi'],old_oi['oi']) if new_oi and old_oi else None))

    def liquidation(stamp):
        row = flow.get(stamp)
        if row is None or row['liq_long'] is None or row['liq_short'] is None:
            return None
        return row['liq_long'] + row['liq_short']

    event = end - 2*60000
    total = liquidation(event)
    baseline = [liquidation(event-i*60000) for i in range(1,21)]
    normal = avg(baseline) if all(n is not None for n in baseline) else None
    bybit_price = engine.ticker.get('lastPrice')
    bybit_index = engine.ticker.get('indexPrice')
    premium = None
    if (engine.connected and engine.ack and bybit_price and bybit_index
            and all(0<=t-q[1]<=10000 for q in (bybit_price,bybit_index))
            and abs(bybit_price[1]-bybit_index[1])<=1000):
        premium = pct_change(bybit_price[0],bybit_index[0])
    return dict(end=end,frames=rows,premium=premium,spot_error=engine.coinbase42.error,
                liquidation=dict(total=total,multiple=total/normal if total is not None and normal else None,
                                 reaction=pct_change(prices.get(latest),prices.get(event))
                                 if total else None))


def direction_vote(value, threshold):
    if value is None:
        return None
    return 1 if value >= threshold else -1 if value <= -threshold else 0


def horizon_confirmation42(votes,frames):
    flow = {str(row['minutes']):direction_vote(row.get('futures_delta'),5)
            for row in frames if row['minutes'] in (1,3)}
    side = votes.get('15') or votes.get('60') or 0
    if len(votes)!=2 or side not in (1,-1) or -side in votes.values():
        reason = '15·60분 연구 방향 부족 또는 충돌'
    elif side not in flow.values() or -side in flow.values():
        reason = '1·3분 체결 델타 확인 대기 또는 충돌'
    else:
        return dict(side=side,reason='모의 연구 후보',models=votes,flow=flow)
    return dict(side=0,reason=reason,models=votes,flow=flow)


def consensus42(probabilities, frame, market):
    experts=('price','structure','flow')
    def model_votes(high,low):
        values=((name,probabilities.get(name)) for name in (*experts,'combined'))
        return {name:None if p is None else 1 if p>=high else -1 if p<=low else 0 for name,p in values}

    models=model_votes(.55,.45)
    votes=[models[name] for name in experts]
    side=1 if votes.count(1)>=2 else -1 if votes.count(-1)>=2 else 0
    futures=direction_vote(frame.get('futures_delta'),5)
    spot=direction_vote(frame.get('spot_delta'),5)
    relaxed=False
    if not side or futures!=side:
        flexible=model_votes(.53,.47)
        aligned={flexible[name] for name in experts if flexible[name] in (-1,1)}
        flexible_side=next(iter(aligned)) if len(aligned)==1 else 0
        flexible_futures=direction_vote(frame.get('futures_delta'),3)
        flexible_spot=direction_vote(frame.get('spot_delta'),3)
        # 같은 시간봉에서 검증 AI 한 개와 두 시장의 체결이 확인되면 완화 경로를 사용한다.
        if not side or flexible_side==flexible_futures==flexible_spot==side:
            models,side,futures,spot=flexible,flexible_side,flexible_futures,flexible_spot
            relaxed=True
    oi = frame.get('oi')
    interest = direction_vote(frame.get('price'), .04) if oi is not None and oi >= .05 else None
    liquidation = market.get('liquidation', {})
    multiple = liquidation.get('multiple')
    reaction = direction_vote(liquidation.get('reaction'), .05) if multiple is not None and multiple >= 2 else None
    premium = direction_vote(market.get('premium'), .15)
    inputs = dict(futures=futures,spot=spot,interest=interest,liquidation=reaction,premium=premium)
    reasons = []
    if not side:
        conflict=1 in models.values() and -1 in models.values()
        reasons.append('검증 AI 방향 충돌' if conflict else '검증 AI 방향 확인 대기')
    else:
        if models['combined'] == -side:
            reasons.append('종합 모델 역방향')
        if futures != side:
            reasons.append('Bybit 체결 압력 확인 대기')
        if -side in (spot,interest,reaction):
            reasons.append('현물·미결제약정·청산 반응 중 역방향 관측')
        elif relaxed and spot!=side:
            reasons.append('Coinbase 현물 체결 압력 확인 대기')
        if premium == side:
            reasons.append('선물 프리미엄 과열')
    agreement=('relaxed' if relaxed else 'standard') if not reasons else None
    return dict(side=side if agreement else 0,agreement=agreement,models=models,market=inputs,reasons=reasons)


def quick_direction42(market,connected):
    if not connected:
        return 0
    votes = [direction_vote(row.get('price'),0.01) for row in market['frames']]
    return 1 if votes.count(1)>=2 else -1 if votes.count(-1)>=2 else 0


def flow_trace42(db,t):
    end=bucket(t-16000,3)
    start=end-4*STEP
    candles={r[0] for r in db.execute('SELECT s FROM candles WHERE tf=3 AND s>=? AND s<?',(start,end))}
    flows=dict(db.execute('SELECT s,status FROM flow1210_effective WHERE tf=3 AND s>=? AND s<?',(start,end)))
    minutes=dict(db.execute('SELECT s,status FROM flow1200 WHERE tf=1 AND s>=? AND s<?',(start,end)))
    quality=dict(db.execute("SELECT s,grade FROM quality1210 WHERE kind='flow' AND s>=? AND s<?",(start,end)))
    frames=[]
    for stamp in range(start,end,STEP):
        checks=[minutes.get(s,'missing') for s in range(stamp,stamp+STEP,60000)]
        if flows.get(stamp) in ('ok','anchored_open','legacy_volume'):
            cause='verified'
        elif stamp not in candles:
            cause='missing_candle'
        elif any(x not in ('ok','anchored_open') for x in checks):
            cause='minute_flow'
        else:
            cause='aggregate_pending' if stamp not in flows else 'aggregate_mismatch'
        frames.append(dict(s=stamp,cause=cause,
                           minutes=[quality.get(s,minutes.get(s,'missing'))
                                    for s in range(stamp,stamp+STEP,60000)]))
    outcomes=dict(db.execute("""
        SELECT CASE WHEN t.status IN ('waiting','open') THEN t.status
                    WHEN t.entry IS NOT NULL AND t.net IS NOT NULL THEN 'verified'
                    ELSE coalesce(t.reason,t.status) END, count(*)
        FROM signal1100 s JOIN trade1100 t USING(s,tf,strategy,side)
        WHERE s.created>=? AND s.created<=? AND t.policy='reference'
        GROUP BY 1
    """,(t-DAY10,t)))
    return dict(frames=frames,outcomes=outcomes)


def final_signals42(db,t,decisions,ready):
    result = {tf:dict(side=0,reason=(' · '.join(d['reasons']) if not d['side'] else
                                    '현재 조건의 검증 진입 후보 없음') or '방향 합의 대기')
              for tf,d in decisions.items()}
    if not ready:
        for tf,d in decisions.items():
            if d['side']:
                result[tf]['reason'] = '실시간 체결 검증 대기'
        return result
    rows = db.execute("""
        SELECT f.s,f.tf,f.side,f.strategy,f.lim,f.tp,f.sl,f.created,l.expiry
        FROM fusion1300 f JOIN live1212 l USING(s,tf,strategy,side)
        WHERE f.qualified=1 AND f.created<=? AND f.created>?
          AND l.status='waiting' AND l.vstatus='waiting' AND l.fill_ms IS NULL
          AND l.expiry>?
        ORDER BY f.created DESC,f.strategy
    """, (t,t-600000,t)).fetchall()
    for row in rows:
        tf = str(row['tf'])
        if (tf in result and not result[tf]['side'] and row['side']==decisions[tf]['side']
                and t-row['created'] < max(180000,row['tf']*120000)):
            result[tf] = dict(row, id=operations.signal_id('final',row['s'],row['tf'],row['side'],row['strategy']))
    return result

def pivots(rows,k=2):
    out=[]
    for i in range(k,len(rows)-k):
        r=rows[i]; others=rows[i-k:i]+rows[i+1:i+k+1]
        if all(r['h']>x['h'] for x in others):out.append((r['s'],1,r['h']))
        if all(r['l']<x['l'] for x in others):out.append((r['s'],-1,r['l']))
    return out

def unspent_targets(rows,side,ref):
    index={r['s']:i for i,r in enumerate(rows)};out=[]
    for a,k,px in pivots(rows[:-1]):
        if k!=side or side*(px-ref)<=0:continue
        later=rows[index[a]+3:]
        if any((r['h']>=px if side==1 else r['l']<=px) for r in later):continue
        out.append(px)
    return sorted(set(out),key=lambda px:side*(px-ref))

def structure(rows):
    if len(rows)<10:return None
    p=pivots(rows[:-1]); hi=[v for v in p if v[1]==1]; lo=[v for v in p if v[1]==-1]
    if not hi or not lo:return None
    trend=0
    if len(hi)>=2 and len(lo)>=2:
        if hi[-1][2]>hi[-2][2] and lo[-1][2]>lo[-2][2]:trend=1
        elif hi[-1][2]<hi[-2][2] and lo[-1][2]<lo[-2][2]:trend=-1
    b=rows[-1]; prev=rows[-2]; up=hi[-1][2]; down=lo[-1][2]
    br=1 if prev['c']<=up<b['c'] else -1 if prev['c']>=down>b['c'] else 0
    return dict(trend=trend,break_side=br,kind=('CHoCH' if trend==-br else 'BOS' if trend==br else '구조 돌파') if br else '대기',high=up,low=down)

def detect(rows,side):
    # Every historical pivot was confirmed before the sweep bar. No future candles.
    if len(rows)<40:return None
    b=rows[-1]; atr=avg([max(r['h']-r['l'],abs(r['h']-p['c']),abs(r['l']-p['c'])) for p,r in zip(rows[-15:-1],rows[-14:])]);
    if not atr or atr<=0:return None
    for j in range(len(rows)-2,max(2,len(rows)-9),-1):
        sw=rows[j]; p=pivots(rows[:j]); pools=[v for v in p if v[1]==-side]
        if not pools:continue
        level=pools[-1][2]
        if not (sw['l']<level<sw['c'] if side==1 else sw['h']>level>sw['c']):continue
        # Confirm the break after sweep: break of already observed pre-sweep local structure.
        prior=rows[j-5:j]; trigger=max(r['h'] for r in prior) if side==1 else min(r['l'] for r in prior)
        if not (rows[-2]['c']<=trigger<b['c'] if side==1 else rows[-2]['c']>=trigger>b['c']):continue
        flow=[r for r in rows[max(0,j-3):] if r['flow_ok']]
        if len(flow)!=len(rows[max(0,j-3):]):return dict(reason='스윕 전후 실제 체결 데이터 부족',sweep=sw['s'])
        v=sum(r['v'] for r in flow); delta=sum(r['buy']-r['sell'] for r in flow); whale=sum(r['lb']-r['ls'] for r in flow)
        if v<=0:return None
        before=rows[max(0,j-3):j+1]; vb=sum(r['v'] for r in before); db=sum(r['buy']-r['sell'] for r in before)
        # Opposite aggressive flow at a rejected level: absorption candidate, not identity/intent.
        absorption=side*db<0 and (sw['c']-sw['l'] if side==1 else sw['h']-sw['c'])>=.35*atr
        cvd=side*delta/v; large=side*whale/v
        books=[r['imb'] for r in rows[j:] if r['imb'] is not None]; book=side*avg(books) if books else None
        aligned=int(cvd>=.04)+int(large>=.015)+int(book is not None and book>=.10)
        if not absorption:return dict(reason='흡수·매집/분산 후보 미확인',sweep=sw['s'])
        if aligned<2:return dict(reason='CVD·대량체결·호가 중 2개 이상 동의 필요',sweep=sw['s'])
        st=structure(rows[:j]); kind='CHoCH' if st and st['trend']==-side else 'BOS' if st and st['trend']==side else '구조 돌파'
        # FVG and last opposing candle are descriptive confirmed zones.
        fvg=None
        for i in range(j+2,len(rows)):
            a,z=rows[i-2],rows[i]
            if side==1 and z['l']>a['h']:fvg=[a['h'],z['l']]
            if side==-1 and z['h']<a['l']:fvg=[z['h'],a['l']]
        ob=next(([r['l'],r['h']] for r in reversed(rows[j:-1]) if side*(r['c']-r['o'])<0),None)
        sl=(min(r['l'] for r in rows[j:])-.15*atr) if side==1 else (max(r['h'] for r in rows[j:])+.15*atr)
        ref=b['c']; risk=side*(ref-sl)/ref
        targets=unspent_targets(rows,side,ref)
        if not targets:return dict(reason='관측된 반대 유동성 목표 없음',sweep=sw['s'])
        tp=targets[0]; reward=side*(tp-ref)/ref
        if not (.0005<=risk<=.012 and reward>COST and (reward-COST)/(risk+COST)>=1.2):return dict(reason='유동성 목표 손익비 부족 또는 위험폭 초과',sweep=sw['s'])
        return dict(side=side,sweep=sw['s'],level=level,trigger=trigger,kind=kind,absorption=True,cvd=cvd,large=large,book=book,aligned=aligned,ob=ob,fvg=fvg,sl=sl,tp=tp,atr=atr,ref=ref,reason='후보')
    return None

def chart_structure(rows,tf):
    """Display-only confirmed price structure. No trading or learning side effects."""
    step=tf*60000;events=[];zones=[];levels=[];swings={1:[],-1:[]};used=set();swept=set();active=[];segment=[]
    for r in rows:
        if segment and r['s']-segment[-1]['s']!=step:
            for z in active:z['end']=segment[-1]['s']+step
            for z in levels:
                if z['end'] is None:z['end']=segment[-1]['s']+step
            active=[];segment=[];swings={1:[],-1:[]};used=set();swept=set()
        # Pivot with two completed bars on either side, known before this bar.
        if len(segment)>=5:
            a=segment[-5:];p=a[2];other=a[:2]+a[3:]
            for side,key,cmp in ((1,'h',lambda x,y:x>y),(-1,'l',lambda x,y:x<y)):
                if all(cmp(p[key],q[key]) for q in other):
                    if swings[side]:
                        old=swings[side][-1][2]
                        if old['end'] is None:old['end']=r['s']
                    lev=dict(start=r['s'],end=None,price=p[key],side=side,pivot=p['s']);levels.append(lev)
                    swings[side].append((p['s'],p[key],lev))
        # Stop showing zones once fully crossed; preserve historical extent.
        for z in active[:]:
            if (z['side']==1 and r['l']<=z['lo']) or (z['side']==-1 and r['h']>=z['hi']):
                z['end']=r['s'];active.remove(z)
        if len(segment)>=2:
            a=segment[-2]
            for side,lo,hi in ((1,a['h'],r['l']),(-1,r['h'],a['l'])):
                if hi>lo:
                    z=dict(kind='FVG',side=side,start=r['s'],end=None,lo=lo,hi=hi);zones.append(z);active.append(z)
        trend=0
        if all(len(swings[k])>=2 for k in (1,-1)):
            dh=swings[1][-1][1]-swings[1][-2][1];dl=swings[-1][-1][1]-swings[-1][-2][1]
            trend=1 if dh>0 and dl>0 else -1 if dh<0 and dl<0 else 0
        if segment:
            prev=segment[-1]
            for side in (1,-1):
                if not swings[side]:continue
                pivot,price,lev=swings[side][-1];key=(side,pivot)
                if key not in used and key not in swept and (r['h']>price>r['c'] if side==1 else r['l']<price<r['c']):
                    swept.add(key);events.append(dict(kind='SWEEP',s=r['s'],side=-side,price=price,pivot=pivot))
                if key not in used and (prev['c']<=price<r['c'] if side==1 else prev['c']>=price>r['c']):
                    used.add(key);lev['end']=r['s'];kind='CHoCH' if trend==-side else 'BOS' if trend==side else 'BREAK'
                    events.append(dict(kind=kind,s=r['s'],side=side,price=price,pivot=pivot))
                    ob=next((q for q in reversed(segment[-12:]) if side*(q['c']-q['o'])<0),None)
                    if ob and (r['c']>ob['h'] if side==1 else r['c']<ob['l']):
                        z=dict(kind='OB 후보',side=side,start=r['s'],end=None,lo=ob['l'],hi=ob['h']);zones.append(z);active.append(z)
        segment.append(r)
    return dict(events=events,zones=zones,levels=levels)

# V13.2: read-only confirmed price levels and out-of-sample historical analog counts.
SR_WINDOW132=30
SR_HORIZON132=10
SR_REACTION132=3
SR_MIN132=20

def sr_candidates132(rows,tf):
    if len(rows)<5:return []
    step=tf*60000;ref=rows[-1]['c'];segments=[];seg=[]
    for r in rows:
        if seg and r['s']-seg[-1]['s']!=step:segments.append(seg);seg=[]
        seg.append(r)
    if seg:segments.append(seg)
    tr=[max(b['h']-b['l'],abs(b['h']-a['c']),abs(b['l']-a['c'])) for z in segments for a,b in zip(z,z[1:])]
    if len(tr)<5:return []
    atr=avg(tr[-14:]);tol=max(ref*.0003,atr*.18)
    if not atr or not math.isfinite(atr):return []
    clusters=[]
    for seg in segments:
        idx={r['s']:i for i,r in enumerate(seg)}
        for ts,side,px in pivots(seg):
            i=idx[ts];r=seg[i];confirm=seg[i+2]['s'];later=[q for q in rows if q['s']>confirm]
            if side*(px-ref)<max(tol,atr*.15) or side*(px-ref)>5*atr:continue
            if any(side*(q['c']-px)>tol for q in later):continue
            rejection=(px-max(r['o'],r['c'])) if side==1 else (min(r['o'],r['c'])-px)
            volume=avg([q['v'] for q in seg[max(0,i-10):i]])
            point=dict(price=px,ts=ts,reject=rejection>=.5*atr,volume=bool(volume and r['v']>=1.3*volume))
            match=next((c for c in clusters if c['side']==side and abs(c['anchor']-px)<=tol),None)
            if match:match['points'].append(point)
            else:clusters.append(dict(side=side,anchor=px,points=[point]))
    result=[]
    for c in clusters:
        ps=c['points'];side=c['side'];px=round(avg([p['price'] for p in ps]),1);distance=side*(px-ref)/atr
        if distance<=0 or distance>5:continue
        age=(rows[-1]['s']-max(p['ts'] for p in ps))/step
        evidence=[len(ps)>=2,any(p['reject'] for p in ps),age<=30,any(p['volume'] for p in ps)]
        strength=1+sum(evidence);band=next(i for i,v in enumerate((.5,1,2,3,5)) if distance<=v)
        result.append(dict(side=side,price=px,strength=strength,touches=len(ps),distance=distance,band=band,age=age,evidence=evidence,atr=atr))
    return sorted(result,key=lambda z:(z['distance'],-z['strength']))

def sr_reaction132(level,rows):
    side, price = level['side'],level['price']
    distance = level['atr']*.5
    for bar in rows:
        opened = side*(bar['o']-price)
        if opened >= distance:
            return 'break'
        if opened <= -distance:
            return 'bounce'
        crossed = side*((bar['h'] if side == 1 else bar['l'])-price) >= distance
        rejected = side*((bar['l'] if side == 1 else bar['h'])-price) <= -distance
        if crossed and rejected:
            return 'ambiguous'
        if crossed:
            return 'break'
        if rejected:
            return 'bounce'
    return 'flat'


def sr_analog132(rows,tf):
    # At each historical origin use only the preceding 30 candles. Outcomes use
    # the following ten complete candles. No overlapping outcome windows.
    step=tf*60000;stats=defaultdict(lambda:[0,0]);reactions=defaultdict(Counter);origins=0
    for i in range(SR_WINDOW132-1,len(rows)-SR_HORIZON132):
        if (rows[i]['s']//step)%SR_HORIZON132:continue
        start=i-SR_WINDOW132+1;end=i+SR_HORIZON132
        if rows[end]['s']-rows[start]['s']!=(end-start)*step:continue
        past=rows[start:i+1];future=rows[i+1:end+1];hi=max(r['h'] for r in future);lo=min(r['l'] for r in future);seen=set();origins+=1
        # Every second reach origin keeps the reach + reaction windows disjoint.
        after=end+SR_REACTION132
        reaction_sample=(rows[i]['s']//step)%(2*SR_HORIZON132)==0 and after<len(rows)
        reaction_sample=reaction_sample and rows[after]['s']-rows[end]['s']==SR_REACTION132*step
        for z in sr_candidates132(past,tf):
            key=(z['side'],z['band'])
            if key in seen:continue
            seen.add(key);hit=int(hi>=z['price'] if z['side']==1 else lo<=z['price'])
            keys=(key,key+(int(z['strength']>=4),))
            for k in keys:
                stats[k][0]+=1;stats[k][1]+=hit
            if hit and reaction_sample:
                touch=next(j for j in range(i+1,end+1)
                           if (rows[j]['h']>=z['price'] if z['side']==1 else rows[j]['l']<=z['price']))
                outcome=sr_reaction132(z,rows[touch+1:touch+1+SR_REACTION132])
                for k in keys:
                    reactions[k][outcome]+=1
    return stats,reactions,origins

def sr_state132(engine,tf,t,live):
    step=tf*60000;latest=engine.rows(tf,t,1)
    if not latest:return dict(levels=[],reason='저장 가격봉 부족',horizon=SR_HORIZON132,tf=tf)
    last=latest[-1]['s'];fresh=last==bucket(t,tf)-step
    # Cache by confirmed candle, not every websocket price update. Refresh same bar periodically for archive repair.
    key=(tf,last,latest[-1]['c'],t//60000)
    cache=getattr(engine,'_sr132_cache',{})
    if key not in cache:
        rows=engine.rows(tf,t,5000)
        tail=rows[-SR_WINDOW132:];continuous=len(tail)==SR_WINDOW132 and tail[-1]['s']-tail[0]['s']==(SR_WINDOW132-1)*step
        candidates=sr_candidates132(tail,tf);stats,reactions,origins=sr_analog132(rows,tf) if continuous else ({},{},0)
        for z in candidates:
            k=(z['side'],z['band']);exact=stats.get(k+(int(z['strength']>=4),),[0,0]);broad=stats.get(k,[0,0]);n,h=exact if exact[0]>=SR_MIN132 else broad
            z.update(n=n,hits=h,p=h/n if n>=SR_MIN132 else None,cohort='거리·강도' if exact[0]>=SR_MIN132 else '거리',interval=None)
            exact_reaction=reactions.get(k+(int(z['strength']>=4),),Counter())
            precise=sum(exact_reaction.values())-exact_reaction['ambiguous']>=SR_MIN132
            reaction=exact_reaction if precise else reactions.get(k,Counter())
            rn=sum(reaction.values())-reaction['ambiguous']
            z['reaction']=dict(n=rn, ambiguous=reaction['ambiguous'], cohort='거리·강도' if precise else '거리',
                               bounce=reaction['bounce']/rn if rn>=SR_MIN132 else None,
                               breakout=reaction['break']/rn if rn>=SR_MIN132 else None,
                               flat=reaction['flat']/rn if rn>=SR_MIN132 else None)
            if z['p'] is not None:
                p=z['p'];d=1+3.8416/n;m=(p+1.9208/n)/d;w=1.96*math.sqrt(p*(1-p)/n+3.8416/(4*n*n))/d;z['interval']=[max(0,m-w),min(1,m+w)]
        cache={k:v for k,v in cache.items() if k[0]!=tf};cache[key]=(candidates,continuous,origins,len(rows));engine._sr132_cache=cache
    candidates,continuous,origins,stored=cache[key];ref=latest[-1]['c'];levels=[]
    for side in (1,-1):
        selected=[];seen_bands=set()
        for z in candidates:
            if z['side']!=side or z['band'] in seen_bands:continue
            seen_bands.add(z['band'])
            if live is not None and side*(z['price']-live)<=0:continue
            if any(abs(z['price']-q['price'])<.45*z['atr'] for q in selected):continue
            q=dict(z)
            if not fresh or not continuous:
                q['p']=None;q['interval']=None
                q['reaction']=dict(q['reaction'],bounce=None,breakout=None,flat=None)
            selected.append(q)
            if len(selected)==2:break
        levels.extend(selected)
    return dict(tf=tf,ref=ref,asof=last+step,horizon=SR_HORIZON132,minutes=tf*SR_HORIZON132,reaction_minutes=tf*SR_REACTION132,levels=levels,origins=origins,stored=stored,continuous=continuous,fresh=fresh,reason='확정봉 기준' if fresh and continuous else '잠정 레벨 · 연속 30봉 또는 최신봉 부족',min_n=SR_MIN132)

def smc_observation(rows,side,mode="full"):
    if len(rows)<40:return dict(side=side,reason='연속 가격봉 부족',score=None)
    b=rows[-1];atr=avg([max(r['h']-r['l'],abs(r['h']-p['c']),abs(r['l']-p['c'])) for p,r in zip(rows[-15:-1],rows[-14:])])
    if not atr:return dict(side=side,reason='ATR 부족',score=None)
    st=structure(rows);sw=None;level=None;trigger=None;broken=False
    for j in range(len(rows)-1,max(5,len(rows)-9),-1):
        r=rows[j];pool=[p for p in pivots(rows[:j]) if p[1]==-side]
        if not pool:continue
        lv=pool[-1][2]
        if (r['l']<lv<r['c'] if side==1 else r['h']>lv>r['c']):
            sw=j;level=lv;trigger=(max(q['h'] for q in rows[j-5:j]) if side==1 else min(q['l'] for q in rows[j-5:j]));broken=any(side*(q['c']-trigger)>0 for q in rows[j+1:]);break
    recent=rows[-4:]; observed=[r for r in recent if r['flow_ok']]; flow_ok=len(observed)>=(4 if mode=='full' else 2) and sum(r['v'] for r in observed)>0
    cvd=large=book=None;absorption=None
    if flow_ok:
        v=sum(r['v'] for r in observed);cvd=side*sum(r['buy']-r['sell'] for r in observed)/v;large=side*sum(r['lb']-r['ls'] for r in observed)/v
        books=[r['imb'] for r in recent if r['imb'] is not None]
        if len(books)>=(4 if mode=='full' else 2):book=side*avg(books)
    if sw is not None:
        pre=rows[max(0,sw-3):sw+1];q=rows[sw]
        if all(r['flow_ok'] for r in pre):absorption=side*sum(r['buy']-r['sell'] for r in pre)<0 and (q['c']-q['l'] if side==1 else q['h']-q['c'])>=.35*atr
    br=bool(st and st['break_side']==side);ref=b['c'];p=pivots(rows[:-1]);targets=unspent_targets(rows,side,ref);tp=targets[0] if targets else None
    window=rows[sw:] if sw is not None else rows[-5:];sl=min(r['l'] for r in window)-.15*atr if side==1 else max(r['h'] for r in window)+.15*atr
    risk=side*(ref-sl)/ref;reward=side*(tp-ref)/ref if tp is not None else None;rr=(reward-COST)/(risk+COST) if reward is not None and risk>0 else None
    aligned=sum(v is not None and v>=cut for v,cut in ((cvd,.04),(large,.015),(book,.10)))
    checks=[sw is not None,broken or br,absorption,cvd>=.04 if cvd is not None else None,large>=.015 if large is not None else None,book>=.10 if book is not None else None]
    score=sum(x is True for x in checks);known=sum(x is not None for x in checks)
    # Broader research than strict entry; requires real flow and a confirmed SMC event.
    eligible=(flow_ok or mode=='price') and (sw is not None or br) and tp is not None and .0005<=risk<=.012 and rr is not None and rr>=.5
    x=[1.,float(sw is not None),float(broken or br),float(absorption is True),float(absorption is not None),clip((cvd or 0)*3),clip((large or 0)*8),clip(book or 0),float(book is not None),clip((rr or 0)/3)] if eligible else None
    if mode=='price':
        cvd=large=book=absorption=None;aligned=0;score=int(sw is not None)+int(broken or br);known=2
        x=[1.,float(sw is not None),float(broken or br),clip((rr or 0)/3),clip(atr/ref*100),clip(side*(ref/rows[-5]['c']-1)*100)] if eligible else None
    elif mode=='partial' and x is not None:x=x+[len(observed)/4]
    reason='연구 조건 충족' if eligible else ('실제 체결 4봉 부족' if mode=='full' else '실제 체결 2봉 부족') if not flow_ok and mode!='price' else '스윕/구조 이벤트 대기' if sw is None and not br else '유동성 목표 또는 위험폭 부족'
    return dict(side=side,score=score,known=known,total=6,sweep=rows[sw]['s'] if sw is not None else None,level=level,trigger=trigger,broken=broken or br,absorption=absorption,cvd=cvd,large=large,book=book,aligned=aligned,tp=tp,sl=sl,rr=rr,ref=ref,x=x,reason=reason,flow_coverage=len(observed),mode=mode)

# V9.1.5: separate, prospective multi-strategy paper engine.
STRATEGIES915={'sweep':'유동성 스윕 반전','choch':'CHoCH 반전','bos':'BOS 추세','ob':'OB 리테스트','fvg':'FVG 리테스트','cvd':'CVD 다이버전스','absorb':'대량 체결 흡수','trap':'가짜 돌파','liquidity':'유동성 돌파','range':'박스권 수급 돌파','trend_follow':'추세 추종'}
MODES915={'safe':80,'normal':70,'active':60,'scalp':50}

def smc_geometry(rows,tf):
    return structure(rows) or {},chart_structure(rows,tf)['events'],chart_structure(rows[:-1],tf)['zones']

def smc_learning_plans(rows,tf):
    geometry=smc_geometry(rows,tf)
    return [p for side in (1,-1) for p in setups915(rows,tf,side,geometry=geometry)]

def setups915(rows,tf,side,diagnostic=None,*,geometry=None):
    if len(rows)<30:return []
    b=rows[-1];prev=rows[-2];ref=b['c'];atr=avg([max(r['h']-r['l'],abs(r['h']-p['c']),abs(r['l']-p['c'])) for p,r in zip(rows[-15:-1],rows[-14:])]);step=tf*60000
    if not atr:return []
    st,events,zones=geometry if geometry is not None else smc_geometry(rows,tf);recent=rows[-4:]
    obs=[r for r in recent if r['flow_ok'] and r['v']>0];vol=sum(r['v'] for r in obs);cvd=side*sum(r['buy']-r['sell'] for r in obs)/vol if len(obs)>=2 and vol else None;whale=side*sum(r['lb']-r['ls'] for r in obs)/vol if len(obs)>=2 and vol else None
    books=[r['imb'] for r in recent if r['imb'] is not None];book=side*avg(books) if len(books)>=2 else None
    sweep=next((q for q in reversed(events) if q['kind']=='SWEEP' and q['side']==side and q['s']>=b['s']-2*step),None)
    br=next((q for q in reversed(events) if q['kind'] in ('BOS','CHoCH','BREAK') and q['side']==side and q['s']==b['s']),None)
    bull=side*(b['c']-b['o'])>0;follow=side*(b['c']-prev['c'])>0
    support=st.get('trend')==side or bool(br) or (bull and follow and bool(sweep))
    zonehits={}
    for z in reversed(zones):
        if z['side']!=side or z['end'] is not None or b['s']-z['start']>30*step:continue
        if prev['l']<=z['hi'] and prev['h']>=z['lo']:continue # fresh retest, not every bar inside
        if b['l']<=z['hi'] and b['h']>=z['lo'] and (ref>z['hi'] if side==1 else ref<z['lo']) and bull:zonehits.setdefault('ob' if z['kind'].startswith('OB') else 'fvg',z)
    prevflow=rows[-8:-4];v0=sum(r['v'] for r in prevflow if r['flow_ok']);div=False
    if len(obs)>=2 and all(r['flow_ok'] for r in prevflow) and v0 and cvd is not None:
        old=side*sum(r['buy']-r['sell'] for r in prevflow)/v0
        div=side*(ref/rows[-8]['c']-1)<0 and cvd>max(.03,old+.07) and bull
    absorption=False
    if b['flow_ok'] and b['v']>0:
        absorption=side*(b['buy']-b['sell'])/b['v']<-.05 and side*(b['lb']-b['ls'])/b['v']<-.015 and (ref-b['l'] if side==1 else b['h']-ref)>.45*atr and bull
    prior=rows[-11:-1];edge=max(r['h'] for r in prior) if side==1 else min(r['l'] for r in prior)
    breakout=side*(ref-edge)>0 and side*(prev['c']-edge)<=0
    squeeze=(max(r['h'] for r in prior)-min(r['l'] for r in prior))<4*atr
    failed=bool(sweep and sweep['s']==b['s'] and bull and (abs(b['c']-b['o'])>.2*atr))
    # 신호봉이 시작되기 전에 확정된 평균을 기준으로 눌림과 회복을 확인한다.
    fast=avg([r['c'] for r in rows[-9:-1]])
    slow=avg([r['c'] for r in rows[-22:-1]])
    old_slow=avg([r['c'] for r in rows[-25:-4]])
    wick='l' if side==1 else 'h'
    trend_checks={
        '연속 확정봉 25개':all(y['s']-x['s']==step for x,y in zip(rows[-25:-1],rows[-24:])),
        '이동평균 정렬·기울기':side*(fast-slow)>=.25*atr and side*(slow-old_slow)>0,
        '8봉 평균 첫 눌림':side*(prev[wick]-fast)>0 and side*(b[wick]-fast)<=0,
        '21봉 평균 방어':side*(b[wick]-slow)>0,
        '방향 회복 마감':bull and .10*atr<=side*(ref-fast)<=atr,
    }
    triggers={'sweep':bool(sweep and sweep['s']==b['s'] and bull),'choch':bool(br and br['kind']=='CHoCH'),'bos':bool(br and br['kind']=='BOS'),'ob':'ob' in zonehits,'fvg':'fvg' in zonehits,'cvd':div,'absorb':absorption,'trap':failed,'liquidity':breakout,'range':breakout and squeeze and cvd is not None and cvd>.04,'trend_follow':all(trend_checks.values())}
    # Score absolute evidence; missing inputs never earn points. Price-only cohort is explicitly separate.
    price_structure=25 if support or (bull and follow and zonehits) or breakout else 0
    components={'structure':25 if price_structure or (bull and follow and (div or absorption)) else 0,'sweep':20 if sweep else 0,'cvd':15 if cvd is not None and cvd>=.04 else 0,'zone':10 if zonehits else 0,'whale':10 if whale is not None and whale>=.015 else 0,'book':5 if book is not None and book>=.10 else 0}
    if diagnostic is not None:
        # Diagnostic only: preserve the exact existing trigger and candidate calculations.
        def check(name,value):return dict(name=name,ok=None if value is None else bool(value))
        def zone_checks(kind):
            zz=[z for z in zones if z['side']==side and z['end'] is None and b['s']-z['start']<=30*step and ('ob' if z['kind'].startswith('OB') else 'fvg')==kind]
            options=[[check('유효 구역',True),check('신규 접근',not(prev['l']<=z['hi'] and prev['h']>=z['lo'])),check('구역 접촉',b['l']<=z['hi'] and b['h']>=z['lo']),check('구역 밖 마감',ref>z['hi'] if side==1 else ref<z['lo']),check('방향 캔들',bull)] for z in zz]
            return max(options,key=lambda a:sum(c['ok'] is True for c in a)) if options else [check('유효 구역',False),check('신규 접근',None),check('구역 접촉',None),check('구역 밖 마감',None),check('방향 캔들',bull)]
        old_ok=bool(len(obs)>=2 and all(r['flow_ok'] for r in prevflow) and v0 and cvd is not None)
        old=side*sum(r['buy']-r['sell'] for r in prevflow)/v0 if old_ok else None
        bflow=bool(b['flow_ok'] and b['v']>0)
        current_sweep=bool(sweep and sweep['s']==b['s'])
        parts={
          'sweep':[check('현재 봉 스윕',current_sweep),check('방향 캔들',bull)],
          'choch':[check('현재 봉 구조 돌파',bool(br)),check('CHoCH 분류',br['kind']=='CHoCH' if br else None)],
          'bos':[check('현재 봉 구조 돌파',bool(br)),check('BOS 분류',br['kind']=='BOS' if br else None)],
          'ob':zone_checks('ob'),'fvg':zone_checks('fvg'),
          'cvd':[check('최근·이전 수급 확보',old_ok),check('가격 역방향',side*(ref/rows[-8]['c']-1)<0),check('CVD 개선',cvd>max(.03,old+.07) if old_ok else None),check('방향 캔들',bull)],
          'absorb':[check('현재 봉 체결 확보',bflow),check('역방향 순체결',side*(b['buy']-b['sell'])/b['v']<-.05 if bflow else None),check('역방향 대량 체결',side*(b['lb']-b['ls'])/b['v']<-.015 if bflow else None),check('가격 거부 반응',(ref-b['l'] if side==1 else b['h']-ref)>.45*atr),check('방향 캔들',bull)],
          'trap':[check('현재 봉 스윕',current_sweep),check('방향 캔들',bull),check('몸통 크기',abs(b['c']-b['o'])>.2*atr)],
          'liquidity':[check('직전 10봉 경계 돌파',side*(ref-edge)>0),check('신규 돌파',side*(prev['c']-edge)<=0)],
          'range':[check('신규 경계 돌파',breakout),check('가격 압축',squeeze),check('수급 방향 일치',cvd>.04 if cvd is not None else None)],
          'trend_follow':[check(name,value) for name,value in trend_checks.items()]}
        diagnostic.update(components=components.copy(),known={'structure':True,'sweep':True,'cvd':cvd is not None,'zone':True,'whale':whale is not None,'book':book is not None},flow_n=len(obs),book_n=len(books),price_structure=price_structure,parts=parts,triggers=triggers.copy(),rejected={})
    out=[]
    for key,hit in triggers.items():
        if not hit:continue
        z=zonehits.get(key);anchor=(z['lo'] if side==1 else z['hi']) if z else (min(r['l'] for r in rows[-3:]) if side==1 else max(r['h'] for r in rows[-3:]))
        # Limit retrace into confirmed zone / recent impulse. No fill at signal bar.
        entry=ref-side*.15*atr
        if z:entry=min(ref,z['hi']) if side==1 else max(ref,z['lo'])
        evidence=components
        structure_score=price_structure
        if key=='trend_follow':
            entry=fast
            anchor=b[wick]
            structure_score=25
            evidence=dict(components,structure=25,sweep=0,zone=0,trend_pullback=20)
        sl=anchor-side*.12*atr
        if entry<=0:
            if diagnostic is not None:diagnostic['rejected'][key]='진입가 오류'
            continue
        risk=side*(entry-sl)/entry
        if not .00035<=risk<=.012:
            if diagnostic is not None:diagnostic['rejected'][key]='위험폭 허용 범위 밖 (0.035~1.2%)'
            continue
        targets=unspent_targets(rows,side,entry)
        tp=next((p for p in targets if side*(p-entry)/entry>COST and (side*(p-entry)/entry-COST)/(risk+COST)>=.7),None)
        # No unspent target: measured move is a distinct research-only projection, not a liquidity level.
        projected=tp is None
        if projected:tp=entry+side*entry*(1.15*(risk+COST)+COST)
        if tp<=0:
            if diagnostic is not None:diagnostic['rejected'][key]='목표 가격 오류'
            continue
        price_score=structure_score+evidence['sweep']+evidence['zone']+evidence.get('trend_pullback',0)
        x=[1.,evidence['structure']/25,evidence['sweep']/20,evidence['zone']/10,clip((cvd or 0)*3),float(cvd is not None),clip((whale or 0)*8),float(whale is not None),clip(book or 0),float(book is not None),clip(risk*100),float(projected)]
        out.append(dict(strategy=key,side=side,ref=ref,limit=entry,tp=tp,sl=sl,projected=projected,score=sum(evidence.values()),components=evidence,price_structure=structure_score,price_score=price_score,x=x,coverage=len(obs),book_coverage=len(books)))
    return out

# Strategy competition: observed prospective paper outcomes only; no trade gating.
COMP_MIN=40; COMP_DAYS=5; COMP_WINDOW=30; COMP_CAP=120

def competition_stats(rows):
    # rows chronological by outcome availability, not by signal time.
    settled=[r for r in rows if r['net'] is not None]; values=[r['net'] for r in settled]
    daily=defaultdict(list); equity=peak=dd=0.; grosswin=grossloss=0.
    for r in settled:
        v=r['net']; daily[(r['closed']+r['tf']*60000+9*3600000)//86400000].append(v)
        equity+=v;peak=max(peak,equity);dd=max(dd,peak-equity)
        grosswin+=max(0.,v);grossloss+=max(0.,-v)
    days=[avg(v) for v in daily.values()]; dm=avg(days); lower=None
    if len(days)>=2:
        sd=math.sqrt(sum((x-dm)**2 for x in days)/(len(days)-1));lower=dm-2*sd/math.sqrt(len(days))
    evaluated=[r for r in settled if r['p'] is not None and r['y'] is not None]
    # Conservative heuristic, not a confidence guarantee or independent-trade test.
    eligible=len(values)>=COMP_MIN and len(days)>=COMP_DAYS and avg(values)>0 and lower is not None and lower>0
    resolved=[r for r in rows if r['status']!='gap']; filled=[r for r in resolved if r['entry'] is not None]
    return dict(n=len(values),days=len(days),net=avg(values),daily_net=dm,lower=lower,win=avg([int(v>0) for v in values]),tp=avg([r['y'] for r in settled if r['y'] is not None]),dd=dd if values else None,pf=grosswin/grossloss if grossloss else None,no_loss=bool(values and grosswin>0 and not grossloss),fill=len(filled)/len(resolved) if resolved else None,resolved=len(resolved),gaps=len(rows)-len(resolved),evaluated=len(evaluated),brier=avg([(r['p']-r['y'])**2 for r in evaluated]),eligible=eligible)

class Competition920:
    def __init__(self,m):
        self.m=m;self.db=m.db;self.cache=None;self.cached_at=None
        self.db.executescript("""CREATE INDEX IF NOT EXISTS comp920_closed ON multi915(tf,tier,strategy,closed);
CREATE TABLE IF NOT EXISTS comp920_pick(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,tier TEXT,tag TEXT,leader TEXT,asof INTEGER,n INTEGER,days INTEGER,lower REAL,PRIMARY KEY(s,tf,strategy,side));""")
    def invalidate(self):self.cache=None;self.cached_at=None
    def board(self,t):
        if self.cache is not None and 0<=t-self.cached_at<15000:return self.cache
        groups=[]; start=t-COMP_WINDOW*86400000
        for tf in (1,3,5):
            for tier in ('price','flow'):
                entries=[]
                for k in STRATEGIES915:
                    if tier=='price' and k in ('cvd','absorb','range'):continue
                    rows=[dict(r) for r in reversed(self.db.execute("SELECT tf,closed,net,y,p,status,entry FROM multi915 WHERE tf=? AND tier=? AND strategy=? AND closed>=? AND closed<=? AND status NOT IN ('waiting','open') ORDER BY closed DESC,s DESC,side DESC LIMIT ?",(tf,tier,k,start-tf*60000,t-tf*60000,COMP_CAP)).fetchall())]
                    a=competition_stats(rows);a.update(strategy=k,label=STRATEGIES915[k]);entries.append(a)
                entries.sort(key=lambda a:(not a['eligible'],a['lower'] is None,-(a['lower'] or 0),-a['n'],a['strategy']))
                leader=next((a['strategy'] for a in entries if a['eligible']),None)
                for a in entries:a['tag']='leader' if a['strategy']==leader else 'challenger' if a['eligible'] else 'research'
                groups.append(dict(tf=tf,tier=tier,leader=leader,entries=entries))
        self.cache=dict(asof=t,min_n=COMP_MIN,min_days=COMP_DAYS,window_days=COMP_WINDOW,cap=COMP_CAP,groups=groups);self.cached_at=t;return self.cache
    def pick(self,board,tf,k,tier):
        group=next(g for g in board['groups'] if g['tf']==tf and g['tier']==tier); a=next(a for a in group['entries'] if a['strategy']==k)
        return dict(tag=a['tag'],leader=group['leader'],asof=board['asof'],n=a['n'],days=a['days'],lower=a['lower'])
    def record(self,s,tf,k,side,tier,pick):
        self.db.execute('INSERT OR IGNORE INTO comp920_pick VALUES(?,?,?,?,?,?,?,?,?,?,?)',(s,tf,k,side,tier,pick['tag'],pick['leader'],pick['asof'],pick['n'],pick['days'],pick['lower']))
    def state(self,t):
        board=self.board(t);cohorts=[dict(r) for r in self.db.execute("SELECT c.tf,c.tier,c.tag,count(*) candidates,count(m.net) settled,avg(m.net) net,avg(CASE WHEN m.net IS NOT NULL THEN m.net>0 END) win FROM comp920_pick c JOIN multi915 m USING(s,tf,strategy,side) WHERE c.asof<=? AND (m.closed IS NULL OR m.closed+m.tf*60000<=?) GROUP BY c.tf,c.tier,c.tag",(t,t))];return dict(board,cohorts=cohorts)

ALERT_STATUS={'TP':'🎯 익절','SL':'🛑 손절','timeout':'⏱ 시간 종료','AI_EXIT':'🧠 AI 조기 종료','unfilled':'⌛ 미체결','gap':'⚠️ 데이터 누락','invalid_entry':'⚠️ 진입 취소','open':'✅ 모의 체결','candidate':'🔔 신규 신호'}
ALERT_TIER={'price':'가격 연구','flow':'수급 연구','partial':'부분 수급','full':'전체 수급'}
ALERT_TAG={'leader':'🏆 우선','challenger':'경쟁','research':'탐색'}
def alert_time(s,tf):
    return datetime.datetime.fromtimestamp((s+tf*60000)/1000,datetime.timezone(datetime.timedelta(hours=9))).strftime('%m/%d %H:%M KST')
def alert_num(x):return '—' if x is None else f'{x:,.2f}'
def alert_head(status,side,tf,s,source):
    return f'{ALERT_STATUS.get(status,status)}  |  {"🟢 LONG" if side==1 else "🔴 SHORT"}\nBTCUSDT · {tf}분 · {source}\n{alert_time(s,tf)} (봉 마감)'
def alert_prices(entry,tp,sl,label='지정가'):
    return f'📍 {label}  {alert_num(entry)}\n🎯 TP  {alert_num(tp)}\n🛑 SL  {alert_num(sl)}'
def alert_result(status,entry,exit,net):
    if net is None:return '평가 제외 · 수익률 미산정'
    return f'{"🟢" if net>0 else "🔴" if net<0 else "⚪"} 순수익  {net:+.3%}\n진입  {alert_num(entry)} → 종료  {alert_num(exit)}'
def single_alert(status,side,tf,s,source,entry=None,tp=None,sl=None,exit=None,net=None,extra='',label='기준가'):
    body=alert_prices(entry,tp,sl,label) if status in ('candidate','open') else alert_result(status,entry,exit,net)
    return '\n\n'.join(x for x in (alert_head(status,side,tf,s,source),body,plan_text1212(side,entry,tp,sl) if status in ('candidate','open') else '',extra,'모의매매 · 자동 주문 없음') if x)
def multi_alerts(events):
    # Only group identical event candle, timeframe, side, status and exact prices/P&L.
    # Keep all underlying strategy records and show the originating signal times.
    groups=defaultdict(list)
    for a in events:
        key=tuple(a.get(k) for k in ('status','tf','side','event_s','entry','tp','sl','exit','net','projected','live1212'))
        groups[key].append(a)
    result=[]
    for key,items in groups.items():
        status,tf,side,event_s,entry,tp,sl,exit,net,projected,live_mode=key
        header=alert_head(status,side,tf,event_s,'다중 SMC 연구')
        body=alert_prices(entry,tp,sl,'지정가' if status=='candidate' else '체결가') if status in ('candidate','open') else alert_result(status,entry,exit,net)
        lines=[]
        for a in items:
            label=STRATEGIES915[a['strategy']];tier=ALERT_TIER.get(a['tier'],a['tier'])
            if status=='candidate':
                lines.append(f'• {label} · {tier} · {a["score"]}/{a["threshold"]}점 · {ALERT_TAG[a["tag"]]}'+(f' · {a["context"]}' if a['context']!='신규 후보' else ''))
            else:lines.append(f'• {label} · {tier} · 신호 {alert_time(a["s"],tf)}')
            if a.get('grade'):lines[-1]+=' · '+a['grade']+'등급 / '+REG930.get(a.get('regime'),'미분류')
            if status=='candidate':
                lines[-1]+=' · 기존 봉 AI TP '+(f'{a["p"]:.1%} ({a.get("model_n",0)}회)' if a.get('p') is not None else '미산출')
                if a.get('live1212'):lines[-1]+=' · 실시간 TP '+(f'{a["live_p"]:.1%}' if a['live_p'] is not None else '표본 부족')+f' ({a["live_n"]}회)' 
        foot=('신호 등록 직후 실제 체결 틱 관측 · 잠정 / 확정 검증 분리' if all(a.get('live1212') for a in items) else '다음 전체 봉부터 모의 체결') if status=='candidate' else '봉 기준 모의 체결' if status=='open' else ''
        if status=='candidate':foot+=' · '+('측정폭 목표' if projected else '미소진 유동성 목표')
        if len(items)>1:foot=('동일 조건 '+str(len(items))+'개 전략 · 독립 평가\n'+foot).strip()
        result.append('\n\n'.join(x for x in (header,body,plan_text1212(side,entry,tp,sl) if status in ('candidate','open') else '', '\n'.join(lines),foot,'모의매매 · 자동 주문 없음') if x))
    return result

# V9.3.0: independent market context and prospective direction research.
REG930={'up':'상승 추세','down':'하락 추세','range':'횡보','transition':'구조 전환','volatile':'고변동 혼조','unknown':'데이터 대기'}
FAMILY930={'sweep':'reversal','trap':'reversal','choch':'structure','bos':'structure','liquidity':'structure','ob':'retest','fvg':'retest','cvd':'flow','absorb':'flow','range':'flow','trend_follow':'structure'}
H930=(5,15,30); G930={'C':0,'B':1,'A':2,'S':3}; MIN930=20

def market930(rows,tf):
    if len(rows)<30:return dict(regime='unknown',n=len(rows),flow_n=0,book_n=0)
    r=rows[-20:];b=r[-1];p=b['c']; atr=avg([max(y['h']-y['l'],abs(y['h']-x['c']),abs(y['l']-x['c'])) for x,y in zip(r[:-1],r[1:])])
    if not atr:return dict(regime='unknown',n=len(rows),flow_n=0,book_n=0)
    delta=p-r[0]['c'];path=sum(abs(y['c']-x['c']) for x,y in zip(r[:-1],r[1:]));eff=abs(delta)/path if path else 0
    st=structure(rows) or {}; recent=r[-4:];flows=[x for x in recent if x['flow_ok'] and x['v']>0]; books=[x['imb'] for x in recent if x['imb'] is not None];v=sum(x['v'] for x in flows)
    cvd=sum(x['buy']-x['sell'] for x in flows)/v if len(flows)>=2 and v else None; whale=sum(x['lb']-x['ls'] for x in flows)/v if len(flows)>=2 and v else None
    # Regime is based solely on closed prices, not inferred participant identity.
    trend=st.get('trend',0);br=st.get('break_side',0)
    if st.get('kind')=='CHoCH':reg='transition'
    elif trend==1 and delta>0 and eff>=.22:reg='up'
    elif trend==-1 and delta<0 and eff>=.22:reg='down'
    elif eff<.22:reg='range'
    else:reg='volatile'
    above=unspent_targets(rows,1,p)[:3];below=unspent_targets(rows,-1,p)[:3];absorb=[]
    for side in (1,-1):
        if b['flow_ok'] and b['v']>0 and side*(b['buy']-b['sell'])/b['v']<-.05 and (b['c']-b['l'] if side==1 else b['h']-b['c'])>=.45*atr and side*(b['c']-b['o'])>0:absorb.append(side)
    # Scale-invariant, clipped features; price and measured flow cohorts are distinct.
    x=[clip((p/r[-k]['c']-1)*100) for k in (3,5,10,20)]+[clip(atr/p*100),eff,clip((p-min(z['l'] for z in r))/max(atr,1e-9)/10),clip((max(z['h'] for z in r)-p)/max(atr,1e-9)/10),float(trend),float(br),clip((above[0]-p)/atr/10) if above else 0.,float(bool(above)),clip((p-below[0])/atr/10) if below else 0.,float(bool(below))]
    tier='flow' if cvd is not None else 'price'
    if tier=='flow':x += [clip(cvd*3),clip(whale*8),clip(avg(books) or 0.),float(len(books)>=2),len(flows)/4]
    return dict(regime=reg,n=len(rows),s=b['s'],at=b['s']+tf*60000,ref=p,atr=atr,eff=eff,trend=trend,break_side=br,flow_n=len(flows),book_n=len(books),cvd=cvd,whale=whale,book=avg(books) if len(books)>=2 else None,absorption=absorb,above=above,below=below,tier=tier,x=x,large_buy=sum(z['lb'] for z in flows) if flows else None,large_sell=sum(z['ls'] for z in flows) if flows else None,accumulation='매집 후보' if len(flows)==4 and cvd is not None and cvd<-.04 and b['c']>=recent[0]['o'] and abs(b['c']-recent[0]['o'])<=atr else '분산 후보' if len(flows)==4 and cvd is not None and cvd>.04 and b['c']<=recent[0]['o'] and abs(b['c']-recent[0]['o'])<=atr else '미확인')

# V9.3.1: read-only evidence dashboard. Never queues orders, signals or training.
WEIGHTS931={'structure':25,'sweep':20,'cvd':15,'zone':10,'whale':10,'book':5}

def strength931(rows,atr):
    def window(rs,atr):
        valid_rows=[r for r in rs if r['flow_ok'] and r['v']>0];v=sum(r['v'] for r in valid_rows)
        cvd=sum(r['buy']-r['sell'] for r in valid_rows)/v if len(valid_rows)>=2 and v else None
        whale=sum(r['lb']-r['ls'] for r in valid_rows)/v if len(valid_rows)>=2 and v else None
        delta=rs[-1]['c']-rs[0]['o'];acc=dist=None
        # Strict candidate strength requires all four observations, partial data only reports raw ratios.
        if len(valid_rows)==4 and cvd is not None and atr>0:
            acc=round(100*min(1,max(0,-cvd)/.25)*max(0,1-abs(delta)/atr),1) if cvd<-.04 and 0<=delta<=atr else 0.
            dist=round(100*min(1,max(0,cvd)/.25)*max(0,1-abs(delta)/atr),1) if cvd>.04 and -atr<=delta<=0 else 0.
        return dict(s=rs[-1]['s'],n=len(valid_rows),cvd=cvd,whale=whale,acc=acc,dist=dist,delta=delta)
    out=[]
    for i in range(max(15,len(rows)-7),len(rows)+1):
        hist=rows[max(0,i-20):i];local_atr=avg([max(y['h']-y['l'],abs(y['h']-x['c']),abs(y['l']-x['c'])) for x,y in zip(hist[:-1],hist[1:])]) or 0
        out.append(window(rows[i-4:i],local_atr))
    return out

def candidate931(m,tf,d):
    # 진단과 실시간 등록에 동일한 점수·가격 전용 전환을 적용한다.
    k=d['strategy'];tier='flow' if d['coverage']>=2 else 'price'
    def evaluate(tier):
        x=d['x'] if tier=='flow' else [d['x'][0],d['price_structure']/25,*d['x'][2:4]]+[0.]*6+d['x'][10:]
        w,n,_=m.model(tf,k,tier);p=sigmoid(sum(a*b for a,b in zip(w,x))) if n>=(40 if k=='trend_follow' else 1) else None
        score=(d['score'] if tier=='flow' else d['price_score'])+(15 if n>=40 and p>=.55 else 0)
        return dict(tier=tier,score=score,threshold=m.threshold(tf,k,tier),model_n=n,model_p=p),x
    a,x=evaluate(tier)
    if tier=='flow' and a['score']<a['threshold'] and k not in ('cvd','absorb','range'):return evaluate('price')
    return a,x

def frame931(e,tf,t):
    rows=e.contiguous(tf,t-16000,100);n=len(rows);out=dict(n=n,tf=tf,ready=False,reason='연속 확정봉 30개 필요',sides=[],liquidity=[],strength=[])
    if n<30:return out
    m=e.multi915;a=market930(rows,tf);s=rows[-1]['s'];step=tf*60000
    if 'atr' not in a:out['reason']='변동성 계산 대기';return out
    live=bool(e.connected and e.ack and 0<=t-e.last<30000 and s+step<=t<s+2*step)
    out.update(ready=True,reason='확정봉 기반 관측' if live else '연결 또는 최신봉 대기',s=s,ref=a['ref'],live=live,atr=a['atr'],strength=strength931(rows,a['atr']))
    out['liquidity']=[dict(side=side,price=p,distance=abs(p-a['ref']),pct=abs(p/a['ref']-1),atr=abs(p-a['ref'])/a['atr']) for side,key in ((1,'above'),(-1,'below')) for p in a[key]]
    for side in (1,-1):
        d={};candidates={q['strategy']:q for q in setups915(rows,tf,side,d)}
        if not d:continue
        pts=sum(d['components'].values());known=sum(WEIGHTS931[k] for k,v in d['known'].items() if v)
        strategies=[]
        for k,label in STRATEGIES915.items():
            checks=d['parts'][k];passed=sum(q['ok'] is True for q in checks);missing=sum(q['ok'] is None for q in checks);hit=d['triggers'][k];cand=candidates.get(k);v={};status='조건 대기';reason=' · '.join(q['name'] for q in checks if q['ok'] is not True)
            if hit and not cand:status='위험 필터';reason=d['rejected'].get(k,'가격 필터 제외')
            if cand:
                v,_=candidate931(m,tf,cand)
                if v['tier']=='price' and k in ('cvd','absorb','range'):status='수급 부족';reason='실제 수급 연구 필요'
                elif v['score']<v['threshold']:status='점수 부족';reason=f"기준까지 {v['threshold']-v['score']}점"
                else:
                    prior=e.db.execute('SELECT status,closed,s FROM multi915 WHERE tf=? AND strategy=? AND side=? ORDER BY s DESC LIMIT 1',(tf,k,side)).fetchone()
                    active=e.db.execute("SELECT 1 FROM multi915 WHERE tf=? AND strategy=? AND side=? AND status IN ('waiting','open')",(tf,k,side)).fetchone()
                    if prior and prior['s']==s:status='후보 기록됨';reason='현재 봉 후보 등록 완료'
                    elif active:status='진행 중';reason='동일 전략 기존 후보 유지'
                    elif prior and prior['closed'] is not None and s<=prior['closed']+step:status='재진입 대기';reason='종료 후 휴지 봉'
                    elif not live:status='데이터 대기';reason='실시간 연결 또는 최신 확정봉 확인 필요'
                    else:status='조건 충족';reason='연구 후보 기준 충족 · 신규 등록 보장 아님'
            # A near-warning means one observed unmet subcondition, not a price forecast.
            warn=bool(live and not hit and len(checks)>=2 and passed==len(checks)-1 and missing==0)
            if k in ('choch','bos'):warn=False # an already classified opposite break is not a near signal
            if k in ('sweep','trap') and not checks[0]['ok']:warn=False
            if k in ('ob','fvg') and not all(q['ok'] is True for q in checks[:2]):warn=False
            if k in ('liquidity','range') and not checks[0]['ok']:
                edge=max(r['h'] for r in rows[-11:-1]) if side==1 else min(r['l'] for r in rows[-11:-1])
                warn=warn and 0<=side*(edge-a['ref'])<=.25*a['atr']
            if k in ('cvd','absorb') and not checks[0]['ok']:warn=False
            if k=='trend_follow' and not all(q['ok'] is True for q in checks[:2]):warn=False
            strategies.append(dict(key=k,label=label,checks=checks,passed=passed,total=len(checks),missing=missing,trigger=hit,progress=round(100*passed/len(checks)),status=status,reason=reason,warning=warn,**v))
        out['sides'].append(dict(side=side,score=round(100*pts/85),coverage=round(100*known/85),components=d['components'],known=d['known'],strategies=strategies,warnings=sum(q['warning'] for q in strategies),flow_n=d['flow_n'],book_n=d['book_n']))
    return out

def diagnostics931(e,t):
    # Small time-bucket cache reduces repeated diagnostic chart calculations from API polling.
    key=(t//3000,e.multi915.mode,e.connected,e.ack)
    cache=getattr(e,'_diag931',None)
    if cache and cache[0]==key:return cache[1]
    frames={};errors={}
    for tf in (1,3,5):
        try:frames[str(tf)]=frame931(e,tf,t)
        except Exception as ex:errors[str(tf)]=type(ex).__name__+': '+str(ex)[:100]
    result=dict(frames=frames,errors=errors,at=t,method='rule_evidence_85_normalized',mode=e.multi915.mode)
    e._diag931=(key,result);return result

class Market930:
    def __init__(self,e):
        self.e=e;self.db=e.db;self.error='';self.cache={};self.last_prune=0
        self.db.executescript('''CREATE TABLE IF NOT EXISTS context930(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,tier TEXT,regime TEXT,grade TEXT,tag TEXT,asof INTEGER,agree INTEGER,oppose INTEGER,PRIMARY KEY(s,tf,strategy,side));
CREATE INDEX IF NOT EXISTS context930_group ON context930(tf,tier,regime,strategy);
CREATE TABLE IF NOT EXISTS snapshot930(tf INTEGER,s INTEGER,info TEXT,votes TEXT,PRIMARY KEY(tf,s));
CREATE TABLE IF NOT EXISTS feature930(s INTEGER PRIMARY KEY,tier TEXT,regime TEXT,x TEXT,ref REAL);
CREATE TABLE IF NOT EXISTS label930(s INTEGER,h INTEGER,y INTEGER,ret REAL,available INTEGER,PRIMARY KEY(s,h));
CREATE INDEX IF NOT EXISTS label930_avail ON label930(h,available);
CREATE TABLE IF NOT EXISTS forecast930(s INTEGER,h INTEGER,tier TEXT,regime TEXT,probs TEXT,baseline TEXT,n INTEGER,asof INTEGER,y INTEGER,ret REAL,PRIMARY KEY(s,h));
CREATE TABLE IF NOT EXISTS config930(k TEXT PRIMARY KEY,v TEXT);
CREATE TABLE IF NOT EXISTS route930(s INTEGER PRIMARY KEY,up REAL,down REAL,y INTEGER,available INTEGER);
CREATE TABLE IF NOT EXISTS route_pred930(s INTEGER PRIMARY KEY,probs TEXT,n INTEGER,asof INTEGER,y INTEGER);''')
        row=self.db.execute("SELECT v FROM config930 WHERE k='grade'").fetchone();self.grade=row[0] if row and row[0] in G930 else 'C';self.db.commit()
    def votes(self,candidates):
        sides={1:set(),-1:set()};strategies={1:set(),-1:set()}
        for score,d,tier,p,th in candidates:
            side=d['side'];k=d['strategy'];sides[side].add(FAMILY930[k]);strategies[side].add(k)
        # A family voting both ways is a conflict, never independent agreement.
        shared=sides[1]&sides[-1];return dict(long=len(sides[1]-shared),short=len(sides[-1]-shared),conflict=len(shared),long_strategies=sorted(strategies[1]),short_strategies=sorted(strategies[-1]))
    def rankings(self,tf,tier,reg,t):
        # No pre-upgrade trades are relabeled from future data.
        out=[]
        for k in STRATEGIES915:
            if tier=='price' and k in ('cvd','absorb','range'):continue
            rows=[dict(r) for r in reversed(self.db.execute('SELECT m.tf,m.closed,m.net,m.y,m.p,m.status,m.entry FROM context930 c JOIN multi915 m USING(s,tf,strategy,side) WHERE c.tf=? AND c.tier=? AND c.regime=? AND c.strategy=? AND c.asof<=? AND m.closed>=? AND m.closed<=? ORDER BY m.closed DESC,m.s DESC LIMIT 120',(tf,tier,reg,k,t,t-30*86400000-tf*60000,t-tf*60000)).fetchall())]
            a=competition_stats(rows);a.update(strategy=k,label=STRATEGIES915[k]);out.append(a)
        out.sort(key=lambda a:(a['eligible'],a['lower'] if a['lower'] is not None else -1e9,a['n']),reverse=True);return out
    def scan(self,rows,tf,candidates,t):
        a=market930(rows,tf);v=self.votes(candidates);s=rows[-1]['s']; self.db.execute('INSERT OR IGNORE INTO snapshot930 VALUES(?,?,?,?)',(tf,s,json.dumps(a),json.dumps(v)))
        boards={}
        for tier in {x[2] for x in candidates}:boards[tier]=self.rankings(tf,tier,a['regime'],t)
        return a,v,boards
    def classify(self,a,v,boards,tf,d,tier,t):
        side=d['side'];k=d['strategy'];agree=v['long' if side==1 else 'short'];opp=v['short' if side==1 else 'long'];board=boards.get(tier,[]);lead=bool(board and board[0]['eligible'] and board[0]['strategy']==k)
        flow_agree=tier=='flow' and a.get('cvd') is not None and side*a['cvd']>=.04 and a.get('whale') is not None and side*a['whale']>=.015
        # S requires prospective regime champion and distinct families plus measured flow.
        grade='S' if lead and flow_agree and agree>=2 and not opp and not v['conflict'] else 'A' if agree>=2 and not opp and not v['conflict'] else 'B' if agree>=1 and not opp and not v['conflict'] else 'C'
        tag='leader' if lead else 'research';return grade,tag,agree,opp
    def record(self,s,tf,d,tier,a,classification,t):
        grade,tag,agree,opp=classification;self.db.execute('INSERT OR IGNORE INTO context930 VALUES(?,?,?,?,?,?,?,?,?,?,?)',(s,tf,d['strategy'],d['side'],tier,a['regime'],grade,tag,t,agree,opp))
    def allow(self,grade):return G930[grade]>=G930[self.grade]
    def feature(self,rows):
        a=market930(rows,1)
        if a['regime']=='unknown':return
        self.db.execute('INSERT OR IGNORE INTO feature930 VALUES(?,?,?,?,?)',(a['s'],a['tier'],a['regime'],json.dumps(a['x']),a['ref']))
        if a['above'] and a['below']:self.db.execute('INSERT OR IGNORE INTO route930(s,up,down) VALUES(?,?,?)',(a['s'],a['above'][0],a['below'][0]))
    def route_label(self,s,up,down,t):
        end=s+30*60000
        if end+60000>t:return None
        rows=self.db.execute('SELECT s,h,l FROM candles WHERE tf=1 AND s>? AND s<=? ORDER BY s',(s,end)).fetchall()
        if len(rows)!=30 or any(r['s']!=s+(i+1)*60000 for i,r in enumerate(rows)):return None
        y=2 # neither
        for r in rows:
            hi=r['h']>=up;lo=r['l']<=down
            if hi or lo:y=3 if hi and lo else 0 if hi else 1;break
        return y,end+60000
    def settle_routes(self,t,limit):
        for r in self.db.execute('SELECT s,up,down FROM route930 WHERE y IS NULL AND s<=? AND s>=? ORDER BY s DESC LIMIT ?',(t-31*60000,t-7*86400000,limit)).fetchall():
            q=self.route_label(r['s'],r['up'],r['down'],t)
            if q:self.db.execute('UPDATE route930 SET y=?,available=? WHERE s=?',(*q,r['s']));self.db.execute('UPDATE route_pred930 SET y=? WHERE s=? AND y IS NULL',(q[0],r['s']))
    def predict_route(self,a,t):
        s=a['s'];pool=[]
        for r in self.db.execute('SELECT r.s,r.y,f.x,f.regime FROM route930 r JOIN feature930 f USING(s) WHERE r.available<=? AND r.s>=? AND f.tier=? ORDER BY r.s DESC LIMIT 3500',(s-60*60000,s-7*86400000,a['tier'])):
            x=json.loads(r['x'])
            if len(x)!=len(a['x']):continue
            dist=math.sqrt(avg([(i-j)**2 for i,j in zip(x,a['x'])]))+(.10 if r['regime']!=a['regime'] else 0);pool.append((dist,r['s'],r['y']))
        chosen=[]
        for q in sorted(pool):
            if all(abs(q[1]-z[1])>=90*60000 for z in chosen):chosen.append(q)
            if len(chosen)>=60:break
        n=len(chosen);p=[(1+sum(q[2]==i for q in chosen))/(n+4) for i in range(4)] if n>=MIN930 else None
        self.db.execute('INSERT OR IGNORE INTO route_pred930(s,probs,n,asof) VALUES(?,?,?,?)',(s,json.dumps(p),n,t))
    def label(self,s,h,ref,asof):
        end=s+h*60000
        if end+60000>asof:return None
        rows=self.db.execute('SELECT s,c FROM candles WHERE tf=1 AND s>? AND s<=? ORDER BY s',(s,end)).fetchall()
        if len(rows)!=h or any(r['s']!=s+(i+1)*60000 for i,r in enumerate(rows)):return None
        ret=rows[-1]['c']/ref-1;y=2 if ret>.0005 else 0 if ret<-.0005 else 1
        return y,ret,end+60000
    def settle(self,t,limit=1000):
        # Only exact contiguous future windows; never fill missing outcomes or count incomplete forecasts.
        for h in H930:
            rows=self.db.execute('SELECT f.s,f.ref FROM feature930 f LEFT JOIN label930 l ON l.s=f.s AND l.h=? WHERE l.s IS NULL AND f.s<=? AND f.s>=? ORDER BY f.s DESC LIMIT ?',(h,t-(h+1)*60000,t-7*86400000,limit)).fetchall()
            for r in rows:
                z=self.label(r['s'],h,r['ref'],t)
                if z:self.db.execute('INSERT OR IGNORE INTO label930 VALUES(?,?,?,?,?)',(r['s'],h,*z));self.db.execute('UPDATE forecast930 SET y=?,ret=? WHERE s=? AND h=? AND y IS NULL',(z[0],z[1],r['s'],h))
        self.settle_routes(t,limit)
    def bootstrap(self,t):
        if self.db.execute("SELECT 1 FROM config930 WHERE k='bootstrap'").fetchone():return
        rows=self.e.rows(1,t-16000,3500);window=[]
        for r in rows:
            if window and r['s']!=window[-1]['s']+60000:window=[]
            window=(window+[r])[-60:]
            if len(window)>=30:self.feature(window)
        self.settle(t-16000,3500);self.db.execute("INSERT OR IGNORE INTO config930 VALUES('bootstrap','done')");self.db.commit()
    def predict(self,a,h,t):
        # Exclude overlapping query feature window and future labels. Neighbors separated by whole feature/outcome windows.
        s=a['s'];asof=min(t,s+60000);cut=s-60*60000
        rows=self.db.execute('SELECT f.s,f.x,f.regime,l.y,l.ret FROM label930 l JOIN feature930 f USING(s) WHERE l.h=? AND l.available<=? AND f.tier=? AND f.s>=? ORDER BY f.s DESC LIMIT 3500',(h,cut,a['tier'],s-7*86400000)).fetchall()
        pool=[]
        for r in rows:
            x=json.loads(r['x']);
            if len(x)!=len(a['x']):continue
            dist=math.sqrt(avg([(i-j)**2 for i,j in zip(x,a['x'])]))+(.10 if r['regime']!=a['regime'] else 0)
            pool.append((dist,r['s'],r['y'],r['ret']))
        chosen=[];spacing=(h+60)*60000
        for q in sorted(pool):
            if all(abs(q[1]-z[1])>=spacing for z in chosen):chosen.append(q)
            if len(chosen)>=60:break
        base=[]
        for q in sorted(pool,key=lambda q:-q[1]):
            if not base or base[-1][1]-q[1]>=spacing:base.append(q)
            if len(base)>=60:break
        def probs(q):return [(1+sum(z[2]==i for z in q))/(len(q)+3) for i in range(3)]
        if len(chosen)<MIN930:return dict(n=len(chosen),p=None,baseline=None,mean=None,asof=asof)
        return dict(n=len(chosen),p=probs(chosen),baseline=probs(base),mean=avg([q[3] for q in chosen]),asof=asof)
    def tick(self,t):
        if self.e.execution11.disk_mode!="normal":self.settle(t-16000);self.db.commit();return
        self.bootstrap(t)
        # Use only finalized data; no historical predictions are fabricated during backfill.
        if t-self.last_prune>=60000:
            self.settle(t-16000);self.last_prune=t # V11: preserve existing learned features and labels
        if not(self.e.connected and self.e.ack and 0<=t-self.e.last<30000):self.db.commit();return
        rows=self.e.contiguous(1,t-16000,60)
        if len(rows)<30:self.db.commit();return
        a=market930(rows,1);s=a.get('s');
        if s is None or not s+60000<=t<s+120000:self.db.commit();return
        self.feature(rows)
        for h in H930:
            if self.db.execute('SELECT 1 FROM forecast930 WHERE s=? AND h=?',(s,h)).fetchone():continue
            z=self.predict(a,h,t)
            # Mark insufficient sample attempts; do not backdate a later prediction.
            self.db.execute('INSERT OR IGNORE INTO forecast930(s,h,tier,regime,probs,baseline,n,asof) VALUES(?,?,?,?,?,?,?,?)',(s,h,a['tier'],a['regime'],json.dumps(z['p']),json.dumps(z['baseline']),z['n'],t))
        if a['above'] and a['below'] and not self.db.execute('SELECT 1 FROM route_pred930 WHERE s=?',(s,)).fetchone():self.predict_route(a,t)
        self.db.commit()
    def state(self,t):
        frames={}
        for tf in (1,3,5):
            a=market930(self.e.contiguous(tf,t-16000,100),tf);a.pop('x',None);r=self.db.execute('SELECT s,votes FROM snapshot930 WHERE tf=? ORDER BY s DESC LIMIT 1',(tf,)).fetchone();a['votes']=json.loads(r['votes']) if r and r['s']==a.get('s') else None
            frames[str(tf)]=a
        a=frames['1'];fore=[]
        for h in H930:
            r=self.db.execute('SELECT * FROM forecast930 WHERE h=? ORDER BY s DESC LIMIT 1',(h,)).fetchone();f=dict(r) if r else {};f['p']=json.loads(f.pop('probs','null'));f.pop('baseline',None);f['h']=h;f['stale']=f.get('s')!=a.get('s');
            # Compare only prospective predictions, baseline frozen at issue time, no historical training score.
            samples=self.db.execute('SELECT probs,baseline,y FROM forecast930 WHERE h=? AND y IS NOT NULL AND probs!=\'null\' AND baseline!=\'null\' ORDER BY s DESC LIMIT 300',(h,)).fetchall();scores=[];bases=[];hits=[]
            for q in samples:
                p=json.loads(q['probs']);b=json.loads(q['baseline']);y=q['y'];scores.append(sum((p[i]-(i==y))**2 for i in range(3)));bases.append(sum((b[i]-(i==y))**2 for i in range(3)));hits.append(int(max(range(3),key=lambda i:p[i])==y))
            f.update(evaluated=len(scores),brier=avg(scores),base_brier=avg(bases),accuracy=avg(hits));fore.append(f)
        # Cache ranking presentation; candidate classification always recomputes as-of its own issue time.
        key=(t//15000,tuple((k,v['regime']) for k,v in frames.items()))
        if self.cache.get('key')!=key:
            self.cache={'key':key,'boards':[dict(tf=int(tf),tier=tier,regime=a['regime'],entries=self.rankings(int(tf),tier,a['regime'],t)) for tf,a in frames.items() if a['regime']!='unknown' for tier in ('price','flow')]}
        grades=[dict(r) for r in self.db.execute('SELECT c.grade,count(*) candidates,count(m.net) settled,avg(m.net) net FROM context930 c JOIN multi915 m USING(s,tf,strategy,side) GROUP BY c.grade')]
        rr=self.db.execute('SELECT p.*,r.up,r.down FROM route_pred930 p LEFT JOIN route930 r USING(s) ORDER BY p.s DESC LIMIT 1').fetchone();route=dict(rr) if rr else {};route['p']=json.loads(route.pop('probs','null'));route['stale']=route.get('s')!=frames['1'].get('s');samples=self.db.execute("SELECT probs,y FROM route_pred930 WHERE y IS NOT NULL AND probs!='null' ORDER BY s DESC LIMIT 300").fetchall();route['evaluated']=len(samples);route['brier']=avg([sum((p-(i==q['y']))**2 for i,p in enumerate(json.loads(q['probs']))) for q in samples]);
        return dict(frames=frames,forecasts=fore,route=route,boards=self.cache['boards'],grades=grades,grade=self.grade,error=self.error,feature_n=self.db.execute('SELECT count(*) FROM feature930').fetchone()[0],min_neighbors=MIN930)


# V9.4.0: prospective, paired shadow experiments. Never changes original signals.
LAB940_POLICIES={'reference':'기준 고정 지정가','fast':'다음 봉 시가','atr':'ATR 적응 TP·SL','managed':'학습 기반 방어 관리','adaptive':'성과 기반 선택'}

def lab940_stats(rows):
    vals=[r['net'] for r in rows if r['net'] is not None]; wins=sum(v>0 for v in vals); loss=-sum(min(v,0.) for v in vals); gross=sum(max(v,0.) for v in vals)
    equity=peak=dd=0.;daily=defaultdict(list)
    for r in rows:
        if r['net'] is None:continue
        v=r['net'];equity+=v;peak=max(peak,equity);dd=max(dd,peak-equity);daily[(r['available']+9*3600000)//86400000].append(v)
    days=[avg(v) for v in daily.values()];dm=avg(days);lower=upper=None
    if len(days)>=2:
        band=2*math.sqrt(sum((v-dm)**2 for v in days)/(len(days)-1))/math.sqrt(len(days));lower=dm-band;upper=dm+band
    return dict(upper=upper,n=len(vals),days=len(days),net=avg(vals),win=wins/len(vals) if vals else None,pf=gross/loss if loss else None,dd=dd if vals else None,lower=lower,fill=avg([int(r.get('entry') is not None) for r in rows if r['net'] is not None]))

class Lab940:
    def __init__(self,e):
        self.e=e;self.db=e.db;self.error='';self.last_tick=0;self.cache=None
        self.db.executescript('''CREATE TABLE IF NOT EXISTS lab940_signal(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,tier TEXT,regime TEXT,asof INTEGER,due INTEGER,ref REAL,lim REAL,tp REAL,sl REAL,atr REAL,x TEXT,p REAL,prior_n INTEGER,memory_n INTEGER,memory_loss REAL,choice TEXT,choice_n INTEGER,context TEXT,PRIMARY KEY(s,tf,strategy,side));
CREATE TABLE IF NOT EXISTS lab940_trade(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,policy TEXT,actual TEXT,lim REAL,tp REAL,sl REAL,entry REAL,fill_s INTEGER,last INTEGER,status TEXT,closed INTEGER,exit REAL,net REAL,available INTEGER,mfe REAL DEFAULT 0,mae REAL DEFAULT 0,path_n INTEGER DEFAULT 0,next_exit INTEGER DEFAULT 0,initial_risk REAL,PRIMARY KEY(s,tf,strategy,side,policy));
CREATE INDEX IF NOT EXISTS lab940_active ON lab940_trade(status,tf);
CREATE INDEX IF NOT EXISTS lab940_avail ON lab940_trade(policy,available);
CREATE TABLE IF NOT EXISTS lab940_model(tf INTEGER,tier TEXT,w TEXT,n INTEGER,win INTEGER,PRIMARY KEY(tf,tier));
CREATE TABLE IF NOT EXISTS lab940_memory(tf INTEGER,strategy TEXT,tier TEXT,regime TEXT,n INTEGER,loss INTEGER,PRIMARY KEY(tf,strategy,tier,regime));
CREATE TABLE IF NOT EXISTS lab940_review(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,status TEXT,net REAL,mfe REAL,mae REAL,path_n INTEGER,tag TEXT,PRIMARY KEY(s,tf,strategy,side));''');self.db.commit()
    def model(self,tf,tier):
        r=self.db.execute('SELECT w,n,win FROM lab940_model WHERE tf=? AND tier=?',(tf,tier)).fetchone();return (json.loads(r[0]),r[1],r[2]) if r else ([0.]*12,0,0)
    def paired(self,policy,t,tf=None,tier=None,regime=None,strategy=None):
        q='''SELECT a.net AS net,a.entry,max(a.available,b.available) AS available,a.net-b.net AS delta,b.net AS base FROM lab940_trade a JOIN lab940_trade b USING(s,tf,strategy,side) JOIN lab940_signal c USING(s,tf,strategy,side) WHERE a.policy=? AND b.policy='reference' AND a.net IS NOT NULL AND b.net IS NOT NULL AND a.available<? AND b.available<? AND c.asof>=?'''
        args=[policy,t,t,t-30*86400000]
        for key,value in [('tf',tf),('tier',tier),('regime',regime),('strategy',strategy)]:
            if value is not None:q+=' AND c.'+key+'=?';args.append(value)
        q+=' ORDER BY max(a.available,b.available) DESC,a.s DESC LIMIT 240'
        # Pair by candidate, including zero return for unfilled, not just winning fills.
        return [dict(r) for r in reversed(self.db.execute(q,args).fetchall())]
    def compare(self,policy,t,tf=None,tier=None,regime=None,strategy=None):
        rows=self.paired(policy,t,tf,tier,regime,strategy);a=lab940_stats(rows);d=lab940_stats([dict(r,net=r['delta']) for r in rows]);a.update(policy=policy,delta=d['net'],delta_lower=d['lower'],base=avg([r['base'] for r in rows]),eligible=bool(a['n']>=40 and a['days']>=5 and a['net']>0 and d['lower'] is not None and d['lower']>0));return a
    def choose(self,t,tf,tier,regime,strategy):
        # Strategy + regime specific first, then timeframe/tier fallback; no automatic promotion.
        specific=self.compare('reference',t,tf,tier,regime,strategy)
        if specific['n']>=40 and specific['days']>=5 and specific['upper'] is not None and specific['upper']<0:return 'skip',specific['n']
        for rg,st in ((regime,strategy),(None,None)):
            a=[self.compare(k,t,tf,tier,rg,st) for k in ('fast','atr','managed')];a=[r for r in a if r['eligible']]
            if a:
                b=max(a,key=lambda r:r['delta_lower']);return b['policy'],b['n']
        return 'reference',0
    def register(self,d,t,tf,tier):
        step=tf*60000;s=d['s'];side=d['side'];due=s+2*step
        if not s+step<=t<due:return False
        rows=self.e.contiguous(tf,s+step,100)
        if len(rows)<30:return False
        m=market930(rows,tf);atr=m.get('atr');ref=d['ref'];lim=d['lim'];tp=d['tp'];sl=d['sl'];risk=side*(lim-sl)/lim
        if not atr or not 0<risk<=.012:return False
        # Only completed higher-timeframe prices, using the signal close as a hard cutoff.
        higher={};flow=[]
        for f in (1,3,5,15,60,240):
            if f<=tf:continue
            h=self.e.contiguous(f,s+step,80);z=market930(h,f);higher[str(f)]={'trend':z.get('trend'),'flow':z.get('cvd'),'n':len(h)}
            if z.get('cvd') is not None:flow.append(side*z['cvd'])
        trends=[v['trend']*side for v in higher.values() if v['trend'] is not None];align=avg(trends);fa=avg(flow)
        mem=self.db.execute('SELECT n,loss FROM lab940_memory WHERE tf=? AND strategy=? AND tier=? AND regime=?',(tf,d['strategy'],tier,m['regime'])).fetchone();mn,ml=(mem[0],(mem[1]+1)/(mem[0]+2)) if mem else (0,.5)
        rr=(side*(tp-lim)/lim-COST)/(risk+COST)
        x=[1.,d['score']/100,clip(risk*100),clip(rr/4),clip(atr/ref*100),float(align or 0),float(align is not None),clip((fa or 0)*3),float(fa is not None),clip((m.get('cvd') or 0)*side*3) if tier=='flow' else 0.,float(tier=='flow' and m.get('cvd') is not None),float(d['projected'])]
        w,n,_=self.model(tf,tier);p=sigmoid(sum(a*b for a,b in zip(w,x))) if n else None;choice,cn=self.choose(t,tf,tier,m['regime'],d['strategy'])
        perf=self.compare('reference',t,tf,tier,m['regime'],d['strategy']);weight=1.
        if perf['n']>=40 and perf['days']>=5:weight=max(.5,min(1.5,1+perf['net']*100))
        ctx=json.dumps(dict(strategy_weight=weight,weighted_score=round(d['score']*weight,1),base_probability=(self.model(tf,tier)[2]+1)/(n+2),higher=higher,align=align,flow_align=fa,rr=rr,volatility=atr/ref,score=d['score']),allow_nan=False)
        if not self.db.execute('INSERT OR IGNORE INTO lab940_signal VALUES('+','.join('?' for _ in range(21))+')',(s,tf,d['strategy'],side,tier,m['regime'],t,due,ref,lim,tp,sl,atr,json.dumps(x),p,n,mn,ml,choice,cn,ctx)).rowcount:return False
        for policy in LAB940_POLICIES:
            actual=choice if policy=='adaptive' else policy
            self.db.execute('INSERT INTO lab940_trade(s,tf,strategy,side,policy,actual,lim,tp,sl,status) VALUES(?,?,?,?,?,?,?,?,?,?)',(s,tf,d['strategy'],side,policy,actual,lim,tp,sl,'waiting'))
        return True
    def finish(self,r,status,s,t,px=None):
        net=0. if status in ('unfilled','invalid_entry') else None
        if px is not None:net=r['side']*(px/r['entry']-1)-COST
        self.db.execute('UPDATE lab940_trade SET status=?,last=?,closed=?,exit=?,net=?,available=? WHERE s=? AND tf=? AND strategy=? AND side=? AND policy=?',(status,s,s,px,net,t,r['s'],r['tf'],r['strategy'],r['side'],r['policy']))
        # Only reference fills train the classifier; one observation per candidate.
        if r['policy']=='reference' and px is not None:
            y=int(net>0);w,n,win=self.model(r['tf'],r['tier']);x=json.loads(r['x']);p=sigmoid(sum(a*b for a,b in zip(w,x)));w=[max(-6,min(6,a+.025*((y-p)*b-.002*a))) for a,b in zip(w,x)]
            self.db.execute('INSERT INTO lab940_model VALUES(?,?,?,?,?) ON CONFLICT(tf,tier) DO UPDATE SET w=excluded.w,n=excluded.n,win=excluded.win',(r['tf'],r['tier'],json.dumps(w),n+1,win+y))
            self.db.execute('INSERT INTO lab940_memory VALUES(?,?,?,?,1,?) ON CONFLICT(tf,strategy,tier,regime) DO UPDATE SET n=n+1,loss=loss+excluded.loss',(r['tf'],r['strategy'],r['tier'],r['regime'],1-y))
    def settle(self,t):
        active=self.db.execute('''SELECT a.*,c.due,c.atr,c.ref,c.tier,c.regime,c.x,c.p,c.prior_n,c.memory_n,c.memory_loss FROM lab940_trade a JOIN lab940_signal c USING(s,tf,strategy,side) WHERE a.status IN ('waiting','open') ORDER BY a.s,a.tf,a.strategy,a.side,a.policy''').fetchall()
        for a in active:
            r=dict(a);tf=r['tf'];step=tf*60000;side=r['side'];cut=bucket(t-16000,tf)-step;start=r['due'] if r['last'] is None else r['last']+step
            for s in range(start,cut+1,step):
                b=self.db.execute('SELECT * FROM candles WHERE tf=? AND s=?',(tf,s)).fetchone()
                if not b:
                    if cut-s>=3*step:self.finish(r,'gap',s,t)
                    break
                fresh=False;actual=r['actual']
                if r['status']=='waiting':
                    if actual=='skip':self.finish(r,'unfilled',s,t);break
                    market=actual=='fast';hit=market or (b['l']<r['lim'] if side==1 else b['h']>r['lim'])
                    if hit:
                        entry=b['o'] if market else r['lim'];sl=r['sl'];tp=r['tp']
                        if actual=='atr':
                            distance=max(.00035*entry,min(.012*entry,1.2*r['atr']));sl=entry-side*distance;tp=entry+side*(1.6*(distance+COST*entry)+COST*entry)
                        risk=side*(entry-sl)/entry;reward=side*(tp-entry)/entry
                        if not (.00035<=risk<=.012 and reward>COST and tp>0 and sl>0):self.finish(r,'invalid_entry',s,t);break
                        r.update(entry=entry,tp=tp,sl=sl,status='open',fill_s=s,initial_risk=risk);fresh=True
                        self.db.execute('UPDATE lab940_trade SET entry=?,tp=?,sl=?,status=?,fill_s=?,initial_risk=? WHERE s=? AND tf=? AND strategy=? AND side=? AND policy=?',(entry,tp,sl,'open',s,risk,r['s'],tf,r['strategy'],side,r['policy']))
                    elif s>=r['due']+2*step:self.finish(r,'unfilled',s,t);break
                if r['status']=='open':
                    if r['next_exit'] and not fresh:
                        self.finish(r,'SL' if side*(b['o']-r['sl'])<=0 else 'AI_EXIT',s,t,b['o']);break
                    if (b['l']<=r['sl'] if side==1 else b['h']>=r['sl']):self.finish(r,'SL',s,t,min(b['o'],r['sl']) if side==1 else max(b['o'],r['sl']));break
                    if not fresh and (b['h']>=r['tp'] if side==1 else b['l']<=r['tp']):self.finish(r,'TP',s,t,r['tp']);break
                    if s>=r['due']+max(3,60//tf)*step:self.finish(r,'timeout',s,t,b['c']);break
                    # Fully held, non-exit bars only: avoid entry/exit sequence look-ahead.
                    if not fresh:
                        e=r['entry'];r['mfe']=max(r['mfe'],side*((b['h'] if side==1 else b['l'])/e-1));r['mae']=max(r['mae'],-side*((b['l'] if side==1 else b['h'])/e-1));r['path_n']+=1
                        if actual=='managed':
                            hist=self.e.contiguous(tf,s+step,80);op=structure(hist) or {};adverse=side*(b['c']/e-1)
                            learned=r['prior_n']>=40 and r['p'] is not None and r['p']<.4
                            repeated=r['memory_n']>=20 and r['memory_loss']>=.7
                            if (learned or repeated) and op.get('break_side')==-side and adverse<0:r['next_exit']=1
                            # Stop changes only for subsequent bars; do not widen risk.
                            if r['mfe']>=r['initial_risk'] and side*(b['c']-e)>COST*e:
                                candidate=e+side*COST*e
                                if side*(candidate-r['sl'])>0 and side*(r['tp']-candidate)>0:r['sl']=candidate
                self.db.execute('UPDATE lab940_trade SET last=?,sl=?,mfe=?,mae=?,path_n=?,next_exit=? WHERE s=? AND tf=? AND strategy=? AND side=? AND policy=?',(s,r['sl'],r['mfe'],r['mae'],r['path_n'],r['next_exit'],r['s'],tf,r['strategy'],side,r['policy']));r['last']=s
    def review(self):
        # Existing completed trades are diagnostic-only; no retrospective training or promotion.
        q='''SELECT m.* FROM multi915 m LEFT JOIN lab940_review r USING(s,tf,strategy,side) WHERE m.closed IS NOT NULL AND r.s IS NULL ORDER BY m.closed LIMIT 100'''
        for a in self.db.execute(q).fetchall():
            r=dict(a);side=r['side'];e=r['entry'];step=r['tf']*60000;path=[];tag='평가 제외';mfe=mae=None
            if r['status']=='unfilled':tag='지정가 미체결'
            elif e is not None and r['net'] is not None:
                bars=self.db.execute('SELECT * FROM candles WHERE tf=? AND s>=? AND s<=? ORDER BY s',(r['tf'],r['due'],r['closed'])).fetchall();fill=next((b['s'] for b in bars if (b['l']<r['lim'] if side==1 else b['h']>r['lim'])),None)
                complete=bool(bars and bars[0]['s']==r['due'] and bars[-1]['s']==r['closed'] and all(b['s']==a['s']+step for a,b in zip(bars,bars[1:])))
                if complete and fill is not None:
                    path=[b for b in bars if fill<b['s']<r['closed']]
                    if path:
                        mfe=max(0.,max(side*((b['h'] if side==1 else b['l'])/e-1) for b in path));mae=max(0.,max(-side*((b['l'] if side==1 else b['h'])/e-1) for b in path))
                    if r['net']>0:tag='순수익 양수'
                    elif r['closed']==fill:tag='체결봉 즉시 손실'
                    elif r['status']=='SL' and mfe is not None and mfe>=abs(e-r['sl'])/e:tag='유리한 움직임 후 손절'
                    elif r['status']=='SL' and mfe is not None and mfe<COST:tag='유리한 움직임 부족 후 손절'
                    elif r['status']=='SL':tag='손절 · 경로 일부 관측'
                    else:tag='시간/AI 종료 손실'
                else:tag='가격 경로 부족'
            self.db.execute('INSERT OR IGNORE INTO lab940_review VALUES(?,?,?,?,?,?,?,?,?,?)',(r['s'],r['tf'],r['strategy'],side,r['status'],r['net'],mfe,mae,len(path),tag))
    def tick(self,t):
        self.settle(t)
        if self.e.execution11.disk_mode!="normal":self.db.commit();self.cache=None;return
        # Registration is prospective only; do not backdate a decision after its entry window begins.
        for tf in (1,3,5):
            step=tf*60000;cut=bucket(t-16000,tf)-step
            if t>=cut+2*step:continue
            for a in self.db.execute('SELECT m.* FROM multi915 m LEFT JOIN lab940_signal c USING(s,tf,strategy,side) WHERE m.tf=? AND m.s=? AND m.status=\'waiting\' AND c.s IS NULL',(tf,cut)).fetchall():self.register(dict(a),t,tf,a['tier'])
        if t-self.last_tick>=60000:self.review();self.last_tick=t
        self.db.commit();self.cache=None
    def state(self,t):
        if self.cache and t-self.cache[0]<10000:return self.cache[1]
        board=[self.compare(k,t) for k in LAB940_POLICIES];rows=[dict(r) for r in self.db.execute('SELECT policy,status,count(*) n,avg(CASE WHEN path_n>0 THEN mfe END) mfe,avg(CASE WHEN path_n>0 THEN mae END) mae FROM lab940_trade GROUP BY policy,status')]
        reviews=[dict(r) for r in self.db.execute('SELECT tag,count(*) n,avg(net) net,avg(mfe) mfe,avg(mae) mae FROM lab940_review GROUP BY tag ORDER BY n DESC')]
        models=[dict(r) for r in self.db.execute('SELECT tf,tier,n,win FROM lab940_model ORDER BY tf,tier')]
        memory=[dict(r) for r in self.db.execute('SELECT *,1.0*(loss+1)/(n+2) rate FROM lab940_memory ORDER BY n DESC LIMIT 12')]
        predictions=[dict(r) for r in self.db.execute('''SELECT c.tf,c.tier,count(*) n,avg((c.p-(a.net>0))*(c.p-(a.net>0))) brier,avg((json_extract(c.context,'$.base_probability')-(a.net>0))*(json_extract(c.context,'$.base_probability')-(a.net>0))) baseline FROM lab940_signal c JOIN lab940_trade a USING(s,tf,strategy,side) WHERE a.policy='reference' AND a.entry IS NOT NULL AND a.net IS NOT NULL AND c.p IS NOT NULL GROUP BY c.tf,c.tier''')]
        active=[dict(r) for r in self.db.execute('''SELECT a.tf,a.strategy,a.side,a.policy,a.actual,a.status,a.entry,a.lim,a.tp,a.sl,CASE WHEN a.path_n>0 THEN a.mfe END AS mfe,CASE WHEN a.path_n>0 THEN a.mae END AS mae,a.next_exit,c.p,c.prior_n,c.memory_n,c.memory_loss,c.choice_n,c.context,c.regime FROM lab940_trade a JOIN lab940_signal c USING(s,tf,strategy,side) WHERE a.status IN ('waiting','open') AND a.policy='adaptive' ORDER BY a.s DESC LIMIT 12''')]
        out=dict(board=board,counts=rows,reviews=reviews,models=models,memory=memory,predictions=predictions,active=active,signals=self.db.execute('SELECT count(*) FROM lab940_signal').fetchone()[0],error=self.error,policies=LAB940_POLICIES)
        self.cache=(t,out);return out

class Multi915:
    def __init__(self,e):
        self.e=e;self.db=e.db;self.mode=os.getenv('SMC915_MODE','active');self.mode=self.mode if self.mode in MODES915 else 'active';self.last_error='';self.detail={}
        self.db.executescript('''CREATE TABLE IF NOT EXISTS multi915(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,tier TEXT,score INTEGER,p REAL,x TEXT,ref REAL,lim REAL,tp REAL,sl REAL,projected INTEGER,due INTEGER,entry REAL,last INTEGER,status TEXT,closed INTEGER,exit REAL,net REAL,y INTEGER,early INTEGER DEFAULT 0,context TEXT,PRIMARY KEY(s,tf,strategy,side));
CREATE INDEX IF NOT EXISTS multi915_active ON multi915(tf,status);
CREATE TABLE IF NOT EXISTS model915(tf INTEGER,strategy TEXT,tier TEXT,w TEXT,n INTEGER,win INTEGER,PRIMARY KEY(tf,strategy,tier));
CREATE TABLE IF NOT EXISTS scan915(tf INTEGER PRIMARY KEY,s INTEGER);
CREATE TABLE IF NOT EXISTS config915(k TEXT PRIMARY KEY,v TEXT);''')
        q=self.db.execute("SELECT v FROM config915 WHERE k='mode'").fetchone()
        if q and q[0] in MODES915:self.mode=q[0]
        self.competition=Competition920(self);self.market930=Market930(e)
        self.db.commit()
    def model(self,tf,k,tier):
        q=self.db.execute('SELECT w,n,win FROM model915 WHERE tf=? AND strategy=? AND tier=?',(tf,k,tier)).fetchone();return (json.loads(q[0]),q[1],q[2]) if q else ([0.]*12,0,0)
    def threshold(self,tf,k,tier):
        base=MODES915[self.mode] if tier=='flow' else {'safe':55,'normal':45,'active':35,'scalp':25}[self.mode]
        # Adaptive only after 40 settled prospective samples; never lower threshold to force a quota.
        q=self.db.execute('SELECT count(net),avg(net) FROM (SELECT net FROM multi915 WHERE tf=? AND strategy=? AND tier=? AND net IS NOT NULL ORDER BY closed DESC LIMIT 60)',(tf,k,tier)).fetchone()
        return min(100,base+(10 if q[0]>=40 and q[1]<0 else 0))
    def finish(self,r,status,s,px=None,alerts=None):
        net=y=None
        if px is not None:
            net=r['side']*(px/r['entry']-1)-COST;y=int(status=='TP');w,n,win=self.model(r['tf'],r['strategy'],r['tier']);x=json.loads(r['x']);p=sigmoid(sum(a*b for a,b in zip(w,x)));w=[max(-8,min(8,a+.035*(y-p)*b)) for a,b in zip(w,x)]
            self.db.execute('INSERT INTO model915 VALUES(?,?,?,?,?,?) ON CONFLICT(tf,strategy,tier) DO UPDATE SET w=excluded.w,n=excluded.n,win=excluded.win',(r['tf'],r['strategy'],r['tier'],json.dumps(w),n+1,win+y))
        self.db.execute('UPDATE multi915 SET status=?,last=?,closed=?,exit=?,net=?,y=? WHERE s=? AND tf=? AND strategy=? AND side=?',(status,s,s,px,net,y,r['s'],r['tf'],r['strategy'],r['side']))
        self.competition.invalidate()
        if os.getenv('TELEGRAM_SMC915','1')=='1' and not self.e.live1212.tracked(r):
            event=dict(r,status=status,event_s=s,exit=px,net=net)
            if alerts is not None:alerts.append(event)
            else:
                for msg in multi_alerts([event]):self.e.queue(msg)
    def settle(self,tf,cut):
        step=tf*60000;alerts=[]
        for rr in self.db.execute("SELECT * FROM multi915 WHERE tf=? AND status IN ('waiting','open') AND due<=?",(tf,cut)).fetchall():
            r=dict(rr);side=r['side'];start=r['due'] if r['last'] is None else r['last']+step
            for s in range(start,cut+1,step):
                b=self.db.execute('SELECT * FROM candles WHERE tf=? AND s=?',(tf,s)).fetchone()
                if not b:
                    if cut-s>=3*step:self.finish(r,'gap',s,alerts=alerts)
                    break
                fresh=False
                if r['status']=='waiting':
                    # Require price to cross limit (touch alone does not establish a fill).
                    if (b['l']<r['lim'] if side==1 else b['h']>r['lim']):
                        r.update(entry=r['lim'],status='open');fresh=True;self.db.execute('UPDATE multi915 SET entry=?,status=\'open\' WHERE s=? AND tf=? AND strategy=? AND side=?',(r['entry'],r['s'],tf,r['strategy'],side))
                        if os.getenv('TELEGRAM_SMC915','1')=='1' and not self.e.live1212.tracked(r):alerts.append(dict(r,status='open',event_s=s,exit=None,net=None))
                    elif s>=r['due']+2*step:self.finish(r,'unfilled',s,alerts=alerts);break
                if r['status']=='open':
                    if r['early'] and not fresh:
                        self.finish(r,'SL' if side*(b['o']-r['sl'])<=0 else 'AI_EXIT',s,b['o'],alerts=alerts);break
                    if (b['l']<=r['sl'] if side==1 else b['h']>=r['sl']):self.finish(r,'SL',s,min(b['o'],r['sl']) if side==1 else max(b['o'],r['sl']),alerts=alerts);break
                    if not fresh and (b['h']>=r['tp'] if side==1 else b['l']<=r['tp']):self.finish(r,'TP',s,r['tp'],alerts=alerts);break
                    if s>=r['due']+max(3,60//tf)*step:self.finish(r,'timeout',s,b['c'],alerts=alerts);break
                    # Causal early exit flag: only learned model with enough results, and opposite structure.
                    if not fresh:
                        w,n,_=self.model(tf,r['strategy'],r['tier']);hist=self.e.contiguous(tf,s+step,80);op=structure(hist) or {}
                        if n>=40 and op.get('break_side')==-side and sigmoid(sum(a*b for a,b in zip(w,json.loads(r['x']))))<.4:r['early']=1
                self.db.execute('UPDATE multi915 SET last=?,early=? WHERE s=? AND tf=? AND strategy=? AND side=?',(s,r['early'],r['s'],tf,r['strategy'],side));r['last']=s
        # If catch-up resolves a just-filled trade, report the final result only.
        closed={(v['s'],v['strategy'],v['side']) for v in alerts if v['status']!='open'}
        visible=[]
        for v in alerts:
            if v['status']=='open' and (v['s'],v['strategy'],v['side']) in closed:continue
            grade=self.db.execute('SELECT grade,regime FROM context930 WHERE s=? AND tf=? AND strategy=? AND side=?',(v['s'],tf,v['strategy'],v['side'])).fetchone()
            if grade:
                v.update(grade=grade[0],regime=grade[1])
                if not self.market930.allow(grade[0]):continue
            visible.append(v)
        for msg in multi_alerts(visible):self.e.queue(msg)
    def tick(self,t):
        for tf in (1,3,5):
            step=tf*60000;cut=bucket(t-16000,tf)-step;self.settle(tf,cut)
            if self.e.execution11.disk_mode!="normal":self.detail[str(tf)]='저장 공간 보호 · 신규 연구 대기';continue
            if not(self.e.connected and self.e.ack and 0<=t-self.e.last<30000):continue
            rows=self.e.contiguous(tf,cut+step,100)
            if len(rows)<30:self.detail[str(tf)]='연속 확정봉 '+str(len(rows))+'/30';continue
            s=rows[-1]['s'];q=self.db.execute('SELECT s FROM scan915 WHERE tf=?',(tf,)).fetchone()
            if q and q[0]>=s:continue
            if not s+step<=t<s+2*step:continue
            self.db.execute('INSERT INTO scan915 VALUES(?,?) ON CONFLICT(tf) DO UPDATE SET s=excluded.s',(tf,s))
            # 1/5m have no verified flow unless independently recorded: price-only cohort.
            candidates=[]
            for side in (1,-1):
                for d in setups915(rows,tf,side):
                    a,x=candidate931(self,tf,d)
                    if a['tier']=='price' and d['strategy'] in ('cvd','absorb','range'):continue
                    if a['score']<a['threshold']:continue
                    candidates.append((a['score'],dict(d,x=x),a['tier'],a['model_p'],a['threshold']))
            self.detail[str(tf)]=f'조건 충족 {len(candidates)}개 · {self.mode}'
            board=self.competition.board(t) if candidates else None
            try: market_info=self.market930.scan(rows,tf,candidates,t)
            except Exception as ex:self.market930.error=type(ex).__name__+': '+str(ex)[:100];market_info=None
            priority=lambda a: (self.competition.pick(board,tf,a[1]['strategy'],a[2])['tag']!='leader',-a[0])
            for side in (1,-1):
                messages=[]
                for score,d,tier,p,th in sorted((a for a in candidates if a[1]['side']==side),key=priority):
                    k=d['strategy']
                    # Independent strategies, at most one active candidate per strategy/direction/timeframe.
                    if self.db.execute("SELECT 1 FROM multi915 WHERE tf=? AND strategy=? AND side=? AND status IN ('waiting','open')",(tf,k,side)).fetchone():continue
                    prior=self.db.execute('SELECT status,closed FROM multi915 WHERE tf=? AND strategy=? AND side=? ORDER BY s DESC LIMIT 1',(tf,k,side)).fetchone()
                    if prior and prior[1] is not None and s<=prior[1]+step:continue
                    context='손절 후 신규 구조 재진입' if prior and prior[0]=='SL' else '추세 지속 신규 후보' if prior and prior[0]=='TP' and k in ('bos','liquidity','range','trend_follow') else '신규 후보'
                    if self.db.execute('INSERT OR IGNORE INTO multi915(s,tf,strategy,side,tier,score,p,x,ref,lim,tp,sl,projected,due,status,context) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(s,tf,k,side,tier,score,p,json.dumps(d['x']),d['ref'],d['limit'],d['tp'],d['sl'],int(d['projected']),s+2*step,'waiting',context)).rowcount:
                        pick=self.competition.pick(board,tf,k,tier);self.competition.record(s,tf,k,side,tier,pick)
                        grade=None;regime=None
                        if market_info:
                            try:
                                ma,mv,mb=market_info;cls=self.market930.classify(ma,mv,mb,tf,d,tier,t);self.market930.record(s,tf,d,tier,ma,cls,t);grade=cls[0];regime=ma['regime']
                            except Exception as ex:self.market930.error=type(ex).__name__+': '+str(ex)[:100]
                        allowed=grade is None or self.market930.allow(grade)
                        live=self.e.live1212.register(s,tf,k,side,tier,d['limit'],d['tp'],d['sl'],p,allowed and os.getenv('TELEGRAM_SMC915','1')=='1',now())
                        if not allowed:continue
                        messages.append(dict(p=p,model_n=self.model(tf,k,tier)[1],live1212=live is not None,live_p=live['p'] if live else None,live_n=live['n'] if live else 0,grade=grade,regime=regime,status='candidate' ,tf=tf,side=side,event_s=s,s=s,strategy=k,tier=tier,entry=d['limit'],tp=d['tp'],sl=d['sl'],projected=bool(d['projected']),score=score,threshold=th,tag=pick['tag'],context=context))
                if messages and os.getenv('TELEGRAM_SMC915','1')=='1':
                    for msg in multi_alerts(messages):self.e.queue(msg)
        self.db.commit()
    def state(self):
        t=now();stats=[dict(r) for r in self.db.execute('SELECT tf,strategy,tier,count(*) candidates,count(net) settled,avg(net) net,avg(y) tp_rate,avg(CASE WHEN net IS NOT NULL THEN net>0 END) win,count(CASE WHEN y IS NOT NULL AND p IS NOT NULL THEN 1 END) evaluated,avg((p-y)*(p-y)) brier FROM multi915 GROUP BY tf,strategy,tier')];recent=[dict(r) for r in self.db.execute('SELECT m.s,m.tf,m.strategy,m.side,m.tier,m.score,m.p,m.lim,m.entry,m.tp,m.sl,m.status,m.net,m.closed,m.exit,m.projected,m.context,c.tag AS competition_tag,k.grade,k.regime FROM multi915 m LEFT JOIN comp920_pick c USING(s,tf,strategy,side) LEFT JOIN context930 k USING(s,tf,strategy,side) ORDER BY m.s DESC LIMIT 30')]
        return dict(mode=self.mode,threshold=MODES915[self.mode],price_threshold={'safe':55,'normal':45,'active':35,'scalp':25}[self.mode],detail=self.detail,error=self.last_error,active=[dict(r) for r in self.db.execute("SELECT s,tf,strategy,side,lim,entry,tp,sl,status FROM multi915 WHERE status IN ('waiting','open') ORDER BY s DESC")],day=self.db.execute('SELECT count(*) FROM multi915 WHERE s>=?',(t-86400000,)).fetchone()[0],stats=stats,recent=recent,strategies=STRATEGIES915)
    def chart(self,first,tf):
        return [dict(r) for r in self.db.execute('SELECT s,tf,side,due,entry,closed,exit,status,strategy FROM multi915 WHERE tf=? AND (s>=? OR closed>=?) ORDER BY s',(tf,first-tf*60000,first))]


async def smc_learning_loop(e):
    research = e.smc_ml
    # Fixed legacy active-mode rules are the comparison group for every model run.
    baseline = {False:35, True:MODES915['active']}
    next_fit = 0
    fitting = None
    try:
        while True:
            t = now()
            if fitting and fitting.done():
                try:
                    research.models, research.reports = fitting.result()
                    research.at, research.error = fitted_at, ''
                except Exception as exc:
                    research.models = {}
                    research.error = type(exc).__name__ + ' · SMC 학습 재시도 대기'
                    next_fit = t + 5*60000
                fitting = None
            if fitting is None and t >= next_fit:
                fitted_at = t
                fitting = asyncio.create_task(asyncio.to_thread(research.fit,t,baseline))
                next_fit = t + smc_learning.RETRAIN
            if e.execution11.disk_mode == 'normal':
                try:
                    with e.db:
                        research.settle(t)
                        if e.connected and e.ack and 0 <= t-e.last < 30000:
                            for tf in smc_learning.FRAMES:
                                step = tf*60000
                                # Allow the minute tape to be reconciled before taking the live feature snapshot.
                                close = bucket(t-40000,tf)
                                if t >= close+60000:
                                    continue
                                record = e.db.execute('SELECT s FROM smcresearch.smc_ml_scan WHERE tf=?',(tf,)).fetchone()
                                if record and record[0] >= close-step:
                                    continue
                                rows = e.contiguous(tf,close,smc_learning.CANDIDATE_WINDOW)
                                if len(rows) < 30:
                                    continue
                                verified = {r['s']:r for r in e.db.execute('''SELECT s,buy,sell,lb,ls,imb FROM flow1200
                                    WHERE tf=? AND s>=? AND s<? AND status IN ('ok','anchored_open')''',
                                    (tf,rows[-8]['s'],close))}
                                for row in rows[-8:]:
                                    flow = verified.get(row['s'])
                                    row.update(flow_ok=int(flow is not None),imb=None)
                                    if flow is not None:
                                        row.update(dict(flow))
                                plans = smc_learning_plans(rows,tf)
                                signal = research.capture(rows,tf,t,plans,baseline)
                                if signal:
                                    p = signal
                                    side = 'LONG' if p['side']==1 else 'SHORT'
                                    e.queue_research('multi', f'{alert_side_head(p["side"],e.symbol,tf)}\n{STRATEGIES915[p["strategy"]]}'
                                        f'\n{alert_time(p["s"],tf)} · 확정봉\nTP 선도달 보정치 {p["p"]:.1%} ({p["calibration_n"]}건)'
                                        f'\n\n📍 지정가 {p["lim"]:,.2f}\n🎯 목표가 {p["tp"]:,.2f}\n🛑 손절가 {p["sl"]:,.2f}\n모의 연구')
                except (sqlite3.Error, ValueError, ArithmeticError) as exc:
                    research.error = type(exc).__name__ + ' · SMC 연구 저장 재시도 대기'
            await asyncio.sleep(3)
    finally:
        if fitting:
            fitting.cancel()
            await asyncio.gather(fitting, return_exceptions=True)


async def multi_loop915(e):
    while True:
        if not e.execution11.writable(now()):await asyncio.sleep(10);continue
        started=time.monotonic()
        try:e.fast_repair922(now());e.flow12.tick(now());e.flow12.error=''
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.flow12.error=type(ex).__name__+' · 수급 집계 오류'
        try:e.fast_repair922(now());e.multi915.tick(now());e.multi915.last_error=''
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.multi915.last_error=type(ex).__name__+': '+str(ex)[:150]
        try:e.multi915.market930.tick(now())
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.multi915.market930.error=type(ex).__name__+': '+str(ex)[:150]
        try:e.lab940.tick(now());e.lab940.error=''
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.lab940.error=type(ex).__name__+': '+str(ex)[:150];e.lab940.cache=None
        try:e.research10.tick(now())
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.research10.error=type(ex).__name__+' · 실시간 검증 오류'
        try:e.execution11.tick(now());e.execution11.error=''
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.execution11.error=type(ex).__name__+' · V11 연구 오류'
        try:e.live1212.verify(now());e.live1212.error=''
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.live1212.error=type(ex).__name__+' · 실시간 검증 오류'
        try:e.flow12.tick(now(),post=True)
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.flow12.error=type(ex).__name__+' · 비교 검증 오류'
        try:e.fusion13.tick(now())
        except asyncio.CancelledError:raise
        except Exception as ex:e.db.rollback();e.fusion13.error=type(ex).__name__+': '+str(ex)[:150]
        e.stability111.scan_ms=round((time.monotonic()-started)*1000,1)
        await asyncio.sleep(3)

# V10: isolated historical research and prospective validation. No trading API.
DAY10=86400000
MIN10=60000
HIST10_POLICIES=('reference','fast','atr','managed')
EXPERT10={'trend':(0,1,2,3,4,5,8,9,14,15),'reversal':(0,1,2,3,4,8,9,15,16,17),'liquidity':(0,6,7,10,11,12,13,14,15,16,17),'scalp':(0,1,2,5,6,7,14,15,16,17),'flow':(0,1,4,18,19,20,21,22,23,24),'risk':(0,4,5,6,7,14,15,16,17,23,24)}

def hist10_connect(path):
    db=sqlite3.connect(path,timeout=5);db.row_factory=sqlite3.Row
    db.execute('PRAGMA journal_mode=WAL');db.execute('PRAGMA synchronous=NORMAL');db.execute('PRAGMA wal_autocheckpoint=256')
    db.executescript('''CREATE TABLE IF NOT EXISTS h(s INTEGER PRIMARY KEY,o REAL,h REAL,l REAL,c REAL,v REAL,buy REAL,sell REAL,lb REAL,ls REAL,imb REAL,source TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT);''');return db

def meta10(db,k,default=None):
    r=db.execute('SELECT v FROM meta WHERE k=?',(k,)).fetchone();return json.loads(r[0]) if r else default

def set10(db,k,v):db.execute('INSERT OR REPLACE INTO meta VALUES(?,?)',(k,json.dumps(v,allow_nan=False)))

def space10(path):
    import shutil
    # Bound the new database, leave headroom for the existing live DB and its WAL.
    total=sum(p.stat().st_size for p in Path(path).parent.glob(Path(path).name+'*') if p.is_file())
    return total<100*1024**2 and shutil.disk_usage(Path(path).parent).free>64*1024**2

def parse_rest_candles(payload, step, start, end, *, symbol=SYMBOL):
    if not isinstance(payload, dict) or payload.get('retCode') != 0:
        raise ValueError('Bybit REST 응답 실패')
    result = payload.get('result')
    if (not isinstance(result, dict) or result.get('category') != 'linear'
            or result.get('symbol') != symbol or not isinstance(result.get('list'), list)):
        raise ValueError('Bybit REST 응답 형식 불일치')
    candles = {}
    for row in result['list']:
        if not isinstance(row, list) or len(row) < 6:
            raise ValueError('Bybit REST 봉 형식 불일치')
        try:
            stamp = int(str(row[0]))
            values = tuple(map(float, row[1:6]))
        except (TypeError, ValueError, OverflowError) as ex:
            raise ValueError('Bybit REST 봉 값 오류') from ex
        if stamp % step or not start <= stamp < end or stamp in candles or not valid(*values):
            raise ValueError('Bybit REST 봉 범위 또는 값 오류')
        candles[stamp] = values
    return candles


def restrows10(payload,start,end):
    return [(stamp,*values,None,None,None,None,None,'rest10')
            for stamp,values in parse_rest_candles(payload,MIN10,start,end).items()]


def restore_eth_price_seed(e, path, t):
    """Restore captured official ETH candles without replacing stored observations."""
    if e.symbol != ETH_SYMBOL:
        raise ValueError('ETH 확정봉 복구 종목 불일치')
    with gzip.open(path,'rt',encoding='utf-8') as source:
        capture=json.load(source)
    if capture['symbol'] != e.symbol or capture['source'] != REST:
        raise ValueError('ETH 확정봉 복구 출처 불일치')
    batches=capture['batches']
    if not 1<=len(batches)<=24:
        raise ValueError('ETH 확정봉 복구 묶음 오류')
    latest=max(batch['response']['time'] for batch in batches)
    previous=e.db.execute("SELECT v FROM meta922 WHERE k='eth_price_seed'").fetchone()
    if previous and int(previous[0])>=latest:
        return 0
    candles={}
    for batch in batches:
        tf,start,end,response=(batch[key] for key in ('tf','start','end','response'))
        step=tf*60000
        if (tf not in TFS or start%step or end%step or not 0<end-start<=1000*step
                or not end<=response['time']<=t+5000):
            raise ValueError('ETH 확정봉 복구 범위 오류')
        received=parse_rest_candles(response,step,start,end,symbol=e.symbol)
        if len(received)!=(end-start)//step or any((tf,s) in candles for s in received):
            raise ValueError('ETH 확정봉 누락 또는 중복')
        candles.update({(tf,s):values for s,values in received.items()})
    with e.db:
        count=sum(e.insert(tf,s,values) for (tf,s),values in candles.items())
        e.db.execute("INSERT OR REPLACE INTO meta922 VALUES('eth_price_seed',?)",(str(latest),))
    return count


def restore_captured_bybit(e,path,t):
    """Restore exact gaps from a reviewed capture of both official API responses."""
    if not path.is_file():
        return 0
    entries = json.loads(path.read_text(encoding='utf-8'))
    verified = []
    for entry in entries:
        symbol = entry.get('symbol', SYMBOL)
        if symbol not in (SYMBOL, ETH_SYMBOL):
            raise ValueError('Bybit 복구 원본 종목 오류')
        if symbol != e.symbol:
            continue
        tf, stamp, responses = entry['interval'], entry['start'], entry['responses']
        if tf not in (1,3,5) or set(responses) != {'api.bybit.com','api.bytick.com'}:
            raise ValueError('Bybit 복구 원본 범위 오류')
        end = stamp + tf*60000
        copies = []
        for response in responses.values():
            if not end <= response['time'] <= t:
                raise ValueError('Bybit 복구 원본 조회 시점 오류')
            copies.append(parse_rest_candles(response,tf*60000,stamp,end,symbol=symbol))
        if copies[0].keys() != {stamp} or copies[0] != copies[1]:
            raise ValueError('Bybit 복구 원본 불일치')
        verified.append((tf,stamp,copies[0][stamp]))
    with e.db:
        restored = 0
        for tf,stamp,values in verified:
            step = tf*60000
            neighbors = e.db.execute('SELECT count(*) FROM candles WHERE tf=? AND s IN (?,?)',
                                     (tf,stamp-step,stamp+step)).fetchone()[0]
            if neighbors == 2:
                restored += int(e.insert(tf,stamp,values,'rest'))
        return restored

def backup_price_store922(path):
    """Preserve the existing market DB before enabling the reviewed startup repair."""
    import shutil
    if not path.is_file():
        return True
    snapshot=path.with_name('smc900.before-v50.1.33.sqlite3')
    if snapshot.is_file():
        return True
    wal=path.with_name(path.name+'-wal')
    try:
        needed=path.stat().st_size+(wal.stat().st_size if wal.is_file() else 0)
        if shutil.disk_usage(path.parent).free<needed+48*1024**2:
            return False
        recovery_audit.backup(path,snapshot)
    except (OSError,sqlite3.Error):
        return False
    return True


def archive_day10(day,opener=urllib.request.urlopen):
    # Official public trade archive only; do not invent empty bars or infer book snapshots.
    start=int(datetime.datetime.fromisoformat(day).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)
    url=f'https://public.bybit.com/trading/{SYMBOL}/{SYMBOL}{day}.csv.gz';deadline=time.monotonic()+240
    out={};last=-1.;seen=set();minute=None
    with opener(url,timeout=15) as raw:
        # Stream decompression: no multi-GB file or unbounded trade-id set on disk.
        with gzip.open(raw,'rt',encoding='utf-8-sig',newline='') as stream:
            reader=csv.DictReader(stream)
            if not {'timestamp','symbol','side','size','price','trdMatchID'}<=set(reader.fieldnames or []):raise ValueError('archive schema')
            for i,r in enumerate(reader):
                if i%4096==0 and (i>=12000000 or time.monotonic()>deadline):raise ValueError('archive row/time limit at '+str(i))
                ts=float(r['timestamp']);px=float(r['price']);q=float(r['size']);side=r['side'];ident=r['trdMatchID']
                if not all(math.isfinite(z) for z in (ts,px,q)) or not start<=ts*1000<start+DAY10 or px<=0 or q<=0 or r['symbol']!=SYMBOL or side not in ('Buy','Sell') or not ident or len(ident)>128:raise ValueError('archive invalid trade at row '+str(i))
                s=bucket(int(ts*1000),1)
                if minute is not None and s<minute:raise ValueError('archive minute order at row '+str(i))
                if s!=minute:seen=set();minute=s
                if ident in seen:raise ValueError('archive duplicate trade at row '+str(i))
                if len(seen)>=100000:raise ValueError('archive minute trade limit at row '+str(i))
                seen.add(ident);last=ts
                if s not in out:out[s]=[px,px,px,px,0.,0.,0.,0.,0.,ts,ts,False,False]
                b=out[s];b[1]=max(b[1],px);b[2]=min(b[2],px);b[4]+=q;j=5 if side=='Buy' else 6;b[j]+=q
                if px*q>=100000:b[j+2]+=q
                if ts<b[9]:b[0]=px;b[9]=ts;b[11]=False
                elif ts==b[9] and px!=b[0]:b[11]=True
                if ts>b[10]:b[3]=px;b[10]=ts;b[12]=False
                elif ts==b[10] and px!=b[3]:b[12]=True
    # Refuse visibly incomplete files. Ambiguous tied prices are excluded individually.
    if len(out)!=1440:raise ValueError('archive incomplete UTC day: '+str(len(out))+'/1440')
    return [(s,*b[:9],None,'archive10') for s,b in sorted(out.items()) if not b[11] and not b[12] and valid(*b[:5])]

def merge10(db,rows):
    n=0;conflicts=0
    for r in rows:
        s,*z=r;old=db.execute('SELECT * FROM h WHERE s=?',(s,)).fetchone()
        if old:
            if any(abs(old[k]-v)>1e-6 for k,v in zip(('o','h','l','c'),z[:4])) or abs(old['v']-z[4])>max(1e-5,z[4]*.00001):
                conflicts+=1
                if old['source'] in ('archive10','verified10') and r[-1]!='archive10':db.execute('DELETE FROM h WHERE s=?',(s,));db.execute('INSERT INTO h VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',r)
                continue
            # Archive flow requires independent matching OHLCV, otherwise remains unverified.
            if old['source']=='archive10' and r[-1]!='archive10':
                db.execute('UPDATE h SET source=?,buy=COALESCE(?,buy),sell=COALESCE(?,sell),lb=COALESCE(?,lb),ls=COALESCE(?,ls),imb=COALESCE(?,imb) WHERE s=?',('verified10',*r[6:11],s))
            elif r[-1]=='archive10' and old['source']!='archive10' and old['buy'] is None:
                db.execute('UPDATE h SET buy=?,sell=?,lb=?,ls=?,source=? WHERE s=?',(*r[6:10],'verified10',s))
            elif r[-1]=='live10' and r[6] is not None:
                db.execute('UPDATE h SET buy=?,sell=?,lb=?,ls=?,imb=?,source=? WHERE s=?',(*r[6:11],'live10',s))
            continue
        db.execute('INSERT INTO h VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',r);n+=1
    return n,conflicts

def frames10(rows,tf):
    # Only complete groups of exactly consecutive minute bars. No partial group fill.
    groups=defaultdict(list)
    for r in rows:groups[bucket(r['s'],tf)].append(r)
    for s,g in groups.items():
        if len(g)!=tf or any(x['s']!=s+i*MIN10 for i,x in enumerate(g)):continue
        flow=all(x['source']!='archive10' and x['buy'] is not None and x['sell'] is not None and x['lb'] is not None and x['ls'] is not None and abs(x['buy']+x['sell']-x['v'])<=max(1e-5,x['v']*.001) for x in g)
        yield dict(tf=tf,s=s,o=g[0]['o'],h=max(x['h'] for x in g),l=min(x['l'] for x in g),c=g[-1]['c'],v=sum(x['v'] for x in g),buy=sum(x['buy'] for x in g) if flow else None,sell=sum(x['sell'] for x in g) if flow else None,lb=sum(x['lb'] for x in g) if flow else None,ls=sum(x['ls'] for x in g) if flow else None,flow_ok=int(flow),imb=avg([x['imb'] for x in g]) if all(x['imb'] is not None for x in g) else None,oi=None,funding=None,source='hist10')

def feat10(d,m,tf,tier):
    x=list(m['x'][:14]);risk=d['side']*(d['limit']-d['sl'])/d['limit'];rr=(d['side']*(d['tp']-d['limit'])/d['limit']-COST)/(risk+COST)
    return [1.,*[clip(v) for v in x[:13]],clip(risk*100),clip(rr/4),d['score']/100,float(d['projected']),clip((m.get('cvd') or 0)*3)*d['side'] if tier=='flow' else 0.,clip((m.get('whale') or 0)*8)*d['side'] if tier=='flow' else 0.,clip(m.get('book') or 0)*d['side'] if tier=='flow' else 0.,float(tier=='flow' and m.get('book') is not None),m['flow_n']/4 if tier=='flow' else 0.,float(tf==1),float(d['side'])]

def simulate10(bars,i,d,tf,policy,atr):
    # Match Lab940's fixed reference/fast/ATR timing, conservative limit fills and stops.
    # Managed variant uses only break-even trailing, not Lab940's learned exit.
    step=tf*MIN10;side=d['side'];entry=None;sl=d['sl'];tp=d['tp'];risk=None;mfe=0.;due=i+2;last=i
    for j in range(due,min(len(bars),due+max(3,60//tf)+1)):
        b=bars[j];last=j
        if b['s']!=bars[i]['s']+(j-i)*step:return None
        fresh=False
        if entry is None:
            if policy=='fast' or (b['l']<d['limit'] if side==1 else b['h']>d['limit']):
                entry=b['o'] if policy=='fast' else d['limit'];fresh=True
                if policy=='atr':
                    dist=max(.00035*entry,min(.012*entry,1.2*atr));sl=entry-side*dist;tp=entry+side*(1.6*(dist+COST*entry)+COST*entry)
                risk=side*(entry-sl)/entry;reward=side*(tp-entry)/entry
                if not (.00035<=risk<=.012 and reward>COST and tp>0 and sl>0):return (0.,b['s']+step,'invalid_entry')
            elif j>=due+2:return (0.,b['s']+step,'unfilled')
        if entry is None:continue
        px=None;status='timeout'
        if b['l']<=sl if side==1 else b['h']>=sl:px=min(b['o'],sl) if side==1 else max(b['o'],sl);status='SL'
        elif not fresh and (b['h']>=tp if side==1 else b['l']<=tp):px=tp;status='TP'
        elif j>=due+max(3,60//tf):px=b['c']
        if px is not None:return (side*(px/entry-1)-COST,b['s']+step,status)
        if not fresh and policy=='managed':
            mfe=max(mfe,side*((b['h'] if side==1 else b['l'])/entry-1))
            candidate=entry+side*COST*entry
            if mfe>=risk and side*(b['c']-entry)>COST*entry and side*(candidate-sl)>0 and side*(tp-candidate)>0:sl=candidate
    return None

def candidates10(rows):
    out=[];deadline=time.monotonic()+180
    for tf in (1,3,5):
        bars=list(frames10(rows,tf));window=[];active={}
        for i,b in enumerate(bars):
            if i%100==0 and time.monotonic()>deadline:raise TimeoutError('historical replay budget')
            if window and b['s']!=window[-1]['s']+tf*MIN10:window=[];active={}
            window=(window+[b])[-100:]
            if len(window)<30:continue
            m=None;at=b['s']+tf*MIN10
            for side in (1,-1):
                for d in setups915(window,tf,side):
                    k=d['strategy'];tier='flow' if d['coverage']>=2 else 'price';score=d['score'] if tier=='flow' else d['price_score']
                    if score<(50 if tier=='flow' else 25) or (tier=='price' and k in ('cvd','absorb','range')):continue
                    key=(k,side)
                    if active.get(key,0)>=at:continue
                    if m is None:m=market930(window,tf)
                    res={p:simulate10(bars,i,d,tf,p,m['atr']) for p in HIST10_POLICIES}
                    if any(v is None for v in res.values()):continue
                    active[key]=res['reference'][1]+tf*MIN10
                    out.append(dict(at=at,end=max(z[1] for z in res.values()),tf=tf,strategy=k,side=side,tier=tier,regime=m['regime'],x=feat10(d,m,tf,tier),net={p:z[0] for p,z in res.items()}))
    return sorted(out,key=lambda r:r['at'])

def models10():return {}
def keys10(r):return ['all:'+r['tier'],'regime:'+r['regime']+':'+r['tier']]+['expert:'+k+':'+r['tier'] for k in EXPERT10 if k!='flow' or r['tier']=='flow']
def indices10(k):return EXPERT10.get(k.split(':')[1],range(25)) if k.startswith('expert:') else range(25)
def fit10(models,r):
    y=int(r['net']['reference']>0);x=r['x']
    for k in keys10(r):
        a=models.setdefault(k,dict(w=[0.]*25,n=0,win=0));idx=indices10(k);p=sigmoid(sum(a['w'][i]*x[i] for i in idx))
        for i in idx:a['w'][i]=max(-6,min(6,a['w'][i]+.025*((y-p)*x[i]-.002*a['w'][i])))
        a['n']+=1;a['win']+=y

def preds10(models,r):
    return {k:sigmoid(sum(models[k]['w'][i]*r['x'][i] for i in indices10(k))) for k in keys10(r) if k in models and models[k]['n']>=40}
def ensemble10(models,weights,r):
    ps=preds10(models,r);ws={k:weights.get(k,0.) for k in ps};total=sum(ws.values());return (sum(ps[k]*ws[k] for k in ps)/total if total>0 else None),ps

def performance10(rows):
    # Chronological candidate-level hypothetical PnL, not portfolio returns.
    vals=[r[1] for r in rows];gain=sum(x for x in vals if x>0);loss=-sum(x for x in vals if x<0);equity=peak=dd=0.;days=defaultdict(list)
    for at,x in sorted(rows):equity+=x;peak=max(peak,equity);dd=max(dd,peak-equity);days[at//DAY10].append(x)
    means=[avg(v) for v in days.values()];lower=None
    if len(means)>=2:
        mu=avg(means);sd=math.sqrt(sum((v-mu)**2 for v in means)/(len(means)-1));lower=mu-2*sd/math.sqrt(len(means))
    return dict(n=len(vals),days=len(days),net=avg(vals),pf=gain/loss if loss else None,dd=dd,win=avg([int(x>0) for x in vals]),lower=lower)

def train10(rows,cutoff):
    samples=candidates10(rows);start=rows[0]['s'] if rows else cutoff;span=cutoff-start;folds=[];models={};weights={};selected={};test_all=[]
    # Two expanding chronological folds; embargo: only outcomes ending before boundary.
    if span<6*DAY10 or len(samples)<80:return dict(cutoff=cutoff,samples=len(samples),folds=[],models={},weights={},selected={},test={},ready=False,reason='과거 6일 및 후보 80건 이상 필요')
    for a,b,c in ((.40,.55,.70),(.70,.85,1.0)):
        tr=start+int(span*a);va=start+int(span*b);te=start+int(span*c)
        training=[r for r in samples if r['at']<tr and r['end']<tr];validation=[r for r in samples if tr<=r['at']<va and r['end']<va];testing=[r for r in samples if va<=r['at']<te and r['end']<te]
        models={};weights={};selected={}
        for r in sorted(training,key=lambda r:r['end']):fit10(models,r)
        errors=defaultdict(list);bases=defaultdict(list)
        for r in validation:
            base=models.get('all:'+r['tier']);y=int(r['net']['reference']>0)
            for k,p in preds10(models,r).items():errors[k].append((p-y)**2);bases[k].append(((base['win']+1)/(base['n']+2)-y)**2)
        # Weight only experts beating their same-cohort base in validation.
        weights={k:max(0.,avg(bases[k])-avg(v)) for k,v in errors.items() if len(v)>=30}
        for tier in ('price','flow'):
            v=[r for r in validation if r['tier']==tier];stats={p:performance10([(r['end'],r['net'][p]) for r in v]) for p in HIST10_POLICIES};base=stats['reference'];eligible=[p for p,z in stats.items() if z['n']>=40 and z['days']>=2 and z['lower'] is not None and z['lower']>0 and z['net']>max(0.,base['net'] or 0.)]
            selected[tier]=max(eligible,key=lambda p:stats[p]['lower']) if eligible else 'reference'
        vals=[];loss=[];base_loss=[]
        for r in testing:
            p,_=ensemble10(models,weights,r);base=models.get('all:'+r['tier']);y=int(r['net']['reference']>0)
            if p is not None and base:
                err=(p-y)**2;be=((base['win']+1)/(base['n']+2)-y)**2;loss.append(err);base_loss.append(be);test_all.append((r,err,be))
            vals.append(r)
        fold=dict(train=len(training),validation=len(validation),test=len(testing),train_end=tr,validation_end=va,test_end=te,brier=avg(loss),baseline=avg(base_loss),predicted=len(loss),tiers={tier:dict(n=sum(r['tier']==tier for r in vals),brier=avg([a for r,a,b in test_all if r['tier']==tier and va<=r['at']<te]),baseline=avg([b for r,a,b in test_all if r['tier']==tier and va<=r['at']<te])) for tier in ('price','flow')},policies={p:performance10([(r['end'],r['net'][p]) for r in vals]) for p in HIST10_POLICIES},adaptive=performance10([(r['end'],r['net'][selected[r['tier']]]) for r in vals]),selected=selected.copy())
        folds.append(fold)
    # Frozen last-fold weights; both disjoint holdouts must pass for research eligibility.
    test={}
    for tier in ('price','flow'):
        g=[(r,a,b) for r,a,b in test_all if r['tier']==tier];z=performance10([(r['end'],r['net']['reference']) for r,a,b in g]);z.update(brier=avg([a for r,a,b in g]),baseline=avg([b for r,a,b in g]))
        z['ready']=bool(z['n']>=100 and z['days']>=5 and z['lower'] is not None and z['lower']>0 and z['pf'] is not None and z['pf']>=1.3 and z['brier']<z['baseline'] and all(f['tiers'][tier]['n']>=30 and f['tiers'][tier]['brier'] is not None and f['tiers'][tier]['brier']<f['tiers'][tier]['baseline'] for f in folds));test[tier]=z
    return dict(cutoff=cutoff,samples=len(samples),folds=folds,models=models,weights=weights,selected=selected,test=test,ready=any(z['ready'] for z in test.values()),reason='독립 과거 검증 · 실시간 검증 필요')

class Research10:
    def __init__(self,e,path):
        self.e=e;self.path=Path(path).parent/'history1000.sqlite3';self.livepath=Path(path);self.db=e.db;self.snapshot={};self.info={};self.last_tick=0;self.last_job=0;self.error='';self.job='대기';self.cache={};self.risk=[]
        self.db.executescript('''CREATE TABLE IF NOT EXISTS eval1000(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,tier TEXT,regime TEXT,asof INTEGER,version INTEGER,p REAL,base REAL,prior INTEGER,net REAL,available INTEGER,qualified INTEGER DEFAULT 0,screened INTEGER DEFAULT 0,PRIMARY KEY(s,tf,strategy,side));
CREATE INDEX IF NOT EXISTS eval1000_avail ON eval1000(tier,version,available);
CREATE TABLE IF NOT EXISTS webhook1000(event_id TEXT PRIMARY KEY,received INTEGER,s INTEGER,tf INTEGER,side INTEGER,price REAL,context TEXT);''');
        if 'screened' not in {x[1] for x in self.db.execute('PRAGMA table_info(eval1000)')}:self.db.execute('ALTER TABLE eval1000 ADD COLUMN screened INTEGER DEFAULT 0')
        if 'context' not in {x[1] for x in self.db.execute('PRAGMA table_info(webhook1000)')}:self.db.execute('ALTER TABLE webhook1000 ADD COLUMN context TEXT')
        self.db.commit()
        try:
            if not self.path.exists() and not space10(self.path):self.job='저장 공간 부족';return
            with hist10_connect(self.path) as db:
                self.snapshot=meta10(db,'snapshot',{});self.info=self.status_history(db);self.last_job=meta10(db,'last_job',0)
            db.close()
        except Exception as ex:self.error=type(ex).__name__+' · 역사 DB 초기화 실패'
    def status_history(self,db):
        r=db.execute('SELECT count(*),min(s),max(s),sum(source!=\'archive10\' AND buy IS NOT NULL),sum(source=\'archive10\') FROM h').fetchone()
        return dict(n=r[0],first=r[1],last=r[2],flow=r[3] or 0,archive_only=r[4] or 0,target=365*1440,conflicts=meta10(db,'conflicts',0),rest_retry=meta10(db,'rest_retry',0),archive_retry=meta10(db,'archive_retry',0),cursor=meta10(db,'cursor'),archive_cursor=meta10(db,'archive_cursor'),archive_failures=meta10(db,'archive_failures1210',{}),error=meta10(db,'source_error',''),challenger={k:v for k,v in meta10(db,'challenger',{}).items() if k in ('generated','samples','test','reason','ready','cutoff')},bytes=sum(p.stat().st_size for p in self.path.parent.glob(self.path.name+'*') if p.is_file()))
    def sync(self,db,t):
        # Read live DB without writing; import confirmed historical minutes only.
        if not self.livepath.exists():return
        live=sqlite3.connect(self.livepath.resolve().as_uri()+'?mode=ro',uri=True,timeout=3);live.row_factory=sqlite3.Row
        try:
            rows=live.execute('SELECT * FROM candles WHERE tf=1 AND s>=? AND s+60000<=? ORDER BY s',(max(t-365*DAY10,meta10(db,'sync_at',0)-2*DAY10),t-16000)).fetchall();out=[]
            for r in rows:
                f=r['flow_ok'] and all(r[k] is not None for k in ('buy','sell','lb','ls'))
                out.append((r['s'],r['o'],r['h'],r['l'],r['c'],r['v'],r['buy'] if f else None,r['sell'] if f else None,r['lb'] if f else None,r['ls'] if f else None,r['imb'],'live10'))
            _,c=merge10(db,out);set10(db,'conflicts',meta10(db,'conflicts',0)+c)
            # Existing 3m measured flow cannot be split into fictional 1m flow.
            # Verify archive minute groups against observed 3m OHLCV and promote only matching groups.
            anchors=live.execute("SELECT * FROM candles WHERE tf=3 AND source IN ('ws','legacy_flow','rest','ws_backup') AND s>=? AND s+180000<=? ORDER BY s DESC LIMIT 5000",(t-365*DAY10,t-16000)).fetchall()
            for a in anchors:
                g=db.execute('SELECT * FROM h WHERE s>=? AND s<? ORDER BY s',(a['s'],a['s']+STEP)).fetchall()
                if len(g)!=3 or not any(x['source']=='archive10' for x in g):continue
                if any(x['s']!=a['s']+i*MIN10 for i,x in enumerate(g)):continue
                vals=(g[0]['o'],max(x['h'] for x in g),min(x['l'] for x in g),g[-1]['c'],sum(x['v'] for x in g))
                if all(abs(vals[i]-a[k])<=1e-6 for i,k in enumerate(('o','h','l','c'))) and abs(vals[4]-a['v'])<=max(1e-5,a['v']*.00001):db.execute("UPDATE h SET source='verified10' WHERE s>=? AND s<? AND source='archive10'",(a['s'],a['s']+STEP))
            set10(db,'sync_at',t)
        finally:live.close()
    def work(self,t,rest_block=0):
        if not space10(self.path):return None,None,'저장 공간 보호 · 장기 수집 중지'
        db=hist10_connect(self.path)
        try:
            self.sync(db,t);end=bucket(t-16000,1);start=end-365*DAY10
            # Only the historical DB is pruned. Live DB untouched.
            # V11: keep all acquired historical candles; space10 stops new archival work.
            db.commit()
            cursor=min(end,meta10(db,'cursor',end));retry=max(rest_block,meta10(db,'rest_retry',0));source_error=''
            # Paginated official REST. Resume cursor after each complete request. Don't retry on 403.
            if t>=retry and cursor>start:
                lo=max(start,cursor-1000*MIN10)
                try:
                    from urllib.parse import urlencode
                    url=REST+'?'+urlencode(dict(category='linear',symbol=SYMBOL,interval='1',start=lo,end=cursor-1,limit=1000))
                    with urllib.request.urlopen(url,timeout=12) as r:payload=json.loads(r.read(2*1024**2))
                    rows=restrows10(payload,lo,cursor)
                    if not rows:raise ValueError('empty historical response')
                    _,c=merge10(db,rows);set10(db,'conflicts',meta10(db,'conflicts',0)+c);set10(db,'cursor',min(x[0] for x in rows));set10(db,'rest_retry',0)
                except Exception as ex:
                    status=getattr(ex,'code',0);set10(db,'rest_retry',t+(3600000 if status in (403,429) else 300000));source_error='REST '+str(status or type(ex).__name__)
            # Official trade CSV is a separate public data product; no proxy or regional endpoint bypass.
            if not meta10(db,'archive_recheck1210',False):
                day0=(t//DAY10-2)*DAY10;old=meta10(db,'archive_cursor',day0)
                if old is not None and day0-14*DAY10<=old<day0:set10(db,'archive_cursor',day0)
                set10(db,'archive_recheck1210',True)
            if os.getenv('SMC10_ARCHIVE','1')=='1' and t>=meta10(db,'archive_retry',0) and space10(self.path):
                day0=(t//DAY10-2)*DAY10;day=min(day0,meta10(db,'archive_cursor',day0))
                if day>=start-DAY10:
                    date=datetime.datetime.fromtimestamp(day/1000,datetime.timezone.utc).date().isoformat()
                    try:
                        rows=archive_day10(date)
                        if not rows:raise ValueError('archive no unambiguous minutes')
                        failures=meta10(db,'archive_failures1210',{});failures.pop(date,None);set10(db,'archive_failures1210',failures);_,c=merge10(db,rows);set10(db,'conflicts',meta10(db,'conflicts',0)+c);set10(db,'archive_cursor',day-DAY10);set10(db,'archive_retry',t+900000)
                    except Exception as ex:
                        status=getattr(ex,'code',0);detail=type(ex).__name__+(': '+str(ex)[:160] if isinstance(ex,ValueError) else '');source_error+=(' · ' if source_error else '')+'CSV '+date+' '+str(status or detail);set10(db,'archive_retry',t+(21600000 if status in (403,429) else 3600000))
                        failures=meta10(db,'archive_failures1210',{});old=failures.get(date,{});attempt=old.get('attempt',0)+1;failures[date]=dict(attempt=attempt,reason=str(status or detail),at=t);set10(db,'archive_failures1210',failures)
                        # Transient limits/parse errors retry before moving on. Keep the failed date recorded.
                        if status==404 or (isinstance(ex,ValueError) and attempt>=3):set10(db,'archive_cursor',day-DAY10)
            if source_error:set10(db,'source_error',source_error)
            elif t>=retry:set10(db,'source_error','')
            db.commit();snap=meta10(db,'snapshot',{});info=self.status_history(db)
            # Fixed, bounded replay window; separate from 365-day acquisition target.
            days=max(7,min(30,int(os.getenv('SMC10_REPLAY_DAYS','7'))));last=info['last'];n=info['n']
            if last is not None and n>=6*1440 and t-meta10(db,'last_job',0)>=DAY10:
                cutoff=last+MIN10;rows=[dict(x) for x in db.execute('SELECT * FROM h WHERE s>=? AND s<? ORDER BY s',(cutoff-days*DAY10,cutoff))]
                # Avoid replacing a useful snapshot on transient training failure.
                try:
                    new=train10(rows,cutoff);new['generated']=t;new['replay_days']=days;new['bars']=len(rows);set10(db,'challenger',new);set10(db,'last_job',t)
                    # Keep prospective model identity stable for at least 14 days. A new model
                    # cannot inherit live outcomes. If no usable weights exist, retry daily.
                    if not snap.get('weights') or (new.get('ready') and t-snap.get('generated',0)>=14*DAY10):
                        set10(db,'snapshot',new);snap=new
                except Exception as ex:set10(db,'source_error','Replay '+type(ex).__name__);set10(db,'last_job',t)
                db.commit()
            return snap,self.status_history(db),'수집 및 독립 검증'
        finally:db.close()
    def live_stats(self,t,version,tier):
        rows=[dict(x) for x in self.db.execute('SELECT * FROM eval1000 WHERE version=? AND tier=? AND available<? AND available>=? AND net IS NOT NULL ORDER BY available DESC LIMIT 500',(version,tier,t,t-30*DAY10))];z=performance10([(x['available'],x['net']) for x in rows]);z.update(brier=avg([(x['p']-int(x['net']>0))**2 for x in rows]),baseline=avg([(x['base']-int(x['net']>0))**2 for x in rows]));recent=rows[:30];z['recent_net']=avg([x['net'] for x in recent]);z['recent_brier']=avg([(x['p']-int(x['net']>0))**2 for x in recent]);z['recent_base']=avg([(x['base']-int(x['net']>0))**2 for x in recent]);z['drift']=bool(len(recent)>=30 and (z['recent_net']<0 or z['recent_brier']>z['recent_base']));z['ready']=bool(z['n']>=100 and z['days']>=5 and z['lower'] is not None and z['lower']>0 and z['pf'] is not None and z['pf']>=1.3 and z['brier']<z['baseline'] and not z['drift']);sub=performance10([(x['available'],x['net']) for x in rows if x['screened']]);sub['ready']=bool(sub['n']>=40 and sub['days']>=5 and sub['lower'] is not None and sub['lower']>0 and sub['pf'] is not None and sub['pf']>=1.3);z['screened']=sub;return z
    def tick(self,t):
        if t-self.last_tick<3000:return
        self.last_tick=t;snap=self.snapshot;version=snap.get('generated');models=snap.get('models',{});weights=snap.get('weights',{})
        # Outcome only after reference trade has settled; no backdating predictions.
        for r in self.db.execute("SELECT a.s,a.tf,a.strategy,a.side,b.net,b.available FROM eval1000 a JOIN lab940_trade b USING(s,tf,strategy,side) WHERE a.available IS NULL AND b.policy='reference' AND b.available IS NOT NULL LIMIT 200").fetchall():
            self.db.execute('UPDATE eval1000 SET net=?,available=? WHERE s=? AND tf=? AND strategy=? AND side=?',(r['net'],r['available'],r['s'],r['tf'],r['strategy'],r['side']))
        # Snapshot remains frozen until the next scheduled training. Pooling across model versions is forbidden.
        if version and models and weights and self.e.execution11.disk_mode=="normal":
            live_cache={}
            for tf in (1,3,5):
                step=tf*MIN10;cut=bucket(t-16000,tf)-step
                if not cut+step<=t<cut+2*step or snap['cutoff']>cut+step or version>t:continue
                rs=self.e.contiguous(tf,cut+step,100);m=market930(rs,tf)
                if 'x' not in m:continue
                for r in self.db.execute('SELECT c.* FROM lab940_signal c LEFT JOIN eval1000 v USING(s,tf,strategy,side) WHERE c.tf=? AND c.s=? AND v.s IS NULL',(tf,cut)).fetchall():
                    if t>=r['due']:continue
                    d=dict(side=r['side'],limit=r['lim'],sl=r['sl'],tp=r['tp'],score=json.loads(r['context']).get('score',0),projected=bool(json.loads(r['x'])[-1]));tier=r['tier'];item=dict(tier=tier,regime=r['regime'],x=feat10(d,m,tf,tier));p,_=ensemble10(models,weights,item);base=models.get('all:'+tier)
                    if p is None or base is None:continue
                    if tier not in live_cache:live_cache[tier]=self.live_stats(t,version,tier)
                    stat=live_cache[tier];hist=snap.get('test',{}).get(tier,{});risk=r['side']*(r['lim']-r['sl'])/r['lim'];reward=r['side']*(r['tp']-r['lim'])/r['lim'];breakeven=(risk+COST)/(risk+reward) if risk+reward>0 else 1.
                    screened=bool(tier=='flow' and m['flow_n']==4 and p>=max(.60,breakeven+.05))
                    qualified=bool(hist.get('ready') and stat['ready'] and stat['screened']['ready'] and screened)
                    if self.db.execute('INSERT OR IGNORE INTO eval1000 VALUES(?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,?,?)',(r['s'],tf,r['strategy'],r['side'],tier,r['regime'],t,version,p,(base['win']+1)/(base['n']+2),base['n'],int(qualified),int(screened))).rowcount and qualified and os.getenv('TELEGRAM_VERIFIED1000','0')=='1':
                        self.e.queue(f'👑 V10 독립 검증 통과 후보 · 모의 연구\nBTCUSDT · {tf}분 · '+('LONG' if r['side']==1 else 'SHORT')+f'\n{STRATEGIES915[r["strategy"]]} · 수익 확률 추정 {p*100:.1f}%\n{alert_time(r["s"],tf)} (봉 마감)\n📍 지정가  {r["lim"]:,.2f}\n🎯 TP  {r["tp"]:,.2f}\n🛑 SL  {r["sl"]:,.2f}\n{plan_text1212(r["side"],r["lim"],r["tp"],r["sl"])}\n다음 전체 봉부터 독립 평가\n실거래 주문 없음 · 수익 보장 없음')
        self.risk=[];price=self.e.live.get('price');fresh=self.e.connected and price and 0<=t-self.e.live.get('ts',0)<15000
        for r in self.db.execute("SELECT tf,strategy,side,entry,tp,sl FROM multi915 WHERE status='open' LIMIT 30"):
            if not fresh:continue
            risk=r['side']*(price-r['sl'])/price;reward=r['side']*(r['tp']-price)/price
            self.risk.append(dict(tf=r['tf'],strategy=r['strategy'],side=r['side'],net=r['side']*(price/r['entry']-1)-COST,stop_distance=risk,target_distance=reward,status='손절 범위 도달 관측' if risk<=0 else '손절 접근' if risk<.001 else '목표 범위 도달 관측' if reward<=0 else '모의 포지션 관측'))
        self.db.commit();self.cache={}
    def state(self,t):
        snap=self.snapshot;v=snap.get('generated');key=(v,t//15000)
        if self.cache.get('key')==key:return self.cache['value']
        live={tier:self.live_stats(t,v,tier) for tier in ('price','flow')} if v else {};out=dict(history=self.info,job=self.job,error=self.error,cutoff=snap.get('cutoff'),generated=v,samples=snap.get('samples',0),replay_days=snap.get('replay_days'),bars=snap.get('bars',0),folds=snap.get('folds',[]),test=snap.get('test',{}),reason=snap.get('reason','과거 표본 대기'),experts=[dict(name=k,n=a['n'],weight=snap.get('weights',{}).get(k,0.)) for k,a in snap.get('models',{}).items()],live=live,risk=self.risk,webhooks=self.db.execute('SELECT count(*) FROM webhook1000').fetchone()[0],qualified=self.db.execute('SELECT count(*) FROM eval1000 WHERE qualified=1').fetchone()[0]);self.cache=dict(key=key,value=out);return out

async def research_loop10(e):
    while True:
        try:
            r=e.research10;r.job='과거 데이터 수집 / 학습 중';r.cache={}
            # Separate thread and SQLite connection, no live writer transaction held.
            snap,info,job=await asyncio.to_thread(r.work,now(),max(e.rest_due.values(),default=0) if e.rest_errors else 0)
            if snap is not None:r.snapshot=snap
            if info is not None:r.info=info
            r.job=job;r.error='';r.cache={}
        except asyncio.CancelledError:raise
        except Exception as ex:e.research10.error=type(ex).__name__+' · 장기 연구 오류';e.research10.job='재시도 대기';e.research10.cache={}
        await asyncio.sleep(60)

# V11: prospective execution lab. Existing signal, model and database tables unchanged.
import zlib, shutil, threading, queue, random
from collections import Counter
V11_MIN=60000
V11_POLICIES=('reference','adaptive')

def env11(name,default,lo,hi):
    try:v=float(os.getenv(name,str(default)))
    except (ValueError,TypeError):v=default
    return min(hi,max(lo,v)) if math.isfinite(v) else default

class Execution11:
    def __init__(self,e,path):
        self.e=e;self.db=e.db;self.path=Path(path);self.buff={};self.session=0;self.last_tick=0;self.last_clean=0;self.error='';self.storage_ok=True;self.cache=None
        self.funding_sources = {source: {'fields': {}, 'ts': 0} for source in ('main', 'backup', 'rest', 'ticker_retry')}
        self.funding_diag = {source: {'last_received': None, 'last_saved': None, 'counts': Counter()}
                             for source in self.funding_sources}
        self.links={'main':None,'backup':None};self.intervals=[];self.tape_done=set();self.tape_first=now();self.tape_diag=defaultdict(int)
        self.tape_links_recent = deque(maxlen=16)
        self.tape_failures_recent = deque(maxlen=16)
        self.maker=env11('SMC11_MAKER_FEE',.0002,0,.01);self.taker=env11('SMC11_TAKER_FEE',.00055,0,.01);self.slip=env11('SMC11_SLIPPAGE',.0002,0,.01)
        self.db.executescript('''CREATE TABLE IF NOT EXISTS tape1100(s INTEGER PRIMARY KEY,n INTEGER,v REAL,status TEXT,blob BLOB);
CREATE TABLE IF NOT EXISTS funding1100(s INTEGER PRIMARY KEY,rate REAL,mark REAL,next INTEGER,observed INTEGER);
CREATE TABLE IF NOT EXISTS signal1100(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,tier TEXT,regime TEXT,created INTEGER,due INTEGER,selected TEXT,qualified INTEGER,reason TEXT,context TEXT,PRIMARY KEY(s,tf,strategy,side));
CREATE TABLE IF NOT EXISTS trade1100(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,policy TEXT,status TEXT,lim REAL,tp REAL,sl REAL,entry REAL,fill_ms INTEGER,last INTEGER,exit REAL,closed INTEGER,available INTEGER,net REAL,fees REAL DEFAULT 0,slippage REAL DEFAULT 0,funding REAL DEFAULT 0,mfe REAL DEFAULT 0,mae REAL DEFAULT 0,p REAL,cal REAL,base REAL,expected REAL,prior_n INTEGER,reason TEXT,failure TEXT,initial_risk REAL,pending_sl REAL,activate_at INTEGER,exit_due INTEGER,PRIMARY KEY(s,tf,strategy,side,policy));
CREATE INDEX IF NOT EXISTS trade1100_active ON trade1100(status,last);
CREATE INDEX IF NOT EXISTS trade1100_avail ON trade1100(policy,available);
CREATE TABLE IF NOT EXISTS meta1100(k TEXT PRIMARY KEY,v TEXT);''')
        # Pin fee assumptions for this cohort; never pool outcomes generated with different costs.
        settings=dict(maker=self.maker,taker=self.taker,slip=self.slip)
        old=self.db.execute("SELECT v FROM meta1100 WHERE k='cost_model'").fetchone()
        if old:
            pinned=json.loads(old[0]);self.maker=pinned['maker'];self.taker=pinned['taker'];self.slip=pinned['slip'];self.cost_changed=(pinned!=settings)
        else:
            self.db.execute("INSERT INTO meta1100 VALUES('cost_model',?)",(json.dumps(settings),));self.cost_changed=False
        self.db.commit();self.space_at=0;self.halt=False;self.disk_mode="normal"
        row = self.db.execute('SELECT observed FROM funding1100 ORDER BY s DESC LIMIT 1').fetchone()
        self.last_funding_write = row[0] if row else 0
    def writable(self,t):
        if t-self.space_at>=10000 or not self.space_at:
            free=shutil.disk_usage(self.path.parent).free;self.halt=free<8*1024**2;self.disk_mode="critical" if self.halt else "price_priority" if free<48*1024**2 else "normal";self.storage_ok=self.storage_ok and self.disk_mode=="normal";self.space_at=t
            if not self.storage_ok:self.buff.clear()
        return not self.halt
    def tape_link(self,source,t,up):
        start=self.links[source]
        if start is not None:
            if t>start:self.intervals.append((start,t))
        self.links[source]=t if up else None
        if bool(start is not None) != up:
            self.tape_links_recent.append(dict(source=source, at=t, connected=up))
        self.intervals=[(a,b) for a,b in self.intervals if b>=t-360000]
        self.funding_sources[source] = {'fields': {}, 'ts': 0}
    def tape_full(self,s,t):
        # Union of subscribed intervals; exact OHLCV must ALSO agree.
        end=s+60000;reach=s
        intervals=self.intervals+[(a,t) for a in self.links.values() if a is not None]
        for a,b in sorted(intervals):
            if a>reach:break
            if b>reach:reach=b
            if reach>=end:return True
        return False
    def reset(self,t):
        # Keep already received ticks across reconnect; only end the main coverage interval.
        self.tape_link('main',t,False);self.session=t
    def tape_feed(self,m,t,source):
        if self.links[source] is None or not self.storage_ok:return
        for a in m.get('data',[]):
            try:ts=int(a['T']);p,q=float(a['p']),float(a['v']);ident=str(a['i']);side=a['S']
            except (KeyError,TypeError,ValueError):continue
            s=bucket(ts,1)
            if ts<self.links[source] or not t-60000<=ts<=t+5000 or s in self.tape_done:continue
            if not (a.get('s',self.e.symbol)==self.e.symbol and ident and len(ident)<=128 and math.isfinite(p) and math.isfinite(q) and p>0 and q>0 and side in ('Buy','Sell')):continue
            b=self.buff.setdefault(s,{'seen':{},'rows':[],'overflow':False,'conflict':False,'primary':0,'backup':0,'retry':False})
            if b['overflow']:continue
            row=(ts,p,q,side);old=b['seen'].get(ident)
            if old is not None:
                if old!=row:b['conflict']=True
                continue
            if len(b['rows'])>=60000:b['overflow']=True;b['rows'].clear();b['seen'].clear();continue
            b['seen'][ident]=row;b['rows'].append(row[:3]);b['primary' if source=='main' else 'backup']+=1
    def feed(self,m,t):
        topic=m.get('topic','')
        if m.get('op')=='subscribe' and m.get('success'):
            self.reset(t);self.tape_link('main',t,True);return
        if topic==f'publicTrade.{self.e.symbol}':
            if self.e.ack:self.tape_feed(m,t,'main')
        elif topic==f'tickers.{self.e.symbol}':
            self.funding_feed(m,t,'main')

    def funding_feed(self, message, received, source):
        stream = self.funding_sources[source]
        diag = self.funding_diag[source]
        counts = diag['counts']
        counts['received'] += 1
        diag['last_received'] = received
        kind, data = message.get('type'), message.get('data')
        if kind not in ('snapshot', 'delta') or not isinstance(data, dict) or data.get('symbol', self.e.symbol) != self.e.symbol:
            counts['invalid_message'] += 1
            return False
        try:
            stamp = int(str(message['ts']))
        except (TypeError, KeyError, ValueError):
            counts['invalid_timestamp'] += 1
            return False
        if stamp < stream['ts']:
            counts['out_of_order'] += 1
            return False
        if abs(received - stamp) > 10000:
            counts['stale_timestamp'] += 1
            # A delayed delta may contain a changed field. Wait for a complete tuple.
            stream['fields'].clear()
            return False
        stream['ts'] = stamp
        fields = stream['fields']
        if kind == 'snapshot':
            fields.clear()
        counts[kind] += 1
        names = ('fundingRate', 'markPrice', 'nextFundingTime')
        for name in names:
            if name in data:
                fields[name] = data[name]
        missing = [name for name in names if fields.get(name) in (None, '')]
        if missing:
            counts.update('missing_' + name for name in missing)
            return False
        try:
            rate = float(fields['fundingRate'])
            mark = float(fields['markPrice'])
            boundary = int(str(fields['nextFundingTime']))
        except (TypeError, ValueError, OverflowError):
            counts['invalid_fields'] += 1
            return False
        if not (math.isfinite(rate) and abs(rate) <= .05 and math.isfinite(mark) and mark > 0):
            counts['invalid_fields'] += 1
            return False
        if not stamp < boundary <= stamp + DAY10:
            counts['invalid_boundary'] += 1
            return False
        counts['validated'] += 1
        if stamp - self.last_funding_write < 5000:
            return False
        try:
            written = self.db.execute("""
                INSERT INTO funding1100 VALUES(?,?,?,?,?)
                ON CONFLICT(s) DO UPDATE SET rate=excluded.rate,mark=excluded.mark,
                    next=excluded.next,observed=excluded.observed
                WHERE excluded.observed>funding1100.observed
            """, (bucket(stamp,1),rate,mark,boundary,stamp)).rowcount
        except sqlite3.Error:
            counts['write_error'] += 1
            return False
        if written:
            self.last_funding_write = stamp
            diag['last_saved'] = stamp
            counts['saved'] += 1
        return bool(written)

    def funding_state(self):
        return dict(latest_observed=self.last_funding_write or None,
                    sources={source: dict(diag, counts=dict(diag['counts']))
                             for source, diag in self.funding_diag.items()})

    def recover_missing_minute(self,s,t,trades,previous):
        if previous is None or not trades:
            return None
        matches=None
        for tf in (3,5):
            base=bucket(s,tf)
            if base+tf*60000>t-15000:
                continue
            confirmed=self.db.execute("""SELECT o,h,l,c,v FROM candles WHERE tf=? AND s=?
                AND source IN ('ws','ws_price','ws_backup','rest','legacy_flow')""",(tf,base)).fetchone()
            if confirmed is None:
                continue
            siblings={row[0]:tuple(row[1:]) for row in self.db.execute(
                'SELECT s,o,h,l,c,v FROM candles WHERE tf=1 AND s>=? AND s<?',(base,base+tf*60000))}
            if len(siblings)!=tf-1:
                continue
            minutes=[siblings.get(base+i*60000) for i in range(tf)]
            candidates=operations.anchored_minute_candidates(trades,previous,minutes,
                                                             (s-base)//60000,tuple(confirmed))
            matches=candidates if matches is None else matches & candidates
        if matches is None or len(matches)!=1:
            return None
        values=next(iter(matches))
        if self.e.price922(1,s,values,'tape_price'):
            self.tape_diag['price_recovered']+=1
            self.e.recovered922+=1
        return self.db.execute('SELECT * FROM candles WHERE tf=1 AND s=?',(s,)).fetchone()

    def finalize(self,t):
        if not self.storage_ok:return
        self.tape_done={s for s in self.tape_done if s>=t-360000}
        # A minute with no received trades is also explicitly diagnosed.
        for s in range(max(bucket(self.tape_first,1),bucket(t,1)-4*60000),bucket(t,1),60000):
            if s not in self.buff and s not in self.tape_done and not self.db.execute('SELECT 1 FROM tape1100 WHERE s=?',(s,)).fetchone():
                self.buff[s]={'seen':{},'rows':[],'overflow':False,'conflict':False,'primary':0,'backup':0,'retry':False}
        for s,b in sorted(list(self.buff.items())):
            if t<s+90000:continue
            if t<s+TAPE_GAP_GRACE and b.get('checked_n')==len(b['rows']) and t-b.get('checked_at',0)<10000:continue
            b['checked_n']=len(b['rows']);b['checked_at']=t
            r=self.db.execute('SELECT * FROM candles WHERE tf=1 AND s=?',(s,)).fetchone()
            rows=sorted(b['rows'],key=lambda x:x[0]);v=math.fsum(x[2] for x in rows)
            first={x[1] for x in rows if x[0]==rows[0][0]} if rows else set();last={x[1] for x in rows if x[0]==rows[-1][0]} if rows else set();lo=min((x[1] for x in rows),default=None);hi=max((x[1] for x in rows),default=None);prev=previous1210(self.db,s)
            complete=self.tape_full(s,t)
            if r is None and complete and not b['overflow'] and not b['conflict']:
                r=self.recover_missing_minute(s,t,rows,prev)
            grade=minute_check1210(r,v,lo,hi,first,last,prev,complete,b['overflow'])
            if b['conflict']:grade='trade_id_conflict'
            ok=grade in ('strict','anchored_open')
            # Retain the received tape until the evaluator's gap deadline gives way.
            retry_until=s+TAPE_GAP_GRACE
            if r is None and complete and rows:
                retry_until=max(retry_until,bucket(s,5)+5*60000+20000)
            if not ok and t<retry_until:b['retry']=True;continue
            self.buff.pop(s,None);self.tape_done.add(s)
            record1210(self.db,'tape',s,grade,r,v,lo,hi,first,last,prev)
            status='ok' if grade=='strict' else grade
            blob=zlib.compress(json.dumps(rows,separators=(',',':')).encode(),3) if ok else None
            if self.db.execute('INSERT OR IGNORE INTO tape1100 VALUES(?,?,?,?,?)',(s,len(rows),v,status,blob)).rowcount:
                self.tape_diag[grade]+=1
                if not ok:
                    self.tape_failures_recent.append(dict(s=s, grade=grade, at=t,
                                                          main=b['primary'], backup=b['backup']))
                if ok and b['backup']:
                    self.tape_diag['backup_contributed'] += 1
                    trades = b['seen'].values()
                    amounts = [math.fsum(q for _,p,q,d in trades if d==side and (not large or p*q>=100000))
                               for large in (False,True) for side in ('Buy','Sell')]
                    repaired = self.db.execute("""
                        INSERT INTO flow1200(tf,s,buy,sell,lb,ls,status,book_n)
                        VALUES(1,?,?,?,?,?,?,0)
                        ON CONFLICT(tf,s) DO UPDATE SET buy=excluded.buy,sell=excluded.sell,
                            lb=excluded.lb,ls=excluded.ls,status=excluded.status
                        WHERE flow1200.status IN ('unverified','session_partial')
                    """,(s,*amounts,status)).rowcount
                    self.tape_diag['flow_recovered'] += repaired
                if ok and b['retry']:self.tape_diag['retry_recovered']+=1
                if ok and hasattr(self.e,'terminal20'):
                    try:self.e.terminal20.record_profile(s,grade,b['seen'])
                    except Exception as ex:self.e.terminal20.error='프로파일: '+type(ex).__name__
    def tape_state1213(self):
        return dict(backup=self.links['backup'] is not None,buffered=len(self.buff),retry=sum(b['retry'] for b in self.buff.values()),counts=dict(self.tape_diag),links=list(self.tape_links_recent),recent_failures=list(self.tape_failures_recent))
    def cost(self,entry,exit,side,market_entry,stop_exit,funding=0.):
        fees=(self.taker if market_entry else self.maker)+(exit/entry)*(self.taker if stop_exit else self.maker)
        slip=(self.slip if market_entry else 0.)+(exit/entry)*(self.slip if stop_exit else 0.)
        return side*(exit/entry-1)-fees-slip-funding,fees,slip
    def estimates(self,r,t,policy):
        # Only outcomes already available before signal. Pool by policy and tier, then narrow by regime/timeframe.
        rows=[dict(x) for x in self.db.execute('''SELECT a.*,b.tier,b.regime FROM trade1100 a JOIN signal1100 b USING(s,tf,strategy,side) WHERE a.policy=? AND b.tier=? AND a.available<? AND a.net IS NOT NULL ORDER BY a.available DESC LIMIT 800''',(policy,r['tier'],t))]
        # Each 5-minute block contributes at most one outcome per side (conservative representative).
        dedup={}
        for x in rows:
            k=(x['s']//300000,x['side']);old=dedup.get(k)
            if old is None or x['net']<old['net']:dedup[k]=x
        rows=sorted(dedup.values(),key=lambda x:x['available'],reverse=True)
        specific=[x for x in rows if x['tf']==r['tf'] and x['strategy']==r['strategy'] and x['regime']==r['regime']]
        medium=[x for x in rows if x['tf']==r['tf'] and x['regime']==r['regime']]
        group=specific if len(specific)>=30 else medium if len(medium)>=30 else rows
        filled=[x for x in group if x['entry'] is not None];allfilled=[x for x in rows if x['entry'] is not None]
        base=(sum(x['net']>0 for x in allfilled)+1)/(len(allfilled)+2)
        p=(sum(x['net']>0 for x in filled)+4*base)/(len(filled)+4)
        # Calibration uses previously stored, out-of-sample raw predictions, never current labels.
        binid=min(9,int(p*10));calrows=[x for x in allfilled if x['p'] is not None and min(9,int(x['p']*10))==binid]
        cal=(sum(x['net']>0 for x in calrows)+10*p)/(len(calrows)+10)
        expected=avg([x['net'] for x in group]);recent=rows[:30]
        stat=lab940_stats([dict(x,available=x['available']) for x in reversed(rows)])
        evaluated=[x for x in allfilled if x['cal'] is not None]
        brier=avg([(x['cal']-int(x['net']>0))**2 for x in evaluated]);baseline=avg([(x['base']-int(x['net']>0))**2 for x in evaluated])
        drift=len(recent)>=30 and avg([x['net'] for x in recent])<=0
        ready=bool(len(rows)>=100 and len(evaluated)>=100 and stat['days']>=5 and stat['lower'] is not None and stat['lower']>0 and stat['pf'] is not None and stat['pf']>=1.3 and brier<baseline and not drift and len(group)>=40 and expected is not None and expected>0 and len(calrows)>=30)
        return dict(p=p,cal=cal,base=base,expected=expected,n=len(group),filled=len(filled),cal_n=len(calrows),brier=brier,baseline=baseline,ready=ready,drift=drift,loss=1-p,loss_memory=dict(Counter(x['failure'] for x in group if x['failure'])),stat=stat)
    def compare(self,t,tier):
        rows=[dict(x) for x in self.db.execute('''SELECT a.net-b.net net,max(a.available,b.available) available,a.entry,a.s,a.side FROM trade1100 a JOIN trade1100 b USING(s,tf,strategy,side) JOIN signal1100 c USING(s,tf,strategy,side) WHERE a.policy='adaptive' AND b.policy='reference' AND c.tier=? AND a.available<? AND b.available<? AND a.net IS NOT NULL AND b.net IS NOT NULL ORDER BY max(a.available,b.available) DESC LIMIT 400''',(tier,t,t))]
        unique={}
        for x in rows:
            k=(x['s']//300000,x['side']);old=unique.get(k)
            if old is None or x['net']<old['net']:unique[k]=x
        a=lab940_stats(sorted(unique.values(),key=lambda x:x['available']));a['ready']=bool(a['n']>=100 and a['days']>=5 and a['lower'] is not None and a['lower']>0);return a
    def register(self,t):
        if not self.storage_ok:return
        rows=self.db.execute('''SELECT a.* FROM lab940_signal a LEFT JOIN signal1100 b USING(s,tf,strategy,side) WHERE b.s IS NULL AND a.asof>=? AND a.due>? ORDER BY a.asof LIMIT 80''',(t-120000,t)).fetchall()
        metrics = market_flow42(self.e,t) if rows else None
        directions = {}
        horizon = self.e.terminal20.horizon_research42(t,metrics) if rows else None
        for rr in rows:
            r=dict(rr);side=r['side'];lim=r['lim'];risk=side*(lim-r['sl'])/lim;reward=side*(r['tp']-lim)/lim;atr=r['atr'];key=(r['s'],r['tf'],r['strategy'],side)
            if not 0<risk<=.012 or reward<=0 or not atr:continue
            # Fixed reference plus dynamic TP/SL challenger. No retroactive rewrites.
            reg=r['regime'];dist=max(.0005*lim,min(.012*lim,atr*(1.3 if reg in ('up','down') else 1.6 if reg=='volatile' else 1.0)));adsl=lim-side*dist;adtp=lim+side*max(1.6*dist,2.2*(self.maker+self.taker+self.slip)*lim)
            ev={p:self.estimates(r,t,p) for p in V11_POLICIES};cmp=self.compare(t,r['tier']);selected='adaptive' if cmp['ready'] and ev['adaptive']['ready'] else 'reference';a=ev[selected]
            # Strict execution cohort: current 3m measured flow, not a score pretending to be a probability.
            f=self.e.contiguous(3,r['s']+r['tf']*V11_MIN,4);full=len(f)==4 and all(x['flow_ok'] for x in f)
            exposed=self.db.execute("SELECT count(*) FROM signal1100 a JOIN trade1100 b USING(s,tf,strategy,side) WHERE a.qualified=1 AND a.selected=b.policy AND b.status IN ('waiting','open')").fetchone()[0]
            screened=bool(full and r['tier']=='flow' and a['n']>=40 and a['expected'] is not None and a['expected']>0 and a['cal_n']>=20)
            # Pre-screened cohort is recorded before results even if it is not qualified.
            prior=[dict(x) for x in self.db.execute("SELECT b.net,b.available,b.entry,b.s,b.side FROM signal1100 a JOIN trade1100 b USING(s,tf,strategy,side) WHERE a.selected=b.policy AND a.tier=? AND b.policy=? AND b.available<? AND b.net IS NOT NULL AND json_extract(a.context,'$.screened')=1 ORDER BY b.available DESC LIMIT 400",(r['tier'],selected,t))]
            independent={}
            for x in prior:
                k=(x['s']//300000,x['side']);old=independent.get(k)
                if old is None or x['net']<old['net']:independent[k]=x
            ps=lab940_stats(sorted(independent.values(),key=lambda x:x['available']));pr=bool(ps['n']>=40 and ps['days']>=5 and ps['lower'] is not None and ps['lower']>0 and ps['pf'] is not None and ps['pf']>=1.3)
            tape_n=self.db.execute("SELECT count(*) FROM tape1100 WHERE s>=? AND s<? AND status='ok'",(bucket(t-16000,1)-4*V11_MIN,bucket(t-16000,1))).fetchone()[0]
            qualified=bool(a['ready'] and screened and pr and tape_n>=3 and not exposed)
            reason='검증 기준 충족' if qualified else '중복 위험 노출' if exposed else '실제 수급 부족' if not full or r['tier']!='flow' else '체결 순서 자료 부족' if tape_n<3 else '독립 검증 표본/성적 부족'
            if r['tf'] not in directions:
                directions[r['tf']]=self.e.terminal20.direction_consensus42(r['tf'],t,metrics)
            audit = dict(at=t, **directions[r['tf']])
            context=json.dumps(dict(direction_audit42=audit,horizon_research42=horizon,market_flow42=metrics,compare=cmp,estimate=a,full=full,screened=screened,screened_stats=ps,tape_n=tape_n,score=json.loads(r['context']).get('score'),fees=dict(maker=self.maker,taker=self.taker,slip=self.slip)),allow_nan=False)
            if not self.db.execute('INSERT OR IGNORE INTO signal1100 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',(*key,r['tier'],reg,t,r['due'],selected,int(qualified),reason,context)).rowcount:continue
            for p in V11_POLICIES:
                x=ev[p];tp,sl=(r['tp'],r['sl']) if p=='reference' else (adtp,adsl);d=side*(lim-sl)/lim
                self.db.execute('INSERT INTO trade1100(s,tf,strategy,side,policy,status,lim,tp,sl,p,cal,base,expected,prior_n,initial_risk) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(*key,p,'waiting',lim,tp,sl,x['p'],x['cal'],x['base'],x['expected'],x['n'],d));self.e.stability111.forecast(r,t,p)
            if qualified and os.getenv('TELEGRAM_VERIFIED1100','1')=='1':
                tp,sl=(r['tp'],r['sl']) if selected=='reference' else (adtp,adsl)
                self.e.queue(f'👑 V11 독립 검증 후보 | '+('🟢 LONG' if side==1 else '🔴 SHORT')+f'\nBTCUSDT · {r["tf"]}분 · {STRATEGIES915.get(r["strategy"],r["strategy"])}\n{alert_time(r["s"],r["tf"])} (봉 마감)\n📍 지정가 {lim:,.2f}\n🎯 TP {tp:,.2f}\n🛑 SL {sl:,.2f}\n{plan_text1212(side,lim,tp,sl)}\n다음 전체 봉부터 독립 평가\n보정 수익 확률 {a["cal"]*100:.1f}% · 표본 {a["n"]}\n후보당 과거 평균 순수익 {a["expected"]*100:+.3f}%\n모의 연구 · 비용 가정값 · 자동 주문 없음')
    def funding_cost(self,r,until):
        start=r['fill_ms'];end=until
        # Each minute's announced funding time is recorded. Exclude if a possible boundary has no estimate.
        q=self.db.execute('SELECT next,rate,mark,observed FROM funding1100 WHERE next>? AND next<=? AND observed<next AND observed>=next-300000 ORDER BY observed DESC',(start,end)).fetchall();events={}
        for x in q:events.setdefault(x[0],x)
        before=self.db.execute('SELECT next FROM funding1100 WHERE observed<=? AND observed>=? ORDER BY observed DESC LIMIT 1',(start,start-180000)).fetchone()
        if before is None:return None
        if before[0]<=end and before[0] not in events:return None
        # Funding intervals are exchange-defined; require observations surrounding the end as well.
        after=self.db.execute('SELECT next FROM funding1100 WHERE observed<=? AND observed>=? ORDER BY observed DESC LIMIT 1',(end,end-180000)).fetchone()
        if after is None:return None
        if after[0]<=end and after[0] not in events:return None
        return sum(r['side']*x[1]*x[2]/r['entry'] for x in events.values())
    def finish(self,r,status,t,at,px=None,market_exit=False):
        net=fees=slip=0.;fund=0.;reason=status
        if px is not None:
            fund=self.funding_cost(r,at)
            if fund is None:net=None;reason='funding_unknown';fund=0.
            else:net,fees,slip=self.cost(r['entry'],px,r['side'],False,market_exit,fund)
        elif status not in ('unfilled',):net=None
        failure=None
        if net is not None:
            if status=='unfilled':failure='미체결'
            elif net<0:failure='유리한 움직임 후 손실' if r['mfe']>=.5*r['initial_risk'] else '초기 역방향' if px is not None and at-r['fill_ms']<60000 else '수익 전환 실패' if status=='SL' else '시간·방어 청산 손실'
        self.db.execute('UPDATE trade1100 SET status=?,exit=?,closed=?,available=?,net=?,fees=?,slippage=?,funding=?,reason=?,failure=?,mfe=?,mae=? WHERE s=? AND tf=? AND strategy=? AND side=? AND policy=?',(status,px,at,t,net,fees,slip,fund,reason,failure,r['mfe'],r['mae'],r['s'],r['tf'],r['strategy'],r['side'],r['policy']))
    def step(self,r,rows,s,t):
        from itertools import groupby
        side=r['side'];key=(r['s'],r['tf'],r['strategy'],side,r['policy']);deadline=r['due']+max(3,60//r['tf'])*r['tf']*V11_MIN
        # A change decided after finalization is only effective from a subsequent full minute.
        if r.get('activate_at') is not None and s>=r['activate_at']:
            r['sl']=r['pending_sl'];r['pending_sl']=r['activate_at']=None
        # Same-millisecond events have no reliable ordering. Do not invent an order.
        for ts,g in groupby(rows,key=lambda x:x[0]):
            prices=[x[1] for x in g];lo,hi=min(prices),max(prices)
            if r['status']=='waiting':
                if ts>=r['due']+3*r['tf']*V11_MIN:self.finish(r,'unfilled',t,ts);return
                if not (lo<r['lim'] if side==1 else hi>r['lim']):continue
                r.update(status='open',entry=r['lim'],fill_ms=ts);self.db.execute('UPDATE trade1100 SET status=?,entry=?,fill_ms=? WHERE s=? AND tf=? AND strategy=? AND side=? AND policy=?',('open',r['entry'],ts,*key))
                if lo<=r['sl']<=hi or hi>=r['tp']>=lo or (lo<=r['sl'] if side==1 else hi>=r['sl']) or (hi>=r['tp'] if side==1 else lo<=r['tp']):
                    # A single price beyond SL guarantees entry/stop cross in our limit assumption; multiple prices are ambiguous.
                    if len(set(prices))>1:self.finish(r,'ambiguous',t,ts);return
                    if side*(prices[0]-r['sl'])<=0:self.finish(r,'SL',t,ts,prices[0],True);return
                continue
            if ts>=deadline or (r.get('exit_due') is not None and ts>=r['exit_due']):
                if len(set(prices))>1:self.finish(r,'ambiguous',t,ts);return
                self.finish(r,'SL' if side*(prices[0]-r['sl'])<=0 else 'timeout' if ts>=deadline else 'AI_EXIT',t,ts,prices[0],True);return
            slhit=lo<=r['sl'] if side==1 else hi>=r['sl'];tphit=hi>r['tp'] if side==1 else lo<r['tp']
            if slhit and tphit:self.finish(r,'ambiguous',t,ts);return
            if slhit:
                # The worst observed crossing price within this millisecond, plus modeled slippage.
                self.finish(r,'SL' if side*(r['sl']-r['entry'])<0 else 'defense',t,ts,lo if side==1 else hi,True);return
            if tphit:self.finish(r,'TP',t,ts,r['tp']);return
            vals=[side*(p/r['entry']-1) for p in prices];r['mfe']=max(r['mfe'],max(vals));r['mae']=min(r['mae'],min(vals))
        # Only after minute closes: adaptive stop moves for NEXT minute; never apply to earlier trades.
        if r['status']=='open' and r['policy']=='adaptive' and s+V11_MIN<=t<s+2*V11_MIN:
            close=self.db.execute('SELECT c FROM candles WHERE tf=1 AND s=?',(s,)).fetchone();last=close[0] if close else rows[-1][1];risk=r['initial_risk'];profit=side*(last/r['entry']-1)
            if r['mfe']>=risk and profit>self.maker+self.taker+self.slip:
                proposed=r['entry']*(1+side*(self.maker+self.taker+self.slip));proposed=max(r['sl'],proposed) if side==1 else min(r['sl'],proposed)
                if r.get('activate_at') is None and side*(proposed-r['sl'])>0:r['pending_sl']=proposed;r['activate_at']=bucket(t,1)+V11_MIN
            # Reverse structure + adverse move, using only finalized price information.
            hist=self.e.contiguous(3,s+V11_MIN,80);st=structure(hist) or {}
            if r.get('exit_due') is None and len(hist)>=30 and st.get('break_side')==-side and profit<-.5*risk:r['exit_due']=bucket(t,1)+V11_MIN
        self.db.execute('UPDATE trade1100 SET last=?,sl=?,mfe=?,mae=?,pending_sl=?,activate_at=?,exit_due=? WHERE s=? AND tf=? AND strategy=? AND side=? AND policy=?',(s,r['sl'],r['mfe'],r['mae'],r.get('pending_sl'),r.get('activate_at'),r.get('exit_due'),*key))
    def settle(self,t):
        cut=bucket(t-16000,1)-V11_MIN;cache={}
        for rr in self.db.execute("SELECT a.*,b.due FROM trade1100 a JOIN signal1100 b USING(s,tf,strategy,side) WHERE a.status IN ('waiting','open') ORDER BY a.s LIMIT 300").fetchall():
            r=dict(rr);start=r['due'] if r['last'] is None else r['last']+V11_MIN
            for s in range(start,min(cut,start+90*V11_MIN)+1,V11_MIN):
                if s not in cache:
                    a=self.db.execute('SELECT status,blob FROM tape1100 WHERE s=?',(s,)).fetchone();cache[s]=json.loads(zlib.decompress(a[1])) if a and a[0] in ('ok','anchored_open') and a[1] else None
                rows=cache[s]
                if rows is None:
                    if t>=s+TAPE_GAP_GRACE:self.finish(r,'gap',t,s)
                    break
                self.step(r,rows,s,t)
                st=self.db.execute('SELECT status FROM trade1100 WHERE s=? AND tf=? AND strategy=? AND side=? AND policy=?',(r['s'],r['tf'],r['strategy'],r['side'],r['policy'])).fetchone()[0]
                if st not in ('waiting','open'):break
    def tick(self,t):
        if t-self.last_tick<3000:return
        self.last_tick=t
        if t-self.last_clean>=60000:
            # Delete only V11 transient trade tape (not candles or learned outcomes). SQLite reuses freed pages.
            self.db.execute('DELETE FROM tape1100 WHERE s<?',(t-6*3600000,));self.db.execute('DELETE FROM funding1100 WHERE s<?',(t-2*DAY10,));n=self.db.execute('SELECT coalesce(sum(length(blob)),0) FROM tape1100').fetchone()[0]
            if n>20*1024**2:
                self.db.execute("""
                    DELETE FROM tape1100 WHERE s IN (
                        SELECT s FROM tape1100 WHERE s<?
                        AND NOT EXISTS (
                            SELECT 1 FROM trade1100 a JOIN signal1100 b USING(s,tf,strategy,side)
                            WHERE a.status IN ('waiting','open')
                              AND tape1100.s>=coalesce(a.last+60000,b.due)
                        )
                        AND NOT EXISTS (
                            SELECT 1 FROM live1212 l WHERE l.vstatus IN ('waiting','open')
                              AND tape1100.s>=coalesce(l.vlast+60000,(l.created/60000)*60000)
                        ) ORDER BY s LIMIT 60
                    )
                """, (t-2*3600000,))
            free=shutil.disk_usage(self.path.parent).free
            if free<48*1024**2 or n>=24*1024**2:
                self.db.execute("DELETE FROM tape1100 WHERE s<? AND NOT EXISTS (SELECT 1 FROM trade1100 a JOIN signal1100 b USING(s,tf,strategy,side) WHERE a.status IN ('waiting','open') AND tape1100.s>=coalesce(a.last+60000,b.due)) AND NOT EXISTS (SELECT 1 FROM live1212 l WHERE l.vstatus IN ('waiting','open') AND tape1100.s>=coalesce(l.vlast+60000,(l.created/60000)*60000))",(t-3*V11_MIN,))
                n=self.db.execute('SELECT coalesce(sum(length(blob)),0) FROM tape1100').fetchone()[0]
            self.storage_ok=free>=48*1024**2 and n<24*1024**2
            if not self.storage_ok:self.buff.clear()
            self.last_clean=t
        self.finalize(t);self.settle(t);self.register(t);self.db.commit();self.cache=None
    def state(self,t):
        if self.cache and self.cache[0]==t//10000:return self.cache[1]
        tape=[dict(x) for x in self.db.execute('SELECT status,count(*) n FROM tape1100 GROUP BY status')];stats=[]
        for tier in ('price','flow'):
            for p in V11_POLICIES:
                r=dict(tier=tier,tf=3,strategy='__all__',regime='__all__');a=self.estimates(r,t,p);stats.append(dict(tier=tier,policy=p,**a))
        risks=[];px=self.e.live.get('price');fresh=self.e.connected and px and 0<=t-self.e.live.get('ts',0)<15000
        for r in self.db.execute('SELECT a.*,b.qualified,b.selected FROM trade1100 a JOIN signal1100 b USING(s,tf,strategy,side) WHERE a.status=\'open\' AND a.policy=b.selected ORDER BY a.s DESC LIMIT 30'):
            net=self.cost(r['entry'],px,r['side'],False,True)[0] if fresh else None;risks.append(dict(tf=r['tf'],strategy=r['strategy'],side=r['side'],entry=r['entry'],tp=r['tp'],sl=r['sl'],net=net,qualified=bool(r['qualified']),risk=r['side']*(px-r['sl'])/px if fresh else None))
        counts=dict(self.db.execute('SELECT status,count(*) FROM trade1100 GROUP BY status'));excluded=dict(self.db.execute('SELECT reason,count(*) FROM trade1100 WHERE available IS NOT NULL AND net IS NULL GROUP BY reason'));data=dict(error=self.error,funding42=self.funding_state(),storage_ok=self.storage_ok and not self.halt,paused=self.halt,cost_changed=self.cost_changed,failures=dict(self.db.execute('SELECT failure,count(*) FROM trade1100 WHERE failure IS NOT NULL GROUP BY failure')),tape=tape,stats=stats,comparison={a:self.compare(t,a) for a in ('price','flow')},counts=counts,excluded=excluded,signals=self.db.execute('SELECT count(*) FROM signal1100').fetchone()[0],qualified=self.db.execute('SELECT count(*) FROM signal1100 WHERE qualified=1').fetchone()[0],risks=risks,fees=dict(maker=self.maker,taker=self.taker,slip=self.slip),saved={str(tf):self.db.execute('SELECT count(*) FROM candles WHERE tf=?',(tf,)).fetchone()[0] for tf in TFS},free_mb=round(shutil.disk_usage(self.path.parent).free/1024**2,1));self.cache=(t//10000,data);return data


# V11.1 additive diagnostics. Legacy trade labels and candle flow definitions stay unchanged.
class Stability111:
    def __init__(self,e):
        self.e=e;self.db=e.db;self.tickers={};self.groups={};self.cluster_overflow=set();self.book_ts=0;self.book_resync=False
        self.reconnects=0;self.backup_reconnects=0;self.queue_overflow=0;self.book_resets=0;self.queue_peak=0;self.delay_ms=0;self.loop_lag=0;self.loop_peak=0;self.scan_ms=0;self.state_ms=0;self.last_book_error='';self.connected_at=0;self.backoff=0;self.backup_backoff=0
        self.db.executescript("""CREATE TABLE IF NOT EXISTS cluster111(s INTEGER PRIMARY KEY,buy REAL,sell REAL,buy_n INTEGER,sell_n INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS forecast111(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,policy TEXT,created INTEGER,p_tp REAL,p_sl REAL,p_profit REAL,n INTEGER,PRIMARY KEY(s,tf,strategy,side,policy));""")
        self.db.commit();self.cache=None
    def reset(self,t):
        self.tickers.clear();self.groups.clear();self.cluster_overflow.clear();self.book_ts=0;self.book_resync=False;self.connected_at=t
    def tickers_at(self,ts):
        a=bucket(ts);row=self.tickers.setdefault(a,{})
        for k in ('openInterest','fundingRate'):
            q=self.e.ticker.get(k)
            if q and 0<=ts-q[1]<=300000 and (k not in row or ts>=row[k][1]):row[k]=(q[0],ts)
    def observed(self,s,k):
        q=self.tickers.get(s,{}).get(k)
        return q[0] if q and s<=q[1]<s+STEP else None
    def cluster(self,ts,side,p,q):
        s=bucket(ts)
        if s in self.cluster_overflow:return
        g=self.groups.setdefault(s,{})
        key=(ts,side)
        if key not in g and len(g)>=30000:self.cluster_overflow.add(s);self.groups.pop(s,None);return
        v,n=g.get(key,(0.,0.));g[key]=(v+p*q,n+1)
    def finish_cluster(self,s,valid_flow):
        g=self.groups.pop(s,{});overflow=s in self.cluster_overflow;self.cluster_overflow.discard(s)
        status='ok' if valid_flow and not overflow else 'overflow' if overflow else 'flow_unverified'
        if status=='ok':
            buys=[v for (ts,side),(v,n) in g.items() if side=='Buy' and v>=100000];sells=[v for (ts,side),(v,n) in g.items() if side=='Sell' and v>=100000]
            vals=(sum(buys),sum(sells),len(buys),len(sells))
        else:vals=(None,None,None,None)
        self.db.execute('INSERT OR IGNORE INTO cluster111 VALUES(?,?,?,?,?,?)',(s,*vals,status))
    def prune_memory(self,t):
        for d in (self.tickers,self.groups):
            for k in list(d):
                if k<t-4*STEP:d.pop(k,None)
        self.cluster_overflow={k for k in self.cluster_overflow if k>=t-4*STEP}
    def book_invalid(self,ts,reason):
        e=self.e;e.flow(bucket(ts))['bad']=True;e.flow12.invalid_book(ts);e.u=e.seq=None;e.bids.clear();e.asks.clear();e.live.pop('imb',None);e.live.pop('book_ts',None);e.live.pop('bid_wall',None);e.live.pop('ask_wall',None)
        self.book_resync=True;self.book_resets+=1;self.last_book_error=reason
    def forecast(self,r,t,policy):
        # Estimate distinct filled outcomes from previous, available, cost-verifiable records only.
        rows=self.db.execute("""SELECT a.status,a.net FROM trade1100 a JOIN signal1100 b USING(s,tf,strategy,side) WHERE a.policy=? AND b.tier=? AND a.available<? AND a.net IS NOT NULL AND a.entry IS NOT NULL ORDER BY a.available DESC LIMIT 300""",(policy,r['tier'],t)).fetchall()
        n=len(rows);counts=[sum(x['status']=='TP' for x in rows),sum(x['status']=='SL' for x in rows),sum(x['net']>0 for x in rows)]
        ps=[(v+1)/(n+(3 if i<2 else 2)) for i,v in enumerate(counts)]
        self.db.execute('INSERT OR IGNORE INTO forecast111 VALUES(?,?,?,?,?,?,?,?,?,?)',(r['s'],r['tf'],r['strategy'],r['side'],policy,t,*ps,n))
    def state(self,t):
        # Cache SQL aggregates, not live connection counters.
        if self.cache is None or t-self.cache[0]>=15000:
            recent=self.db.execute('SELECT * FROM cluster111 ORDER BY s DESC LIMIT 8').fetchall();forecasts=[dict(x) for x in self.db.execute("""SELECT f.policy,count(*) n,avg((f.p_tp-(a.status='TP'))*(f.p_tp-(a.status='TP'))) tp_brier,avg((f.p_sl-(a.status='SL'))*(f.p_sl-(a.status='SL'))) sl_brier,avg((f.p_profit-(a.net>0))*(f.p_profit-(a.net>0))) profit_brier FROM forecast111 f JOIN trade1100 a USING(s,tf,strategy,side,policy) WHERE a.net IS NOT NULL AND a.entry IS NOT NULL AND a.available>f.created GROUP BY f.policy""")];self.cache=(t,[dict(r) for r in recent],forecasts)
        return dict(reconnects=self.reconnects,backup_reconnects=self.backup_reconnects,backoff=self.backoff,backup_backoff=self.backup_backoff,queue_overflow=self.queue_overflow,queue_peak=self.queue_peak,delay_ms=self.delay_ms,loop_lag=self.loop_lag,loop_peak=self.loop_peak,scan_ms=self.scan_ms,state_ms=self.state_ms,book_resets=self.book_resets,book_error=self.last_book_error,clusters=self.cache[1],forecasts=self.cache[2],disk_mode=self.e.execution11.disk_mode)


# V12: minute-first verified flow, additive diagnostics and matched prospective comparison.
class Flow12:
    def __init__(self,e):
        self.e=e;self.db=e.db;self.start=now();self.session=self.start;self.buff={};self.last_book=0;self.wall_ring=[];self.wall_session=None;self.liq_seen=OrderedDict();self.last_tick=0;self.error='';self.last_state=None;self.last_ticker={};self.last_quality_clean=0;self.compare_waiting={}
        self.processed_through=0
        self.db.executescript('''CREATE TABLE IF NOT EXISTS flow1200(tf INTEGER,s INTEGER,buy REAL,sell REAL,lb REAL,ls REAL,imb REAL,oi REAL,funding REAL,cluster_buy REAL,cluster_sell REAL,liq_long REAL,liq_short REAL,liq_n INTEGER,status TEXT,book_n INTEGER,err REAL,PRIMARY KEY(tf,s));
CREATE TABLE IF NOT EXISTS walls1200(s INTEGER PRIMARY KEY,bid REAL,bid_usd REAL,ask REAL,ask_usd REAL,mid REAL,session INTEGER);
CREATE TABLE IF NOT EXISTS compare1200(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,created INTEGER,xp TEXT,xf TEXT,pp REAL,pf REAL,pc REAL,base REAL,net REAL,y INTEGER,available INTEGER,PRIMARY KEY(s,tf,strategy,side));
CREATE INDEX IF NOT EXISTS compare1200_pending ON compare1200(y,created);
CREATE TABLE IF NOT EXISTS model1200(tf INTEGER,kind TEXT,w TEXT,n INTEGER,win INTEGER,PRIMARY KEY(tf,kind));''');self.db.commit()
    def reset(self,t):
        # 이전 구독에서 분봉 종료까지 수신이 확인된 관측만 확정봉 검증까지 보존한다.
        for s,a in list(self.buff.items()):
            if a['session_complete'] or self.session<=s and s+60000<=self.processed_through:
                a['session_complete']=True
            else:
                del self.buff[s]
        self.session=t;self.processed_through=0;self.last_book=0;self.wall_session=None;self.last_ticker={};self.liq_seen.clear()
    def minute(self,s):
        return self.buff.setdefault(s,dict(buy=0.,sell=0.,lb=0.,ls=0.,lo=None,hi=None,first=None,last=None,opens=set(),closes=set(),groups={},overflow=False,books={},bad=False,oi=None,funding=None,liq_long=0.,liq_short=0.,liq_n=0,session_complete=False))
    def trade(self,ts,side,p,q):
        if ts<self.session or not self.e.ack:return
        s=bucket(ts,1);a=self.minute(s);k='buy' if side=='Buy' else 'sell';a[k]+=q
        if p*q>=100000:a['lb' if side=='Buy' else 'ls']+=q
        a['lo']=p if a['lo'] is None else min(p,a['lo']);a['hi']=p if a['hi'] is None else max(p,a['hi'])
        for key,prices,cmp in [('first','opens',lambda x,y:x<y),('last','closes',lambda x,y:x>y)]:
            if a[key] is None or cmp(ts,a[key]):a[key]=ts;a[prices]={p}
            elif ts==a[key]:a[prices].add(p)
        g=a['groups'];key=(ts,side)
        if not a['overflow']:
            if key not in g and len(g)>=30000:a['overflow']=True;g.clear()
            else:g[key]=g.get(key,0.)+p*q
    def book(self,ts,b,a,im):
        if ts<self.session or not self.e.ack:return
        sec=ts//1000;s=bucket(ts,1);m=self.minute(s);m['books'][sec]=im
        if ts//5000==self.last_book:return
        self.last_book=ts//5000
        bp,bq=max(b,key=lambda x:x[0]*x[1]);ap,aq=max(a,key=lambda x:x[0]*x[1]);mid=(b[0][0]+a[0][0])/2
        self.wall_ring.append([ts,bp,bp*bq,ap,ap*aq,mid,self.session]);self.wall_ring=self.wall_ring[-120:]
    def invalid_book(self,t):
        if self.e.ack and t>=self.session:
            self.minute(bucket(t,1))['bad']=True
    def ticker(self,ts):
        if ts<self.session or not self.e.ack:return
        a=self.minute(bucket(ts,1))
        for k,key in [('openInterest','oi'),('fundingRate','funding')]:
            q=self.e.ticker.get(k)
            if q and 0<=ts-q[1]<=300000:a[key]=q[0]
    def liquidations(self,m,t):
        if not self.e.ack:return
        # No exchange liquidation ID: deduplicate repeated whole batches, not equal individual fills.
        key=(m.get('ts'),json.dumps(m.get('data',[]),sort_keys=True,separators=(',',':')))
        if key in self.liq_seen:return
        self.liq_seen[key]=1
        if len(self.liq_seen)>512:self.liq_seen.popitem(last=False)
        for x in m.get('data',[]):
            try:ts=int(x['T']);p=float(x['p']);q=float(x['v']);side=x['S']
            except (KeyError,ValueError,TypeError):continue
            if x.get('s')!=self.e.symbol or side not in ('Buy','Sell') or not self.session<=ts<=t+5000 or ts<t-60000 or not(math.isfinite(p) and math.isfinite(q) and p>0 and q>0):continue
            a=self.minute(bucket(ts,1));a['liq_long' if side=='Buy' else 'liq_short']+=p*q;a['liq_n']+=1
    def finalize(self,t):
        # 구독 범위와 거래소 확정봉을 각각 확인한다.
        for s,a in sorted(list(self.buff.items())):
            if t<s+76000:continue
            full=a['session_complete'] or self.session<=s and s+60000<=self.processed_through
            if not full and self.session<=s and t<s+180000:continue
            r=self.db.execute('SELECT * FROM candles WHERE tf=1 AND s=?',(s,)).fetchone()
            if r is None and t<s+180000:continue
            self.buff.pop(s,None);v=a['buy']+a['sell'];err=abs(v-r['v'])/r['v'] if r and r['v']>0 else None
            prev=previous1210(self.db,s);grade=minute_check1210(r,v,a['lo'],a['hi'],a['opens'],a['closes'],prev,full)
            record1210(self.db,'flow',s,grade,r,v,a['lo'],a['hi'],a['opens'],a['closes'],prev);ok=grade in ('strict','anchored_open')
            keys=sorted(a['books']);book_ok=full and not a['bad'] and len(keys)>=40 and keys[0]<=s//1000+5 and keys[-1]>=s//1000+54 and all(y-x<=10 for x,y in zip(keys,keys[1:]))
            clusters=[sum(v for (ts,side),v in a['groups'].items() if side==k and v>=100000) if ok and not a['overflow'] else None for k in ('Buy','Sell')]
            flow=[a[k] if ok else None for k in ('buy','sell','lb','ls')];liq=[a[k] if full else None for k in ('liq_long','liq_short','liq_n')]
            self.db.execute('INSERT OR IGNORE INTO flow1200 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(1,s,*flow,avg(list(a['books'].values())) if book_ok else None,a['oi'],a['funding'],*clusters,*liq,'ok' if grade=='strict' else 'anchored_open' if ok else 'session_partial' if not full else 'unverified',len(keys),err))
    def aggregate(self,t, repair=None):
        for tf in (3,) if repair is not None else TFS:
            step=tf*60000;last=bucket(t-16000,tf)-step
            for s in repair if repair is not None else (last-step,last):
                if tf>1:
                    rr=self.db.execute('SELECT * FROM flow1200 WHERE tf=1 AND s>=? AND s<? ORDER BY s',(s,s+step)).fetchall()
                    if len(rr)!=tf or any(r['s']!=s+i*60000 for i,r in enumerate(rr)):continue
                    r=self.db.execute('SELECT * FROM candles WHERE tf=? AND s=?',(tf,s)).fetchone()
                    if not r:continue
                    prices=self.db.execute('SELECT s,o,h,l,c FROM candles WHERE tf=1 AND s>=? AND s<? ORDER BY s',(s,s+step)).fetchall()
                    if len(prices)!=tf or any(q['s']!=s+i*60000 for i,q in enumerate(prices)):continue
                    match=all(abs(a-b)<1e-6 for a,b in zip((prices[0]['o'],max(q['h'] for q in prices),min(q['l'] for q in prices),prices[-1]['c']),(r['o'],r['h'],r['l'],r['c'])))
                    allflow=all(q['status'] in ('ok','anchored_open') for q in rr);ok=match and allflow;v=sum((q['buy'] or 0)+(q['sell'] or 0) for q in rr);err=abs(v-r['v'])/r['v'] if allflow and r['v']>0 else None;ok=ok and r['v']>0 and abs(v-r['v'])<=max(1e-5,r['v']*.00001)
                    def total(k):return sum(q[k] for q in rr) if all(q[k] is not None for q in rr) else None
                    im=avg([q['imb'] for q in rr]) if all(q['imb'] is not None for q in rr) else None
                    self.db.execute('INSERT INTO flow1200 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(tf,s) DO UPDATE SET buy=excluded.buy,sell=excluded.sell,lb=excluded.lb,ls=excluded.ls,status=excluded.status,err=excluded.err WHERE flow1200.status=\'unverified\' AND excluded.status IN (\'ok\',\'anchored_open\')',(tf,s,*[total(k) if ok else None for k in ('buy','sell','lb','ls')],im,rr[-1]['oi'],rr[-1]['funding'],total('cluster_buy') if ok else None,total('cluster_sell') if ok else None,total('liq_long'),total('liq_short'),total('liq_n'),('ok' if all(q['status']=='ok' for q in rr) else 'anchored_open') if ok else 'unverified',sum(q['book_n'] for q in rr),err))
                # Enrich only previously empty fields of newly collected non-3m candles. No historical labels changed.
                if tf!=3:
                    q=self.db.execute('SELECT * FROM flow1200 WHERE tf=? AND s=? AND status IN (\'ok\',\'anchored_open\')',(tf,s)).fetchone()
                    if q:self.db.execute('UPDATE candles SET buy=?,sell=?,lb=?,ls=?,flow_ok=1,imb=coalesce(imb,?),oi=coalesce(oi,?),funding=coalesce(funding,?) WHERE tf=? AND s=? AND flow_ok=0 AND buy IS NULL AND sell IS NULL AND abs(v-?)<=max(0.00001,v*0.00001)',(q['buy'],q['sell'],q['lb'],q['ls'],q['imb'],q['oi'],q['funding'],tf,s,q['buy']+q['sell']))
    def legacy1210(self,t):
        # Direct validated 3m flow is not fabricated minute data. Never use it as execution tape.
        end=bucket(t-16000,3)-STEP
        self.db.execute("""INSERT OR IGNORE INTO flow1210_legacy
            SELECT 3,c.s,c.buy,c.sell,c.lb,c.ls,c.imb,c.oi,c.funding,
            CASE WHEN k.status='ok' THEN k.buy END,CASE WHEN k.status='ok' THEN k.sell END,
            f.liq_long,f.liq_short,f.liq_n,'legacy_volume',coalesce(q.book_n,f.book_n,0),abs(c.buy+c.sell-c.v)/c.v
            FROM candles c LEFT JOIN quality904 q ON q.s=c.s LEFT JOIN cluster111 k ON k.s=c.s
            LEFT JOIN flow1200 f ON f.tf=3 AND f.s=c.s
            WHERE c.tf=3 AND c.s BETWEEN ? AND ? AND c.flow_ok=1 AND c.v>0
            AND c.buy>=0 AND c.sell>=0 AND c.lb>=0 AND c.ls>=0 AND c.lb<=c.buy AND c.ls<=c.sell
            AND abs(c.buy+c.sell-c.v)<=max(0.00001,c.v*0.001)
            AND (q.reason='ok' OR c.source='legacy_flow')
            AND NOT EXISTS(SELECT 1 FROM flow1200 x WHERE x.tf=3 AND x.s=c.s AND x.status IN ('ok','anchored_open'))""",(end-350*STEP,end))
    def model(self,tf,k,nf):
        r=self.db.execute('SELECT w,n,win FROM model1200 WHERE tf=? AND kind=?',(tf,k)).fetchone();return (json.loads(r[0]),r[1],r[2]) if r else ([0.]*nf,0,0)
    def compare(self,t):
        # Predictions are made before due time, never reconstructed after an outcome.
        for r in self.db.execute('SELECT * FROM compare1200 WHERE y IS NULL ORDER BY created LIMIT 300').fetchall():
            q=self.db.execute('SELECT status,net FROM multi915 WHERE s=? AND tf=? AND strategy=? AND side=?',(r['s'],r['tf'],r['strategy'],r['side'])).fetchone()
            if not q or q['status'] in ('waiting','open'):continue
            if q['net'] is None:
                self.db.execute('UPDATE compare1200 SET y=-1,available=? WHERE s=? AND tf=? AND strategy=? AND side=?',(t,r['s'],r['tf'],r['strategy'],r['side']));continue
            y=int(q['net']>0);xp=json.loads(r['xp']);xf=json.loads(r['xf'])
            for k,x in [('price',xp),('flow',xf),('combined',xp+xf[1:])]:
                w,n,win=self.model(r['tf'],k,len(x));p=sigmoid(sum(a*b for a,b in zip(w,x)));w=[max(-8,min(8,a+.035*(y-p)*b)) for a,b in zip(w,x)];self.db.execute('INSERT OR REPLACE INTO model1200 VALUES(?,?,?,?,?)',(r['tf'],k,json.dumps(w),n+1,win+y))
            self.db.execute('UPDATE compare1200 SET y=?,net=?,available=? WHERE s=? AND tf=? AND strategy=? AND side=?',(y,q['net'],t,r['s'],r['tf'],r['strategy'],r['side']))
        self.compare_waiting={}
        for r in self.db.execute("SELECT * FROM multi915 WHERE status='waiting' AND due>? AND s>=? AND s+tf*60000<=? AND s>=? AND NOT EXISTS(SELECT 1 FROM compare1200 q WHERE q.s=multi915.s AND q.tf=multi915.tf AND q.strategy=multi915.strategy AND q.side=multi915.side) AND NOT EXISTS(SELECT 1 FROM compare_skip1210 q WHERE q.s=multi915.s AND q.tf=multi915.tf AND q.strategy=multi915.strategy AND q.side=multi915.side) ORDER BY s LIMIT 100",(t,t-10*60000,t,self.start)).fetchall():
            rows=self.e.contiguous(r['tf'],r['s']+r['tf']*60000,30)
            if len(rows)<30:self.compare_waiting['연속봉 부족']=self.compare_waiting.get('연속봉 부족',0)+1;continue
            flow=[a for a in rows[-4:] if a['flow_ok'] and a['v']>0 and all(a[k] is not None for k in ('buy','sell','lb','ls'))]
            if len(flow)<2:self.compare_waiting['검증 수급 부족']=self.compare_waiting.get('검증 수급 부족',0)+1;continue
            dup=self.db.execute('''SELECT 1 FROM compare1200 c JOIN multi915 m USING(s,tf,strategy,side) WHERE c.s=? AND c.tf=? AND c.side=? AND abs(m.lim-?)<1e-6 AND abs(m.tp-?)<1e-6 AND abs(m.sl-?)<1e-6 LIMIT 1''',(r['s'],r['tf'],r['side'],r['lim'],r['tp'],r['sl'])).fetchone()
            if dup:
                self.db.execute('INSERT OR IGNORE INTO compare_skip1210 VALUES(?,?,?,?,?)',(r['s'],r['tf'],r['strategy'],r['side'],'same_plan'));continue
            v=sum(a['v'] for a in flow);side=r['side'];ref=rows[-1]['c'];st=structure(rows) or {};im=[a['imb'] for a in flow if a['imb'] is not None]
            xp=[1.,clip(side*(ref/rows[-5]['c']-1)*100),float(st.get('trend',0)*side),clip(side*(r['tp']-r['lim'])/r['lim']*100),clip(side*(r['lim']-r['sl'])/r['lim']*100)]
            xf=[1.,clip(side*sum(a['buy']-a['sell'] for a in flow)/v*3),clip(side*sum(a['lb']-a['ls'] for a in flow)/v*8),clip(side*(avg(im) or 0)),len(flow)/4,len(im)/4]
            probs=[];base=None
            for k,x in [('price',xp),('flow',xf),('combined',xp+xf[1:])]:
                w,n,win=self.model(r['tf'],k,len(x));probs.append(sigmoid(sum(a*b for a,b in zip(w,x))));base=(win+1)/(n+2)
            self.db.execute('INSERT OR IGNORE INTO compare1200(s,tf,strategy,side,created,xp,xf,pp,pf,pc,base) VALUES(?,?,?,?,?,?,?,?,?,?,?)',(r['s'],r['tf'],r['strategy'],side,t,json.dumps(xp),json.dumps(xf),*probs,base))
        self.db.execute('''INSERT OR IGNORE INTO compare_skip1210 SELECT m.s,m.tf,m.strategy,m.side,'due_elapsed_no_prediction' FROM multi915 m WHERE m.s>=? AND m.due<=? AND NOT EXISTS(SELECT 1 FROM compare1200 q WHERE q.s=m.s AND q.tf=m.tf AND q.strategy=m.strategy AND q.side=m.side) AND NOT EXISTS(SELECT 1 FROM compare_skip1210 q WHERE q.s=m.s AND q.tf=m.tf AND q.strategy=m.strategy AND q.side=m.side)''',(max(self.start,t-DAY10),t))
    def tick(self,t,post=False):
        if post:
            if self.e.execution11.disk_mode=='normal':self.compare(t);self.db.commit()
            return
        if t-self.last_tick<1000:return
        self.last_tick=t;self.finalize(t);self.aggregate(t);self.legacy1210(t)
        if t-self.last_quality_clean>=3600000:
            self.db.execute('DELETE FROM quality1210 WHERE s<?',(t-7*DAY10,));self.last_quality_clean=t
        if self.e.execution11.disk_mode=='normal':
            for a in self.wall_ring[-12:]:self.db.execute('INSERT OR IGNORE INTO walls1200 VALUES(?,?,?,?,?,?,?)',tuple(a))
            self.db.execute('DELETE FROM walls1200 WHERE s<?',(t-6*3600000,))
        self.db.commit()
    def state(self,t):
        frames={}
        for tf in TFS:
            end=bucket(t-16000,tf)-tf*60000;rs=[dict(q) for q in self.db.execute('SELECT * FROM flow1210_effective WHERE tf=? AND s BETWEEN ? AND ? ORDER BY s DESC LIMIT 8',(tf,end-7*tf*60000,end))];latest=rs[0] if rs else None;recent=[q for q in rs if q['status'] in ('ok','anchored_open','legacy_volume')];v=sum(q['buy']+q['sell'] for q in recent);delta_total=sum(q['buy']-q['sell'] for q in recent) if v else None;cvd=delta_total/v if v else None
            old=next((q for q in rs[1:] if q['oi'] is not None),None);oi_change=(latest['oi']/old['oi']-1) if latest and old and old['oi']>0 and latest['oi'] is not None and latest['s']-old['s']<=tf*60000*2 else None
            last4=[q for q in rs if q['s']>=end-3*tf*60000];bars=self.e.contiguous(tf,end+tf*60000,8);scenario='관측 부족';divergence=None
            if len(bars)>=4 and len(recent)>=2 and latest and latest['s']==end and latest['status'] in ('ok','anchored_open','legacy_volume'):
                move=bars[-1]['c']/bars[-4]['c']-1;delta=(latest['buy']-latest['sell'])/(latest['buy']+latest['sell']);span=bars[-1]['h']-bars[-1]['l'];rejection=(bars[-1]['c']-bars[-1]['l'])/span if span>0 else .5
                divergence='가격 하락·매수 수급' if move<0 and cvd>.04 else '가격 상승·매도 수급' if move>0 and cvd<-.04 else '뚜렷한 불일치 없음'
                scenario='매도 흡수 후보' if delta<-.1 and rejection>.7 else '매수 흡수 후보' if delta>.1 and rejection<.3 else '매수 수급 우세' if cvd>.08 else '매도 수급 우세' if cvd<-.08 else '혼합 수급'
            frames[str(tf)]=dict(latest=latest,valid=sum(q['status'] in ('ok','anchored_open','legacy_volume') for q in last4),strict=sum(q['status']=='ok' for q in last4),anchored=sum(q['status']=='anchored_open' for q in last4),legacy=sum(q['status']=='legacy_volume' for q in last4),book=sum(q['imb'] is not None for q in last4),cvd=cvd,delta_total=delta_total,oi_change=oi_change,age=t-latest['s']-tf*60000 if latest else None,scenario=scenario,divergence=divergence)
        compare=[]
        for tf in (1,3,5):
            for k,col in [('price','pp'),('flow','pf'),('combined','pc')]:
                q=self.db.execute(f'SELECT count(*) n,avg(({col}-y)*({col}-y)) brier,avg((base-y)*(base-y)) baseline,avg(net) common_net,sum(CASE WHEN {col}>=0.55 THEN 1 ELSE 0 END) selected,avg(CASE WHEN {col}>=0.55 THEN net END) selected_net FROM compare1200 WHERE tf=? AND y IN (0,1)',(tf,)).fetchone();compare.append(dict(tf=tf,kind=k,**dict(q)))
        walls=[list(q) for q in self.db.execute('SELECT * FROM walls1200 WHERE s>? ORDER BY s DESC LIMIT 240',(t-3600000,))];walls.reverse()
        active=[]
        for q in self.db.execute("SELECT tf,strategy,side,entry,tp,sl FROM multi915 WHERE status='open' ORDER BY s DESC LIMIT 20"):
            f=frames[str(q['tf'])];d=f['cvd'];active.append(dict(q,cvd=d,warning='수급 역방향' if d is not None and f['age'] is not None and f['age']<q['tf']*60000*2 and d*q['side']<-.10 else '관측 대기' if d is None or f['age'] is None or f['age']>=q['tf']*60000*2 else '수급 관측'))
        return dict(frames=frames,comparison=compare,quality1210=[dict(q) for q in self.db.execute('SELECT kind,grade,n FROM quality1210_counts ORDER BY kind,grade')],quality_recent=[dict(q,detail=json.loads(q['detail'])) for q in self.db.execute('SELECT * FROM quality1210 ORDER BY s DESC LIMIT 12')],duplicate_plans=self.db.execute("SELECT count(*) FROM compare_skip1210 WHERE reason='same_plan'").fetchone()[0],comparison_waiting=self.compare_waiting,comparison_skips=dict(self.db.execute('SELECT reason,count(*) FROM compare_skip1210 GROUP BY reason')),comparison_excluded=self.db.execute('SELECT count(*) FROM compare1200 WHERE y=-1').fetchone()[0],walls=walls,active=active,error=self.error,scope='observed top20 walls; liquidation bankruptcy-price not execution',pending=self.db.execute('SELECT count(*) FROM compare1200 WHERE y IS NULL').fetchone()[0])


# V12.1.2: independent prospective immediate-limit paper execution.
# Keep legacy candle-based trades/models intact; no retroactive fills or exchange orders.
def plan1212(side,entry,tp,sl):
    if entry is None or tp is None or sl is None or entry<=0:return None
    return dict(tp_move=side*(tp/entry-1),sl_move=side*(sl/entry-1))

def plan_text1212(side,entry,tp,sl):
    a=plan1212(side,entry,tp,sl)
    return '' if a is None else f'목표 변동률 {a["tp_move"]:+.2%} · 손절 변동률 {a["sl_move"]:+.2%} (비용 전)'

class Live1212:
    def __init__(self,e):
        self.e=e;self.db=e.db;self.active={};self.error='';self.seen=OrderedDict();self.watermark=0;self.pending={}
        self.db.executescript('''CREATE TABLE IF NOT EXISTS live1212(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,tier TEXT,created INTEGER,expiry INTEGER,deadline INTEGER,lim REAL,tp REAL,sl REAL,p REAL,n INTEGER,notify INTEGER,status TEXT,entry REAL,fill_ms INTEGER,closed INTEGER,exit REAL,vstatus TEXT DEFAULT 'waiting',ventry REAL,vfill INTEGER,vclosed INTEGER,vexit REAL,vlast INTEGER,vnet REAL,available INTEGER,PRIMARY KEY(s,tf,strategy,side));
CREATE INDEX IF NOT EXISTS live1212_pending ON live1212(vstatus,created);
CREATE INDEX IF NOT EXISTS live1212_stats ON live1212(tf,strategy,tier,available);
CREATE TABLE IF NOT EXISTS live_gap1213(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,minute INTEGER,reason TEXT,PRIMARY KEY(s,tf,strategy,side));''')
        # A restart cannot certify the missing live interval. Tape replay remains independent.
        self.db.execute("UPDATE live1212 SET status='gap' WHERE status IN ('waiting','open')");self.db.commit()
    def key(self,r):return tuple(r[k] for k in ('s','tf','strategy','side'))
    def register(self,s,tf,strategy,side,tier,lim,tp,sl,p,notify,t):
        if self.e.execution11.disk_mode!='normal' or not self.e.connected or not self.e.ack:return None
        if not (0<lim and side*(tp-lim)>0 and side*(lim-sl)>0):return None
        # Use only verified, previously available, filled outcomes of this execution policy.
        rows=self.db.execute("SELECT vstatus FROM live1212 WHERE tf=? AND strategy=? AND tier=? AND available<? AND ventry IS NOT NULL AND vnet IS NOT NULL AND vstatus IN ('TP','SL','timeout') ORDER BY available DESC LIMIT 200",(tf,strategy,tier,t)).fetchall()
        n=len(rows);prob=(sum(a[0]=='TP' for a in rows)+1)/(n+2) if n>=20 else None
        r=dict(s=s,tf=tf,strategy=strategy,side=side,tier=tier,created=t,expiry=t+3*tf*60000,deadline=t+3600000,lim=lim,tp=tp,sl=sl,p=prob,n=n,notify=int(notify),status='waiting',entry=None,fill_ms=None,closed=None,exit=None)
        if self.db.execute('INSERT OR IGNORE INTO live1212('+','.join(r)+') VALUES('+','.join('?' for _ in r)+')',tuple(r.values())).rowcount:
            self.active[self.key(r)]=r;return r
        return None
    def tracked(self,r):return self.db.execute('SELECT 1 FROM live1212 WHERE s=? AND tf=? AND strategy=? AND side=?',self.key(r)).fetchone() is not None
    @staticmethod
    def move(r,ts,prices):
        # All prices at one exchange timestamp are an unordered set. Never infer favorable ordering.
        side=r['side'];lo,hi=min(prices),max(prices);status=r['status']
        if status=='waiting':
            if ts>=r['expiry']:r.update(status='unfilled',closed=ts);return
            if not (lo<r['lim'] if side==1 else hi>r['lim']):return
            r.update(status='open',entry=r['lim'],fill_ms=ts)
            sl=lo<=r['sl'] if side==1 else hi>=r['sl'];tp=hi>r['tp'] if side==1 else lo<r['tp']
            if (sl or tp) and len(set(prices))>1:r.update(status='ambiguous',closed=ts);return
            if sl:r.update(status='SL',closed=ts,exit=lo if side==1 else hi)
            return
        if status!='open':return
        sl=lo<=r['sl'] if side==1 else hi>=r['sl'];tp=hi>r['tp'] if side==1 else lo<r['tp']
        if sl and tp:r.update(status='ambiguous',closed=ts);return
        if sl:r.update(status='SL',closed=ts,exit=lo if side==1 else hi);return
        if ts>=r['deadline']:
            if len(set(prices))>1:r.update(status='ambiguous',closed=ts)
            else:r.update(status='timeout',closed=ts,exit=prices[0])
            return
        if tp:r.update(status='TP',closed=ts,exit=r['tp'])
    def save(self,r):
        self.db.execute('UPDATE live1212 SET status=?,entry=?,fill_ms=?,closed=?,exit=? WHERE s=? AND tf=? AND strategy=? AND side=?',(*(r[k] for k in ('status','entry','fill_ms','closed','exit')),*self.key(r)))
    def announce(self,items,ts):
        groups=defaultdict(list)
        for r in items:
            if r['notify']:groups[(r['s'],r['tf'],r['side'],r['status'],r['lim'],r['tp'],r['sl'],r['entry'],r['exit'])].append(r)
        for group in groups.values():
            r=group[0];status=r['status'];names=' / '.join(STRATEGIES915.get(a['strategy'],a['strategy']) for a in group)
            event_at=r['fill_ms'] if status=='open' else r['closed'] or ts
            dt=datetime.datetime.fromtimestamp(event_at/1000,datetime.timezone(datetime.timedelta(hours=9))).strftime('%m/%d %H:%M:%S KST')
            title={'open':'실시간 모의체결','TP':'실시간 모의 익절','SL':'실시간 모의 손절','timeout':'시간 종료 관측','unfilled':'미체결','gap':'수신 공백','ambiguous':'체결 순서 불명'}.get(status,status)
            body=alert_prices(r['entry'] or r['lim'],r['tp'],r['sl'],'체결가' if r['entry'] is not None else '지정가')
            move=plan_text1212(r['side'],r['entry'] or r['lim'],r['tp'],r['sl']);result='' if r['exit'] is None else f'\n종료 관측가 {r["exit"]:,.2f} · 변동률 {r["side"]*(r["exit"]/r["entry"]-1):+.2%} (비용 전)'
            self.e.queue(f'{title} | {"LONG" if r["side"]==1 else "SHORT"}\nBTCUSDT · {r["tf"]}분 · 다중 SMC 실시간 연구\n{dt}\n{names}\n신호 {alert_time(r["s"],r["tf"])}\n\n{body}\n{move}{result}\n\n잠정 관측 · 확정 틱 검증 전 · 자동 주문 없음')
    def reset(self,t):
        changed=[]
        for r in self.active.values():r.update(status='gap',closed=t);self.save(r);changed.append(r)
        self.active.clear();self.seen.clear();self.watermark=0;self.pending.clear()
        if changed:self.announce(changed,t);self.db.commit()
    def feed(self,m,t):
        if not self.active:self.pending.clear();return
        if not self.e.ack or m.get('topic')!=f'publicTrade.{self.e.symbol}':return
        for a in m.get('data',[]):
            try:ts=int(a['T']);p=float(a['p']);q=float(a['v']);ident=str(a['i'])
            except (ValueError,KeyError,TypeError):continue
            if not (t-10000<=ts<=t+1000 and math.isfinite(p) and p>0 and math.isfinite(q) and q>0 and a.get('S') in ('Buy','Sell')):continue
            if ident in self.seen:continue
            self.seen[ident]=1
            if len(self.seen)>100000:self.seen.popitem(last=False)
            self.pending.setdefault(ts,[]).append(p)
        self.drain(t)
    def drain(self,t):
        changed=[]
        groups=[(ts,self.pending.pop(ts)) for ts in sorted(self.pending) if ts<=t-500]
        for ts,prices in groups:
            # Late or same-ms packets may alter ordering; mark active affected observations uncertain.
            late=ts<=self.watermark;self.watermark=max(self.watermark,ts)
            for k,r in list(self.active.items()):
                if ts<=r['created']:continue
                before=r['status']
                if late:r.update(status='ambiguous',closed=ts)
                else:self.move(r,ts,prices)
                if r['status']!=before:
                    self.save(r);changed.append(dict(r))
                    if r['status'] not in ('waiting','open'):self.active.pop(k,None)
        if changed:
            # Keep both entry and exit events if they occur in one received batch.
            self.announce(changed,t);self.db.commit()
    def verify(self,t):
        from itertools import groupby
        cut=bucket(t-30000,1)-60000;cache={};finished=[];reasons={}
        for rr in self.db.execute("SELECT * FROM live1212 WHERE vstatus IN ('waiting','open') ORDER BY created LIMIT 300").fetchall():
            a=dict(rr);r=dict(a,status=a['vstatus'],entry=a['ventry'],fill_ms=a['vfill'],closed=a['vclosed'],exit=a['vexit']);start=bucket(a['created'],1) if a['vlast'] is None else a['vlast']+60000
            for s in range(start,min(cut,start+70*60000)+1,60000):
                if s not in cache:
                    b=self.db.execute('SELECT status,blob FROM tape1100 WHERE s=?',(s,)).fetchone();cache[s]=json.loads(zlib.decompress(b[1])) if b and b[0] in ('ok','anchored_open') and b[1] else None;reasons[s]=b[0] if b else 'tape_missing'
                rows=cache[s]
                if rows is None:
                    if t>=s+300000:
                        r.update(status='gap',closed=s+60000);self.db.execute('INSERT OR IGNORE INTO live_gap1213 VALUES(?,?,?,?,?,?)',(*self.key(r),s,reasons[s]))
                    else:break
                else:
                    for ts,g in groupby(rows,key=lambda x:x[0]):
                        prices=[x[1] for x in g]
                        if ts<=a['created']:continue
                        self.move(r,ts,prices)
                        if r['status'] not in ('waiting','open'):break
                terminal=r['status'] not in ('waiting','open');net=None
                if terminal and r['exit'] is not None:
                    fund=self.e.execution11.funding_cost(dict(r),r['closed'])
                    if fund is not None:net=self.e.execution11.cost(r['entry'],r['exit'],r['side'],False,r['status']!='TP',fund)[0]
                self.db.execute('UPDATE live1212 SET vstatus=?,ventry=?,vfill=?,vclosed=?,vexit=?,vlast=?,vnet=?,available=? WHERE s=? AND tf=? AND strategy=? AND side=?',(r['status'],r['entry'],r['fill_ms'],r['closed'],r['exit'],s,net,t if terminal else None,*self.key(r)))
                if terminal:
                    self.active.pop(self.key(r),None);finished.append((a,r,net));break
        groups=defaultdict(list)
        for a,r,net in finished:
            if a['notify']:groups[(a['s'],a['tf'],a['side'],a['lim'],a['tp'],a['sl'],r['status'],r['entry'],r['exit'],net)].append((a,r))
        for key,g in groups.items():
            a,r=g[0];net=key[-1];names=' / '.join(STRATEGIES915.get(x[0]['strategy'],x[0]['strategy']) for x in g)
            status={'TP':'익절','SL':'손절','timeout':'시간 종료','unfilled':'미체결','gap':'데이터 공백','ambiguous':'순서 불명'}.get(r['status'],r['status'])
            gap=self.db.execute('SELECT reason FROM live_gap1213 WHERE s=? AND tf=? AND strategy=? AND side=?',self.key(r)).fetchone()
            gap_names={'session_partial':'연결 공백','volume_mismatch':'거래량 불일치','overflow':'틱 저장 한도 초과','missing':'확정봉 또는 체결 누락','tape_missing':'틱 기록 없음','trade_id_conflict':'체결 ID 충돌'}
            extra='\n검증 제외 사유: '+gap_names.get(gap[0], 'OHLC 불일치' if gap[0].startswith('ohlc_') else gap[0])+' ('+gap[0]+')' if gap else '\n검증 제외 사유: 펀딩 관측 부족' if net is None and r['exit'] is not None else ''
            self.e.queue(f'확정 틱 연구 검증 | {status} | {"LONG" if r["side"]==1 else "SHORT"}\nBTCUSDT · {a["tf"]}분 · {names}\n신호 {alert_time(a["s"],a["tf"])}\n'+(f'비용 반영 모의 순수익 {net:+.3%}' if net is not None else '순수익 미산정 · 학습 표본 제외' if r['status']!='unfilled' else '미체결 · 수익률 미산정')+extra+'\n기존 봉 AI 평가와 별도 · 자동 주문 없음')
        self.db.commit()
    def project(self,r):
        a=self.db.execute('SELECT * FROM live1212 WHERE s=? AND tf=? AND strategy=? AND side=?',self.key(r)).fetchone()
        if not a:return
        a=dict(a);gap=self.db.execute('SELECT reason FROM live_gap1213 WHERE s=? AND tf=? AND strategy=? AND side=?',self.key(r)).fetchone();r['gap_reason1213']=gap[0] if gap else None;r['legacy_status']=r['status'];r['legacy_p']=r['p'];r['live1212']=True;r['live_p']=a['p'];r['live_n']=a['n'];r['live_created']=a['created'];r['live_expiry']=a['expiry'];r['verified_status']=a['vstatus'];r['live_status']=a['status'];r['live_net']=a['vnet'];terminal=a['vstatus'] not in ('waiting','open')
        use_verified=terminal
        r['status']=a['vstatus'] if use_verified else a['status'];r['entry']=a['ventry'] if use_verified else a['entry'];r['exit']=a['vexit'] if use_verified else a['exit'];r['closed_at']=a['vclosed'] if use_verified else a['closed'];r['net']=a['vnet'] if terminal else None;r['live_verified']=terminal and a['vstatus'] not in ('gap','ambiguous');r['fill_at']=a['vfill'] if use_verified else a['fill_ms']


# V12.2: read-only performance dashboard. No changes to execution or training labels.
PERF1220_LIMIT=2000
PERF1220_MIN=20

def performance1220(e,t):
    cache=getattr(e,'perf1220_cache',None)
    if cache and 0<=t-cache['at']<30000:return cache
    db=e.db;cut=t-30*86400000;paths={};groups=[]
    def direction(r,h):
        step=r['tf']*60000
        # Legacy records have no actual issue timestamp: use a conservative nominal next full bar.
        start=max(r['s']+2*step, (int(r.get('created') or 0)//step+1)*step)
        k=(r['tf'],start,h)
        if k not in paths:
            if start+h*step>t-16000:paths[k]=None
            else:
                bars=db.execute('SELECT s,o,c FROM candles WHERE tf=? AND s>=? AND s<? ORDER BY s',(r['tf'],start,start+h*step)).fetchall()
                paths[k]=(bars[-1]['c']/bars[0]['o']-1) if len(bars)==h and all(b['s']==start+i*step for i,b in enumerate(bars)) and bars[0]['o']>0 else None
        x=paths[k]
        return None if x is None else int(r['side']*x>0)
    def fetch(sql,params=()):
        # Fixed query templates only; chronological selection never depends on results.
        return [dict(r) for r in db.execute('SELECT * FROM ('+sql+') WHERE s>=? AND s+tf*60000<=? ORDER BY s DESC,tf,side,strategy LIMIT ?',(*params,cut,t,PERF1220_LIMIT+1))]
    def summary(rows):
        truncated=len(rows)>PERF1220_LIMIT;rows=rows[:PERF1220_LIMIT];unique={};directions={}
        for r in rows:
            key=(r['s'],r['tf'],r['side'],r.get('lim'),r.get('tp'),r.get('sl'))
            unique.setdefault(key,r)
            d=(r['s'],r['tf'],r['side']);old=directions.get(d)
            if old is None or (r.get('created') or 0)>(old.get('created') or 0):directions[d]=r
        a=list(unique.values());wins=[r for r in a if r.get('entry') is not None and r.get('net') is not None and r.get('status') not in ('waiting','open','gap','ambiguous','unfilled','invalid_entry','funding_unknown') and (r.get('available') is None or r['available']<=t)]
        ns=[r['net'] for r in wins];early=[v for r in directions.values() if (v:=direction(r,1)) is not None];mid=[v for r in directions.values() if (v:=direction(r,3)) is not None]
        return dict(n=len(ns),win=avg([int(v>0) for v in ns]),tp=avg([int(r['status']=='TP') for r in wins]),net=avg(ns),early=avg(early),early_n=len(early),mid=avg(mid),mid_n=len(mid),candidates=len(a),pending=sum(r['status'] in ('waiting','open') for r in a),excluded=len(a)-len(wins)-sum(r['status'] in ('waiting','open') for r in a),truncated=truncated,duplicates=len(rows)-len(a))
    def add(key,name,desc,sql,params=(),split=None):
        rows=fetch(sql,params);g=dict(key=key,name=name,desc=desc,**summary(rows));g['frames']={str(tf):summary([r for r in rows if r['tf']==tf]) for tf in (1,3,5)}
        if split:g['details']=[dict(name=label,**summary([r for r in rows if r.get(split[0])==value])) for value,label in split[1]]
        groups.append(g)
    try:
        add('multi','다중 SMC · 기존 봉','가격·수급 분리',"SELECT s,tf,side,strategy,tier,lim,tp,sl,entry,status,net FROM multi915",split=('tier',[('price','가격 연구'),('flow','수급 연구')]))
        add('live','다중 SMC · 실시간 틱','최종 검증된 틱 손익만',"SELECT s,tf,side,strategy,tier,created,lim,tp,sl,ventry entry,vstatus status,vnet net,available FROM live1212",split=('tier',[('price','가격 연구'),('flow','수급 연구')]))
        add('full','전체 수급 연구','3분 · 기존 봉',"SELECT s,3 tf,side,'' strategy,NULL lim,tp,sl,entry,status,net FROM research903 WHERE cohort='live'")
        for mode,name in [('partial','보조 수급 연구'),('price','보조 가격 연구')]:
            add('aux_'+mode,name,'3분 · 기존 봉',"SELECT s,3 tf,side,mode strategy,NULL lim,tp,sl,entry,status,net FROM sample904 WHERE cohort='live' AND mode=?",(mode,))
        add('strict','엄격 SMC','3분 · 기존 봉',"SELECT s,3 tf,side,'' strategy,NULL lim,tp,sl,entry,status,net FROM trades")
        for policy,name in LAB940_POLICIES.items():
            add('lab_'+policy,'전략 실험 · '+name,'V9.4 · 모의 정책',"SELECT a.s,a.tf,a.side,a.strategy,a.tier,a.asof created,a.lim,a.tp,a.sl,b.entry,b.status,b.net,b.available FROM lab940_signal a JOIN lab940_trade b USING(s,tf,strategy,side) WHERE b.policy=?",(policy,))
        for key,name,where in [('all','V10 장기 AI · 전체','1'),('screened','V10 장기 AI · 선별','a.screened=1'),('qualified','V10 장기 AI · 검증 통과','a.qualified=1')]:
            add('v10_'+key,name,'기준 모의 거래 · 예측 시점 기록',"SELECT a.s,a.tf,a.side,a.strategy,a.asof created,b.lim,b.tp,b.sl,b.entry,b.status,a.net,a.available FROM eval1000 a JOIN lab940_trade b USING(s,tf,strategy,side) WHERE b.policy='reference' AND "+where)
        for key,name,where in [('reference','V11 틱 검증 · 기준',"b.policy='reference'"),('adaptive','V11 틱 검증 · 적응',"b.policy='adaptive'"),('qualified','V11 틱 검증 · 통과',"a.qualified=1 AND b.policy=a.selected")]:
            add('v11_'+key,name,'검증된 체결 순서 · 비용 반영',"SELECT a.s,a.tf,a.side,a.strategy,a.tier,a.created,b.lim,b.tp,b.sl,b.entry,b.status,b.net,b.available FROM signal1100 a JOIN trade1100 b USING(s,tf,strategy,side) WHERE "+where)
        for col,name in [('pp','가격 AI'),('pf','수급 AI'),('pc','종합 AI')]:
            add('v12_'+col,'V12 '+name,'수익확률 55% 이상 선별 후보',f"SELECT a.s,a.tf,a.side,a.strategy,a.created,b.lim,b.tp,b.sl,b.entry,b.status,a.net,a.available FROM compare1200 a JOIN multi915 b USING(s,tf,strategy,side) WHERE a.{col}>=0.55")
            g=groups[-1];r=db.execute(f"SELECT count(*) n,avg(CASE WHEN ({col}>=.55)=y THEN 1.0 ELSE 0.0 END) accuracy,avg(({col}-y)*({col}-y)) brier FROM compare1200 WHERE s>=? AND available<=? AND y IN (0,1)",(cut,t)).fetchone();g['classification']=dict(r)
        forecasts=[]
        for h in H930:
            rows=db.execute("SELECT probs,y FROM forecast930 WHERE h=? AND s>=? AND s+(h+1)*60000<=? AND y IN (0,1,2) AND probs!='null' ORDER BY s DESC LIMIT 2000",(h,cut,t)).fetchall();hits=[]
            for r in rows:
                p=json.loads(r['probs']);
                if isinstance(p,list) and len(p)==3 and p.count(max(p))==1:hits.append(int(p.index(max(p))==r['y']))
            forecasts.append(dict(h=h,n=len(hits),accuracy=avg(hits)))
        out=dict(at=t,days=30,minimum=PERF1220_MIN,limit=PERF1220_LIMIT,groups=groups,forecasts=forecasts,error='')
    except Exception as ex:
        out=dict(at=t,days=30,minimum=PERF1220_MIN,limit=PERF1220_LIMIT,groups=groups,forecasts=[],error=type(ex).__name__+' · '+str(ex)[:160])
    e.perf1220_cache=out;return out


# V13: prospective shadow competition. No changes to legacy trades/models or orders.
FUSION_BLOCK_MS=6*3600000
FUSION_MIN_BLOCKS=3

class Fusion13:
    def __init__(self,e):
        self.e=e;self.db=e.db;self.last=0;self.cache={};self.error='';self.started=now();self.quality_slot=None;self.repair_at=0
        self.db.executescript('''CREATE TABLE IF NOT EXISTS fusion1300(s INTEGER,tf INTEGER,side INTEGER,strategy TEXT,tier TEXT,regime TEXT,created INTEGER,start INTEGER,lim REAL,tp REAL,sl REAL,features TEXT,forecast TEXT,qualified INTEGER,early INTEGER,mid INTEGER,early_at INTEGER,mid_at INTEGER,PRIMARY KEY(tf,s));
CREATE INDEX IF NOT EXISTS fusion1300_created ON fusion1300(created);
CREATE TABLE IF NOT EXISTS fusion1300_skip(tf INTEGER,s INTEGER,reason TEXT,PRIMARY KEY(tf,s));
CREATE TABLE IF NOT EXISTS shadow1300(s INTEGER,tf INTEGER,side INTEGER,strategy TEXT,tier TEXT,regime TEXT,created INTEGER,start INTEGER,lim REAL,tp REAL,sl REAL,forecast TEXT,early INTEGER,mid INTEGER,early_at INTEGER,mid_at INTEGER,PRIMARY KEY(s,tf,strategy,side));
CREATE INDEX IF NOT EXISTS shadow1300_created ON shadow1300(created);
CREATE TABLE IF NOT EXISTS quality1300(s INTEGER PRIMARY KEY,ok INTEGER,total INTEGER,details TEXT);''');self.db.commit()
    def quality(self,t):
        # Finalized minute slots, not just rows which happened to be saved.
        end=bucket(t-300000,1);start=end-30*60000
        rows=dict(self.db.execute('SELECT s,status FROM tape1100 WHERE s>=? AND s<?',(start,end)));counts=defaultdict(int)
        for s in range(start,end,60000):counts[rows.get(s,'missing')]+=1
        ok=counts['ok']+counts['anchored_open'];counts=dict(counts)
        coverage={}
        for tf in (1,3,5):
            b=bucket(t-16000,tf);rr=self.db.execute('SELECT status FROM flow1210_effective WHERE tf=? AND s>=? AND s<?',(tf,b-4*tf*60000,b)).fetchall();coverage[str(tf)]=sum(x[0] in ('ok','anchored_open','legacy_volume') for x in rr)
        disk=self.e.execution11.disk_mode;connected=bool(self.e.connected and self.e.ack and 0<=t-self.e.last<30000)
        ready=ok>=27 and connected and disk=='normal' and not self.e.execution11.cost_changed
        return dict(ok=ok,total=30,rate=ok/30,counts=counts,coverage=coverage,disk=disk,connected=connected,ready=ready,action='자동 복구 경로 사용 · 검증 대기' if not ready else '정상 관측',backup=self.e.execution11.links['backup'] is not None)
    def history(self,t,shadow=False):
        table='shadow1300' if shadow else 'fusion1300'
        rows=self.db.execute(f"SELECT f.*,l.vstatus,l.vnet,l.ventry,l.vfill,l.available FROM {table} f JOIN live1212 l USING(s,tf,strategy,side) WHERE f.created<? AND f.created>=? ORDER BY f.created DESC, f.tf, f.strategy LIMIT 2400",(t,t-30*86400000)).fetchall()
        # Across overlapping signals, one per 5-minute slot and timeframe; choice is chronological, never outcome-based.
        out=[];seen=set()
        for rr in reversed(rows):
            r=dict(rr);k=(r['tf'],r['created']//300000,r['tier'],r['strategy']) if shadow else (r['tf'],r['created']//300000)
            if k in seen:continue
            seen.add(k)
            if r['early_at'] is None or r['early_at']>=t:r['early']=None
            if r['mid_at'] is None or r['mid_at']>=t:r['mid']=None
            if not (r['available'] is not None and r['available']<t and r['ventry'] is not None and r['vfill'] is not None and r['vfill']>r['created'] and r['vnet'] is not None and r['vstatus'] in ('TP','SL','timeout')):r['vnet']=None
            r['f']=json.loads(r['forecast']);out.append(r)
        return out
    @staticmethod
    def labels(r,k):
        if k in ('early','mid'):return r[k] if r[k] in (0,1) else None
        return int(r['vstatus']=='TP') if r['vnet'] is not None else None
    @staticmethod
    def fit(rows,k,prior=None):
        a=[v for r in rows if (v:=Fusion13.labels(r,k)) is not None];n=len(a)
        return ((sum(a)+(2 if prior is None else 4*prior))/(n+(4 if prior is None else 4)) if n>=20 else None,n)
    def duel(self,rows):
        out={}
        for k in ('early','mid','tp'):
            a=[]
            for r in rows:
                y=self.labels(r,k);b=r['f'].get('base',{}).get(k);c=r['f'].get('challenger',{}).get(k)
                if y is not None and b is not None and c is not None:a.append((r['created'],(b-y)**2,(c-y)**2))
            n=len(a);days=len({x[0]//86400000 for x in a});blocks=len({x[0]//FUSION_BLOCK_MS for x in a});base=avg([x[1] for x in a]);challenger=avg([x[2] for x in a]);recent=a[-max(20,n//3):];recent_b=avg([x[1] for x in recent]);recent_c=avg([x[2] for x in recent]);promoted=bool(n>=100 and blocks>=FUSION_MIN_BLOCKS and challenger+0.005<base and recent_c<=recent_b)
            out[k]=dict(n=n,days=days,blocks=blocks,base=base,challenger=challenger,promoted=promoted)
        return out
    def forecast(self,r,m,history,shadows=None):
        pool=[x for x in history if x['tf']==r['tf'] and x['tier']==r['tier']]
        source=pool if shadows is None else [x for x in shadows if x['tf']==r['tf'] and x['tier']==r['tier']]
        local=[x for x in source if x['regime']==m['regime'] and x['strategy']==r['strategy']];duel=self.duel(pool);base={};challenger={};p={};ns={};chosen={}
        trend_follow=r['strategy']=='trend_follow'
        if trend_follow:local=[x for x in local if x['side']==r['side']]
        for k in ('early','mid','tp'):
            b,bn=self.fit(pool,k);c,cn=self.fit(local,k,b);base[k]=b;challenger[k]=c;use=duel[k]['promoted'] and c is not None
            p[k]=c if use else None if trend_follow else b
            ns[k]=cn if use or trend_follow else bn
            chosen[k]='challenger' if use else 'pending' if trend_follow else 'base'
        # Conservative net estimates use only a single matched, filled cohort.
        values=[x['vnet'] for x in local if x['vnet'] is not None];n=len(values);days=len({x['created']//86400000 for x in local if x['vnet'] is not None});loss=[v for v in values if v<0];gain=sum(v for v in values if v>0);net=avg(values);blocks=defaultdict(list)
        for x in local:
            if x['vnet'] is not None:blocks[x['created']//FUSION_BLOCK_MS].append(x['vnet'])
        d=[avg(v) for v in blocks.values()];mu=avg(d);lower=mu-2*math.sqrt(sum((v-mu)**2 for v in d)/(len(d)-1)/len(d)) if len(d)>=FUSION_MIN_BLOCKS else None
        pf=gain/-sum(loss) if loss else None
        return dict(p=p,n=ns,base=base,challenger=challenger,chosen=chosen,duel=duel,net=net if n>=20 else None,loss=avg(loss) if n>=20 and len(loss)>=5 else None,net_n=n,days=days,blocks=len(d),pf=pf,lower=lower,win=avg([int(v>0) for v in values]) if n else None,local_ready=bool(n>=40 and lower is not None and lower>0 and pf is not None and pf>=1.3))
    def evidence(self,r,m):
        side=r['side'];tf=r['tf'];ref=m.get('ref');atr=m.get('atr');levels=m.get('above' if side==1 else 'below',[]);other=m.get('below' if side==1 else 'above',[])
        def align(x):return None if x is None else max(0.,min(1.,.5+.5*side*x))
        structure=align(m.get('trend'));flow=align(clip(m['cvd']*3)) if m.get('flow_n',0)==4 and m.get('cvd') is not None else None
        liquidity=None
        if ref and atr and levels and other:liquidity=abs(other[0]-ref)/(abs(levels[0]-ref)+abs(other[0]-ref)) if levels[0]!=other[0] else None
        trends=[]
        for h in (5,15,60,240):
            if h<=tf:continue
            a=structure_fn13(self.e.contiguous(h,r['s']+tf*60000,80))
            if a is not None:trends.append(a)
        regime=align({'up':1,'down':-1,'range':0,'volatile':0,'transition':0}.get(m['regime']))
        return dict(structure=structure,flow=flow,liquidity=liquidity,higher=align(avg(trends)),regime=regime)
    def settle(self,t):
        # Each shadow plan gets its own outcome. The selected stream is evaluated separately.
        for table in ('fusion1300','shadow1300'):
            for rr in self.db.execute(f'SELECT * FROM {table} WHERE early_at IS NULL OR mid_at IS NULL ORDER BY created LIMIT 300').fetchall():
                r=dict(rr);step=r['tf']*60000
                for h,k in ((1,'early'),(3,'mid')):
                    if r[k+'_at'] is not None or t<r['start']+h*step+16000:continue
                    b=self.db.execute('SELECT s,o,c FROM candles WHERE tf=? AND s>=? AND s<? ORDER BY s',(r['tf'],r['start'],r['start']+h*step)).fetchall()
                    good=len(b)==h and all(x['s']==r['start']+i*step for i,x in enumerate(b)) and b[0]['o']>0
                    if not good and t<r['start']+h*step+600000:continue
                    y=int(r['side']*(b[-1]['c']/b[0]['o']-1)>0) if good else -1
                    self.db.execute(f'UPDATE {table} SET {k}=?,{k}_at=? WHERE tf=? AND s=? AND strategy=? AND side=?',(y,t,r['tf'],r['s'],r['strategy'],r['side']))
    def track_quality(self,t,q):
        slot=bucket(t,1)
        if self.quality_slot==slot:return
        self.quality_slot=slot
        self.db.execute('INSERT OR IGNORE INTO quality1300 VALUES(?,?,?,?)',(slot,q['ok'],q['total'],json.dumps(q)))
        # Only confirmed-price repair. Never turn missing tick data into valid tape.
        if t-self.repair_at>=300000 and self.e.execution11.disk_mode=='normal':
            end=bucket(t-16000,1);n=self.db.execute('SELECT count(*) FROM candles WHERE tf=1 AND s>=? AND s<?',(end-30*60000,end)).fetchone()[0]
            if n<30:
                self.repair_at=t;self.e.fast_repair922(t,force=True)
    def tick(self,t):
        if self.last and t-self.last<3000:return
        self.last=t
        if self.e.execution11.disk_mode!='normal':return
        self.settle(t);q=self.quality(t);self.track_quality(t,q)
        rows=[dict(x) for x in self.db.execute('''SELECT l.* FROM live1212 l WHERE created>=? AND created<=? AND NOT EXISTS(SELECT 1 FROM fusion1300 f WHERE f.tf=l.tf AND f.s=l.s) AND NOT EXISTS(SELECT 1 FROM fusion1300_skip f WHERE f.tf=l.tf AND f.s=l.s) ORDER BY tf,s,strategy''',(max(self.started,t-30000),t))];groups=defaultdict(list)
        for r in rows:groups[(r['tf'],r['s'])].append(r)
        history=self.history(t) if groups else [];shadows=self.history(t,True) if groups else []
        market_inputs = market_flow42(self.e,t) if groups else None
        decisions = {}
        for (tf,s),group in groups.items():
            # Wait briefly for all strategies emitted in the same scan, before predicting.
            if t-max(r['created'] for r in group)<1000:continue
            group=[r for r in group if r['status']=='waiting' and r['fill_ms'] is None]
            if not group:
                self.db.execute('INSERT OR IGNORE INTO fusion1300_skip VALUES(?,?,?)',(tf,s,'already_observed'));continue
            m=market930(self.e.contiguous(tf,s+tf*60000,100),tf)
            if m['regime']=='unknown':continue
            options=[];seen=set()
            for r in group:
                key=(r['side'],r['tier'],r['lim'],r['tp'],r['sl'])
                # 추세 추종의 검증 표본은 같은 주문 계획이 나와도 전략별로 기록한다.
                if r['strategy']!='trend_follow':
                    if key in seen:continue
                    seen.add(key)
                f=self.forecast(r,m,history,shadows);options.append((r,f))
                self.db.execute('INSERT OR IGNORE INTO shadow1300(s,tf,side,strategy,tier,regime,created,start,lim,tp,sl,forecast) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',(s,tf,r['side'],r['strategy'],r['tier'],m['regime'],t,bucket(t,tf)+tf*60000,r['lim'],r['tp'],r['sl'],json.dumps(f,allow_nan=False)))
            if tf not in decisions:
                decisions[tf] = self.e.terminal20.direction_consensus42(tf,t,market_inputs)
            decision = decisions[tf]
            options = [(r,f) for r,f in options if r['side']==decision['side']]
            if not options:
                reason = ' · '.join(decision['reasons']) or '합의 방향과 일치하는 전략 없음'
                self.db.execute('INSERT OR IGNORE INTO fusion1300_skip VALUES(?,?,?)',(tf,s,reason))
                continue
            # Only independently promoted TP challengers can alter the default deterministic choice.
            r,f=max(options,key=lambda x:(bool(x[1]['duel']['tp']['promoted'] and x[1]['local_ready']), x[1]['net'] if x[1]['duel']['tp']['promoted'] and x[1]['local_ready'] and x[1]['net'] is not None else -1, x[0]['tier']=='flow',-group.index(x[0])))
            evidence=self.evidence(r,m);evidence['consensus42']=decision
            qualified=bool(q['ready'] and (r['tier']!='flow' or q['coverage'].get(str(tf),0)==4)
                           and f['local_ready'] and f['duel']['tp']['promoted']
                           and f['chosen']['tp']=='challenger' and f['p']['tp'] is not None
                           and f['p']['tp']>=.55)
            start=bucket(t,tf)+tf*60000
            self.db.execute('INSERT OR IGNORE INTO fusion1300(s,tf,side,strategy,tier,regime,created,start,lim,tp,sl,features,forecast,qualified) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(s,tf,r['side'],r['strategy'],r['tier'],m['regime'],t,start,r['lim'],r['tp'],r['sl'],json.dumps(evidence),json.dumps(f,allow_nan=False),int(qualified)))
            current = final_signals42(self.db,t,{str(tf):decision},q['ready'])[str(tf)] if qualified else {}
            if self.e.telegram and current.get('created')==t and current.get('strategy')==r['strategy']:
                fmt=lambda v:'표본 부족' if v is None else f'{v:.1%}'
                self.e.queue(f'V13 통합 AI | {"검증 후보" if qualified else "연구 후보"} | {"LONG" if r["side"]==1 else "SHORT"}\nBTCUSDT · {tf}분 · {STRATEGIES915.get(r["strategy"],r["strategy"])}\n{alert_time(s,tf)}\n\n'+alert_prices(r['lim'],r['tp'],r['sl'])+f'\n초반 방향 {fmt(f["p"]["early"])} · 중반 {fmt(f["p"]["mid"])}\nTP 도달 {fmt(f["p"]["tp"])} (모의체결 조건부)\n예상 순수익 {fmt(f["net"])} · 손실 시 평균 {fmt(f["loss"])}\n검증 체결 {f["net_n"]}건 · 모의 연구 · 자동 주문 없음\n신호 ID {operations.signal_id("final",s,tf,r["side"],r["strategy"])}')
        self.db.commit();self.error=''
    def state(self,t):
        if self.cache and 0<=t-self.cache['at']<30000:return self.cache
        history=self.history(t);shadows=self.history(t,True);latest={};boards=[]
        for tf in (1,3,5):
            row=self.db.execute('SELECT * FROM fusion1300 WHERE tf=? ORDER BY created DESC LIMIT 1',(tf,)).fetchone()
            if row:
                a=dict(row);a['features']=json.loads(a['features']);a['forecast']=json.loads(a['forecast']);latest[str(tf)]=a
            for tier in ('price','flow'):
                pool=[r for r in shadows if r['tf']==tf and r['tier']==tier];duel=self.duel([r for r in history if r['tf']==tf and r['tier']==tier])
                groups=defaultdict(list)
                for r in pool:
                    groups[(r['strategy'],r['regime'],r['side'] if r['strategy']=='trend_follow' else 0)].append(r)
                for (strategy,regime,side),g in sorted(groups.items()):
                    v=[r['vnet'] for r in g if r['vnet'] is not None];boards.append(dict(tf=tf,tier=tier,strategy=STRATEGIES915.get(strategy,strategy),regime=regime,side=side,n=len(v),win=avg([int(x>0) for x in v]),net=avg(v),early=avg([r['early'] for r in g if r['early'] in (0,1)]),mid=avg([r['mid'] for r in g if r['mid'] in (0,1)]),promoted=duel['tp']['promoted']))
        self.cache=dict(at=t,latest=latest,quality=self.quality(t),board=boards,counts=dict(total=self.db.execute('SELECT count(*) FROM fusion1300').fetchone()[0],shadow=self.db.execute('SELECT count(*) FROM shadow1300').fetchone()[0],qualified=self.db.execute('SELECT count(*) FROM fusion1300 WHERE qualified=1').fetchone()[0],conflicts=self.db.execute("SELECT count(*) FROM fusion1300_skip WHERE reason='direction_conflict'").fetchone()[0],skipped=dict(self.db.execute('SELECT reason,count(*) FROM fusion1300_skip GROUP BY reason'))),error=self.error);return self.cache

def structure_fn13(rows):
    a=structure(rows) if len(rows)>=30 else None
    return a.get('trend') if a else None


# V13.1 independent macro event study. No trading decisions or synthetic releases.
from zoneinfo import ZoneInfo
import hashlib
MACRO_H=(1,3,5,15,30,60)
MACRO_ICS={'BLS':'https://www.bls.gov/schedule/news_release/bls.ics','BEA':'https://www.bea.gov/news/schedule/ics/online-calendar-subscription.ics'}
MACRO_LABEL={'nfp':'미국 고용 (NFP)','cpi':'소비자물가 (CPI)','ppi':'생산자물가 (PPI)','pce':'개인소비지출 물가 (PCE)','gdp':'GDP 성장률','unemployment':'실업률','claims':'신규 실업수당 청구','fomc':'FOMC 금리 결정','ism':'ISM PMI','fed':'연준 의장 발언'}
def macro_kind(name):
    x=name.lower()
    for k,p in [('nfp',r'non.?farm payroll|employment situation'),('unemployment',r'^unemployment rate'),('claims',r'initial jobless claims'),('cpi',r'consumer price index|\b(?:core )?inflation rate|\bcpi\b'),('ppi',r'producer price|\bppi\b'),('pce',r'\bpce\b|personal income and outlays'),('gdp',r'\bgdp\b|gross domestic product'),('fomc',r'fed interest rate decision|fomc (?:meeting|rate decision|statement)|federal funds rate decision'),('ism',r'ism.*pmi'),('fed',r'fed chair.*(?:speech|speaks|testimony)|fed.*chairman.*speech')]:
        if re.search(p,x):return k
    return None
def macro_time(x):
    d=datetime.datetime.fromisoformat(str(x).replace('Z','+00:00'))
    if d.tzinfo is None:d=d.replace(tzinfo=datetime.timezone.utc)
    return int(d.timestamp()*1000)
def macro_number(x):
    if x is None or isinstance(x,bool):return None
    m=re.fullmatch(r'([+-]?(?:\d+(?:\.\d*)?|\.\d+))\s*([KMBT%]?)',str(x).strip().replace(',','').replace('−','-'),re.I)
    if not m:return None
    v=float(m[1])*{'':1,'%':1,'K':1e3,'M':1e6,'B':1e9,'T':1e12}[m[2].upper()]
    return v if math.isfinite(v) else None
def macro_ics(raw,source):
    raw=re.sub(r'\r?\n[ \t]','',raw);out=[]
    if 'BEGIN:VCALENDAR' not in raw or 'END:VCALENDAR' not in raw:raise ValueError('ICS')
    for event in re.findall(r'BEGIN:VEVENT\s*(.*?)END:VEVENT',raw,re.S):
        d={}
        for line in event.splitlines():
            if ':' in line:
                key,val=line.split(':',1);d[key.split(';')[0]]=(key,val)
        if d.get('STATUS',('', ''))[1].upper() in ('CANCELLED','TENTATIVE'):continue
        name=d.get('SUMMARY',('',''))[1].replace('\\,',',').replace('\\;',';').replace('\\n',' ');kind=macro_kind(name)
        if not kind or 'DTSTART' not in d:continue
        if source=='BEA' and not re.match(r'^(Gross Domestic Product,|Personal Income and Outlays,)',name,re.I):continue
        key,value=d['DTSTART'];m=re.fullmatch(r'(\d{8}T\d{6})(Z?)',value)
        if not m:continue
        tz=re.search(r'TZID="?([^;"]+)',key)
        try:
            zone=datetime.timezone.utc if m[2] else ZoneInfo(tz[1] if tz else 'America/New_York')
            dt=datetime.datetime.strptime(m[1],'%Y%m%dT%H%M%S').replace(tzinfo=zone);ts=int(dt.timestamp()*1000)
        except (ValueError,KeyError):continue
        uid=d.get('UID',('',name))[1];ident=source+':'+hashlib.sha256((uid+'|'+name).encode()).hexdigest()[:32]
        out.append(dict(id=ident,source=source,kind=kind,name=name[:180],series=source+':'+kind+(':'+next((x for x in ('advance','second','third') if x+' estimate' in name.lower()),'other') if kind=='gdp' else ''),ts=ts,forecast=None,previous=None,actual=None))
    return out
def macro_te(payload):
    if not isinstance(payload,list) or (payload and not isinstance(payload[0],dict)):raise ValueError('calendar payload')
    out=[]
    for r in payload:
        if not isinstance(r,dict) or str(r.get('Country','')).lower()!='united states':continue
        name=str(r.get('Event',''));kind=macro_kind(name)
        if not kind or str(r.get('DateSpan'))!='0':continue
        try:ts=macro_time(r['Date']);ident=str(r.get('CalendarId') or r['CalendarID'])
        except (ValueError,KeyError,TypeError,OverflowError):continue
        if not ident or ident=='None' or len(ident)>100:continue
        # Exact event name, not a mixture of YoY/MoM, core/headline or GDP revisions.
        series='TE:'+re.sub(r'\s+',' ',name.strip().lower())
        out.append(dict(id='TE:'+ident,source='TE',kind=kind,name=name[:180],series=series[:220],ts=ts,forecast=str(r.get('Forecast') if r.get('Forecast') is not None else '')[:60] or None,previous=str(r.get('Previous') if r.get('Previous') is not None else '')[:60] or None,actual=str(r.get('Actual') if r.get('Actual') is not None else '')[:60] or None))
    return out
def macro_fed(raw,year,month):
    # Only explicitly timed entries from the Federal Reserve monthly calendar.
    out=[]
    for m in re.finditer(r'<h4\b[^>]*>(.*?)</h4>(.*?)(?=<h4\b|\Z)',raw,re.I|re.S):
        text=lambda x:html.unescape(re.sub(r'<[^>]+>',' ',x))
        head=text(m[1]);d=re.search(r'\b(\d{1,2})\s*/\s*(\d{1,2})\b',head)
        if not d or int(d[1])!=month:continue
        body=text(m[2]);times=list(re.finditer(r'\b(\d{1,2}):(\d{2})\s*([ap])\.?\s*m\.?',body,re.I))
        for i,a in enumerate(times):
            segment=body[a.end():times[i+1].start() if i+1<len(times) else len(body)]
            name=None;kind=None
            if re.search(r'\bFOMC\s+Meeting\b',segment,re.I) and not re.search(r'approximate|tentative',segment,re.I):name='FOMC Meeting';kind='fomc'
            elif re.search(r'(?:Speech|Testimony|Discussion)\s*[-–—]\s*Chair(?:man|woman)?\b',segment,re.I):name='Fed Chair speech / testimony';kind='fed'
            if not kind:continue
            hour=int(a[1])%12+(12 if a[3].lower()=='p' else 0)
            try:ts=int(datetime.datetime(year,month,int(d[2]),hour,int(a[2]),tzinfo=ZoneInfo('America/New_York')).timestamp()*1000)
            except ValueError:continue
            out.append(dict(id=f'FED:{kind}:{ts}',source='FED',kind=kind,name=name,series='FED:'+kind,ts=ts,forecast=None,previous=None,actual=None))
    return out

class Macro131:
    def __init__(self,e,path):
        self.e=e;self.path=Path(path).parent/'macro131.sqlite3';self.db=sqlite3.connect(self.path);self.db.row_factory=sqlite3.Row
        self.db.executescript('''PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS event(id TEXT PRIMARY KEY,source TEXT,kind TEXT,name TEXT,series TEXT,ts INTEGER,seen INTEGER,active INTEGER,forecast TEXT,previous TEXT,actual TEXT,actual_at INTEGER,pre_at INTEGER,pre_forecast TEXT,pre_previous TEXT,first_actual TEXT,surprise TEXT,context TEXT);
CREATE INDEX IF NOT EXISTS macro_time ON event(ts); CREATE TABLE IF NOT EXISTS reaction(id TEXT,h INTEGER,ret REAL,span REAL,at INTEGER,PRIMARY KEY(id,h)); CREATE TABLE IF NOT EXISTS notice(id TEXT,ts INTEGER,stage TEXT,PRIMARY KEY(id,ts,stage)); CREATE TABLE IF NOT EXISTS source(name TEXT PRIMARY KEY,ok INTEGER,at INTEGER,error TEXT);''')
        self.key=os.getenv('TE_API_KEY','').strip();self.enabled=os.getenv('SMC_MACRO','1')=='1';self.error='';self.due={};self.cache={};self.last_state=0
    def status(self,source,t,error=''):
        old=self.db.execute('SELECT ok FROM source WHERE name=?',(source,)).fetchone();self.db.execute('INSERT OR REPLACE INTO source VALUES(?,?,?,?)',(source,t if not error else (old[0] if old else 0),t,error));self.db.commit();self.last_state=0
    def ingest(self,source,events,t,lo,hi):
        if not events:raise ValueError('no supported events')
        ids=set()
        for v in events:
            ts=v['ts'];ident=v['id']
            if not lo<=ts<=hi:continue
            ids.add(ident);old=self.db.execute('SELECT * FROM event WHERE id=?',(ident,)).fetchone()
            if old and old['ts']!=ts:
                # A rescheduled event must not inherit a prior release snapshot or reaction.
                self.db.execute('UPDATE event SET active=0 WHERE id=?',(ident,));ident=ident+':'+str(ts);ids.add(ident);old=self.db.execute('SELECT * FROM event WHERE id=?',(ident,)).fetchone()
            pre_at=old['pre_at'] if old else None;pre=old['pre_forecast'] if old else None;prev=old['pre_previous'] if old else None;actual_at=old['actual_at'] if old else None;first=old['first_actual'] if old else None;surprise=old['surprise'] if old else None;ctx=old['context'] if old else None
            if t<ts and not v['actual']:
                pre_at=t;pre=v['forecast'];prev=v['previous']
                # Snapshot only prior closed market data; no future context.
                if ts-t<=600000:
                    m=market930(self.e.contiguous(3,t,100),3);ctx=json.dumps(dict(regime=m.get('regime'),cvd=m.get('cvd'),trend=m.get('trend')),allow_nan=False)
            if t>=ts and v['actual'] and first is None and t-ts<=900000:
                first=v['actual'];actual_at=t;a,b=macro_number(first),macro_number(pre)
                if pre_at is not None and pre_at<ts and ts-pre_at<=86400000 and a is not None and b is not None and ('%' in first)==('%' in pre):
                    surprise='above' if a>b else 'below' if a<b else 'equal'
            self.db.execute('INSERT OR REPLACE INTO event VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(ident,source,v['kind'],v['name'],v['series'],ts,t,1,v['forecast'],v['previous'],v['actual'],actual_at,pre_at,pre,prev,first,surprise,ctx))
        # Remove vanished FUTURE rows only on successful source refresh. Keep history.
        for r in self.db.execute('SELECT id FROM event WHERE source=? AND ts>? AND ts<=? AND active=1',(source,max(t,lo),hi)).fetchall():
            if r[0] not in ids:self.db.execute('UPDATE event SET active=0 WHERE id=?',(r[0],))
        self.db.commit();self.status(source,t)
    def fresh(self,r,t):
        q=self.db.execute('SELECT ok FROM source WHERE name=?',(r['source'],)).fetchone()
        return bool(q and 0<=t-q[0]<=(1800000 if r['source']=='TE' else 12*3600000))
    def events(self,t):
        rows=[dict(r) for r in self.db.execute('SELECT * FROM event WHERE active=1 AND ts BETWEEN ? AND ? ORDER BY ts,id',(t-3600000,t+14*86400000))]
        te={(r['kind'],r['ts']) for r in rows if r['source']=='TE' and self.fresh(r,t)}
        return [r for r in rows if (r['source']=='TE' and (self.fresh(r,t) or r['ts']<=t)) or (r['source']!='TE' and (r['kind'],r['ts']) not in te)]
    def stats(self,r,t):
        result={}
        for group in ('all','above','equal','below'):
            out={}
            for h in MACRO_H:
                rows=self.db.execute('SELECT e.ts,r.ret,r.span FROM reaction r JOIN event e ON e.id=r.id WHERE e.series=? AND e.ts<? AND r.at<? AND r.h=? AND (?=\'all\' OR e.surprise=?) ORDER BY e.ts DESC LIMIT 120',(r['series'],r['ts'],t,h,group,group)).fetchall();unique={x['ts']:x for x in rows};v=list(unique.values());n=len(v);up=sum(x['ret']>0 for x in v);down=sum(x['ret']<0 for x in v)
                out[str(h)]=dict(n=n,up=up/n if n>=20 else None,down=down/n if n>=20 else None,mean=avg([x['ret'] for x in v]) if n>=20 else None,span=avg([x['span'] for x in v]) if n>=20 else None)
            result[group]=out
        return result
    def settle(self,t):
        # Observe only fully closed, consecutive one-minute bars from the actual release minute.
        for r in self.db.execute('SELECT * FROM event WHERE active=1 AND pre_at<ts AND ts BETWEEN ? AND ? ORDER BY ts DESC LIMIT 300',(t-14*86400000,t-76000)).fetchall():
            s=r['ts'];ident=r['id']
            if s%60000:continue
            done={x[0] for x in self.db.execute('SELECT h FROM reaction WHERE id=?',(ident,))}
            for h in MACRO_H:
                if h in done or t<s+h*60000+16000:continue
                rows=self.e.db.execute('SELECT s,o,h,l,c FROM candles WHERE tf=1 AND s BETWEEN ? AND ? ORDER BY s',(s-60000,s+(h-1)*60000)).fetchall()
                if len(rows)!=h+1 or any(x['s']!=s+(i-1)*60000 for i,x in enumerate(rows)):continue
                base=rows[0]['c'];after=rows[1:]
                if not base or base<=0:continue
                ret=after[-1]['c']/base-1;span=(max([base]+[x['h'] for x in after])-min([base]+[x['l'] for x in after]))/base
                self.db.execute('INSERT OR IGNORE INTO reaction VALUES(?,?,?,?,?)',(ident,h,ret,span,t))
        self.db.commit()
    def tick(self,t):
        self.settle(t)
        self.last_state=0
    def risk(self,t):
        if not self.enabled:return None
        r=next((r for r in self.events(t) if abs(r['ts']-t)<=600000 and self.fresh(r,t)),None)
        return MACRO_LABEL[r['kind']] if r else None
    def state(self,t):
        if t-self.last_state<3000:return self.cache
        ev=self.events(t);future=[r for r in ev if r['ts']>t and self.fresh(r,t)];recent=[r for r in ev if r['ts']<=t];focus=min(future,key=lambda x:x['ts'],default=None)
        recent.sort(key=lambda x:x['ts'],reverse=True)
        if recent and t-recent[0]['ts']<=600000 and (not focus or focus['ts']-t>600000):focus=recent[0]
        def clean(r):
            return dict(id=r['id'],kind=r['kind'],label=MACRO_LABEL[r['kind']],name=r['name'],source=r['source'],ts=r['ts'],fresh=self.fresh(r,t),forecast=r['pre_forecast'] if r['ts']<=t else r['forecast'],previous=r['pre_previous'] if r['ts']<=t else r['previous'],actual=r['first_actual'] or r['actual'],late_actual=bool(r['actual'] and not r['first_actual']),surprise=r['surprise'],context=json.loads(r['context']) if r['context'] else None)
        f=clean(focus) if focus else None
        if f:f['stats']=self.stats(focus,t);f['reaction']={str(x['h']):dict(ret=x['ret'],span=x['span']) for x in self.db.execute('SELECT * FROM reaction WHERE id=?',(focus['id'],))};f['coevents']=sum(x['ts']==focus['ts'] and x['id']!=focus['id'] for x in ev)
        self.cache=dict(at=t,enabled=self.enabled,configured=bool(self.key),focus=f,upcoming=[clean(r) for r in future[:12]],recent=[dict(clean(r),reaction={str(x['h']):dict(ret=x['ret'],span=x['span']) for x in self.db.execute('SELECT * FROM reaction WHERE id=?',(r['id'],))}) for r in recent[:8]],sources=[dict(r) for r in self.db.execute('SELECT * FROM source')],samples=self.db.execute('SELECT count(DISTINCT id) FROM reaction').fetchone()[0],error=self.error);self.last_state=t;return self.cache
async def macro_loop131(e):
    m=e.macro131
    if not m.enabled:return
    async with ClientSession(timeout=ClientTimeout(total=18),headers={'User-Agent':'SmartMoney macro research/1.0 (economic release calendar)'}) as sess:
        async def fetch(source,url,parser,lo,hi,interval,params=None):
            t=now()
            if t<m.due.get(source,0):return
            try:
                async with sess.get(url,params=params) as res:
                    if res.status!=200:raise RuntimeError('HTTP '+str(res.status))
                    raw=await res.content.read(5000001)
                    # read() may return a partial chunk; collect to a strict limit.
                    while not res.content.at_eof() and len(raw)<=5000000:raw+=await res.content.read(5000001-len(raw))
                    if len(raw)>5000000:raise ValueError('size limit')
                rows=parser(raw.decode('utf-8-sig'));m.ingest(source,rows,now(),lo,hi);m.due[source]=now()+interval
            except asyncio.CancelledError:raise
            except Exception as ex:m.db.rollback();m.status(source,now(),str(ex) if isinstance(ex,RuntimeError) and re.fullmatch(r'HTTP \d+',str(ex)) else type(ex).__name__);m.due[source]=now()+max(interval,300000)
        while True:
            try:
                t=now()
                if e.execution11.writable(t) and space10(m.path):
                    d=datetime.datetime.fromtimestamp(t/1000,datetime.timezone.utc).date();lo=t-2*86400000;hi=t+32*86400000
                    if m.key:
                        near=any(abs(r['ts']-t)<=600000 for r in m.events(t) if r['source']=='TE');start=(d-datetime.timedelta(days=2)).isoformat();end=(d+datetime.timedelta(days=32)).isoformat()
                        if near and 30000<m.due.get('TE',0)-t<=300000 and not m.db.execute("SELECT 1 FROM source WHERE name='TE' AND error<>''").fetchone():m.due['TE']=t+30000
                        await fetch('TE',f'https://api.tradingeconomics.com/calendar/country/united%20states/{start}/{end}',lambda x:macro_te(json.loads(x)),lo,hi,30000 if near else 300000,{'c':m.key,'f':'json'})
                    for source,url in MACRO_ICS.items():await fetch(source,url,lambda x,s=source:macro_ics(x,s),lo,hi,6*3600000)
                    et=datetime.datetime.fromtimestamp(t/1000,ZoneInfo('America/New_York'));start_month=et.replace(day=1,hour=0,minute=0,second=0,microsecond=0);end_month=(start_month+datetime.timedelta(days=32)).replace(day=1)
                    await fetch('FED','https://www.federalreserve.gov/newsevents/calendar.htm',lambda x:macro_fed(x,et.year,et.month),int(start_month.timestamp()*1000),int(end_month.timestamp()*1000)-1,6*3600000)
                    m.error=''
                else:m.error='저장 공간 보호 · 신규 수집 일시 중단'
            except asyncio.CancelledError:raise
            except Exception as ex:m.db.rollback();m.error=type(ex).__name__
            await asyncio.sleep(2)

async def macro_tick131(e):
    m=e.macro131
    if not m.enabled:return
    while True:
        try:
            if e.execution11.writable(now()) and space10(m.path):m.tick(now())
        except asyncio.CancelledError:raise
        except Exception as ex:m.db.rollback();m.error=type(ex).__name__
        await asyncio.sleep(5)

# V20 additive research: immutable pre-outcome forecasts, isolated paper policies, no exchange orders.
# 2026-12-06 UTC 이전 공식 역사 데이터에서 통과한 연구용 고정 모델.
HORIZON_RESEARCH42 = json.loads("{\"training_end\": 1796515200000, \"history_sha256\": \"0501294dcc13ca7ec00da0ba847f18599c94d1fe3776239c3e6eaea3dbd8a7c9\", \"models\": {\"1:15:price\": {\"w\": [-0.34635147260251054, 0.1467445623584691, -0.022509706136399837, -0.422520354684067, 0.09522300974559259, -0.06437518457150235, -0.03249102566420778], \"calibration\": null, \"n\": 1341, \"test\": 604, \"brier\": 0.24497256495620698, \"base\": 0.24762999439008768}, \"1:60:combined\": {\"w\": [-0.4320647282426671, -0.029795517919471413, 0.07603339400343752, -0.12020165300910274, -0.06228870030217205, -0.2777017668339643, 0.053161174968940884, 0.43828034507025315, -0.11375849556779309, -0.12028589142134623, 0.060279593294680134], \"calibration\": [null, null, 0.43373493975903615, null, null], \"n\": 334, \"test\": 151, \"brier\": 0.23761430002131348, \"base\": 0.24194602334570117}}}")
V20_H=(5,15,30,60)
V20_TF=(1,3,5)
V20_M=60000
V20_MIN=30
V20_TRAIN_CAP=288
V20_LIVE_REFRESH=5*V20_M
V201_MIN=12
V201_BASE_MIN=8
V20_EXPERTS={'price':(0,1,2,3,4,5),'structure':(0,6,7,8,9),'combined':tuple(range(10)),'flow':tuple(range(14))}

def v20_contiguous(rows,step):
    return bool(rows) and all(b['s']==a['s']+step for a,b in zip(rows,rows[1:]))

def v20_features(rows,tf):
    if len(rows)<30 or not v20_contiguous(rows[-30:],tf*V20_M):return None
    z=rows[-30:];c=z[-1]['c'];atr=avg([max(b['h']-b['l'],abs(b['h']-a['c']),abs(b['l']-a['c'])) for a,b in zip(z[-15:],z[-14:])]);atr=max(atr,c*.00001)
    hi=max(r['h'] for r in z[:-1]);lo=min(r['l'] for r in z[:-1]);a=z[-1];rng=max(a['h']-a['l'],c*.00001)
    ps=pivots(z);tops=[p[2] for p in ps if p[1]==1];bottoms=[p[2] for p in ps if p[1]==-1]
    cv=[clip((c-z[-1-k]['c'])/atr/3) for k in (1,3,8,20)]
    vol=avg([r['v'] for r in z[:-1]]) or 1.;x=cv+[clip((a['v']/vol-1)/3),clip((a['c']-a['o'])/rng),clip(2*(c-lo)/max(hi-lo,atr)-1),clip((c-tops[-1])/atr/3) if tops else 0.,clip((c-bottoms[-1])/atr/3) if bottoms else 0.,clip(((tops[-1]-tops[-2] if len(tops)>1 else 0)+(bottoms[-1]-bottoms[-2] if len(bottoms)>1 else 0))/atr/4)]
    regime='up' if cv[3]>.55 else 'down' if cv[3]<-.55 else 'range'
    return x,atr,regime

def v20_prob(w,x,idx):return sigmoid(w[0]+sum(a*x[i] for a,i in zip(w[1:],idx)))

REVERSAL_HORIZON=3
REVERSAL_MIN_PROB=.60
REVERSAL_FEATURES=tuple(range(12))

def reversal_setup(rows,tf):
    if len(rows)<30:return None
    bar=rows[-1];prior=rows[-9:-1];span=bar['h']-bar['l']
    if span<=0:return None
    bottom=min(r['l'] for r in prior);top=max(r['h'] for r in prior)
    location=(bar['c']-bar['l'])/span
    if bar['l']<=bottom<bar['c'] and location>=.62:
        side=1;edge=bottom;wick=min(bar['o'],bar['c'])-bar['l']
    elif bar['h']>=top>bar['c'] and location<=.38:
        side=-1;edge=top;wick=bar['h']-max(bar['o'],bar['c'])
    else:return None
    f=v20_features(rows,tf)
    if not f:return None
    raw,atr,_=f
    if wick<.25*atr:return None
    x=[side*raw[i] for i in (0,1,2,3,5,6,9)]
    x.extend((raw[4],clip(wick/atr/2),clip(side*(bar['c']-edge)/atr),clip(span/atr/3),float(side)))
    return side,x,atr

def reversal_label(current,future,tf,side,atr):
    # 같은 봉에서 목표와 무효화 가격이 모두 닿으면 보수적으로 실패 처리한다.
    if len(future)!=REVERSAL_HORIZON or not v20_contiguous([current,*future],tf*V20_M):return None
    target=current['c']+side*atr
    favorable,adverse=('h','l') if side==1 else ('l','h')
    for bar in future:
        if side*(bar[adverse]-current[adverse])<=0:return 0
        if side*(bar[favorable]-target)>=0:return 1
    return 0

def reversal_model(bars,tf):
    # 신규 예측 시점보다 먼저 확정된 결과만 시간순 검증의 학습에 사용한다.
    samples=[];newer=None;step=tf*V20_M
    for i in range(len(bars)-REVERSAL_HORIZON-1,28,-1):
        start=bars[i]['s']+step+16000
        if newer is not None and start+REVERSAL_HORIZON*step>newer:continue
        setup=reversal_setup(bars[i-29:i+1],tf)
        if not setup:continue
        side,x,atr=setup
        label=reversal_label(bars[i],bars[i+1:i+1+REVERSAL_HORIZON],tf,side,atr)
        if label is None:continue
        samples.append((start,start+REVERSAL_HORIZON*step,x,label));newer=start
        if len(samples)>=V20_TRAIN_CAP:break
    return v20_train(samples,REVERSAL_FEATURES)

def v20_fit(data,idx):
    w=[0.]*(len(idx)+1)
    for epoch in range(5):
        for j,(_,_,x,y) in enumerate(data):
            err=y-v20_prob(w,x,idx);lr=.055/(1+.3*epoch);w[0]+=lr*err
            for k,i in enumerate(idx,1):w[k]+=lr*(err*x[i]-.015*w[k])
    return w

def v20_train(data,idx):
    # Two chronological holdouts; all training labels end before each test origin.
    data=sorted(data,key=lambda z:z[0])[-V20_TRAIN_CAP:];n=len(data)
    days=len({r[0]//86400000 for r in data});wins=sum(r[3] for r in data)
    prior=(wins+1)/(n+2) if n else None
    # Warm-up estimates are shrunk toward a smoothed historical prior; never qualify.
    early=dict(n=n,days=days,ready=False,prior=prior,reason='학습 표본 100건 미만',warmup=False)
    if n>=V201_MIN and min(wins,n-wins)>=3:
        early.update(warmup=True)
        if n<100:early['w']=v20_fit(data,idx)
    elif n>=V201_BASE_MIN:
        early.update(reason='방향별 표본 부족' if n>=V201_MIN else '초기 모델 표본 부족')
    if n<100:return early
    scores=[];folds=[];calibration=None;cal_test=None
    for a,b in ((.55,.77),(.77,1.0)):
        test=data[int(n*a):int(n*b)];train=[r for r in data[:int(n*a)] if r[1]<test[0][0]]
        if len(train)<40 or len(test)<20 or len({r[3] for r in train})<2 or len({r[3] for r in test})<2:continue
        w=v20_fit(train,idx);base=(sum(r[3] for r in train)+1)/(len(train)+2);pred=[(v20_prob(w,r[2],idx),r[3],base) for r in test]
        if a==.55:
            groups=[[z for z in pred if min(4,int(z[0]*5))==i] for i in range(5)]
            calibration=[(sum(z[1] for z in g)+10*((i+.5)/5))/(len(g)+10) if len(g)>=20 else None for i,g in enumerate(groups)]
        elif calibration:
            corrected=[(calibration[min(4,int(p*5))] if calibration[min(4,int(p*5))] is not None else p,y,b) for p,y,b in pred]
            raw=avg([(p-y)**2 for p,y,_ in pred]);adjusted=avg([(p-y)**2 for p,y,_ in corrected]);cal_test=dict(raw=raw,adjusted=adjusted)
            if adjusted+.002<raw:pred=corrected
            else:calibration=None
        scores+=pred
        folds.append(dict(train=len(train),test=len(test),brier=avg([(p-y)**2 for p,y,_ in pred]),base=avg([(b-y)**2 for _,y,b in pred])))
    if len(folds)!=2:
        if early['warmup']:early['w']=v20_fit(data,idx)
        return dict(early,reason='시간순 검증 부족',folds=folds)
    bs=avg([(p-y)**2 for p,y,_ in scores]);base=avg([(b-y)**2 for _,y,b in scores]);ready=bs+.002<base and all(f['brier']<=f['base']+.005 for f in folds)
    return dict(n=n,days=days,test=len(scores),brier=bs,base=base,folds=folds,calibration=calibration,cal_test=cal_test,ready=ready,w=v20_fit(data,idx),prior=prior,reason='시간순 비교 통과' if ready else '기준 모델 우위 미확인',warmup=not ready)

def v201_research(models,tf,h,x,ps,selected):
    if selected and selected in ps:return ps[selected],selected,'historical'
    for name in ('combined','price','structure'):
        if name in ps:return ps[name],name,'warmup'
    m=models.get(f'{tf}:{h}:combined',{})
    if m.get('n',0)>=V201_BASE_MIN and m.get('prior') is not None:
        # This is an unconditional frequency, not a feature-based market prediction.
        return (m['prior']*m['n']+.5*12)/(m['n']+12),'baseline','baseline'
    return None,None,'waiting'

def v201_live_pass(b):
    return bool(b.get('n',0)>=100 and b.get('brier') is not None and b.get('base') is not None and b['brier']+.002<b['base'] and not b.get('drift'))

def v201_macro_status(m,t):
    if not m.enabled:return '경제지표 연구 비활성'
    risk=m.risk(t)
    if risk:return risk+' · 발표 구간'
    # No future event or stale feed must never imply there is no risk.
    upcoming=[r for r in m.events(t) if r['ts']>t and m.fresh(r,t)]
    if not upcoming:return '위험 판단 불가 · 확인된 일정 없음'
    return '확인된 일정 중 ±10분 발표 없음 · 미확보 일정 가능'

def v20_aggregate(rows,tf):
    out=[];g=[];step=tf*V20_M
    for r in rows:
        s=bucket(r['s'],tf)
        if g and bucket(g[0]['s'],tf)!=s:g=[]
        g.append(r)
        if len(g)==tf:
            if g[0]['s']==s and v20_contiguous(g,V20_M):out.append(dict(s=s,o=g[0]['o'],h=max(x['h'] for x in g),l=min(x['l'] for x in g),c=g[-1]['c'],v=sum(x['v'] for x in g)))
            g=[]
    return out

def v20_load(path,hist,t):
    # History read only. Verified price cohorts only; current database wins identical keys.
    rows={};start=t-45*86400000
    for file,sql in ((hist,"SELECT s,o,h,l,c,v FROM h WHERE source IN ('rest10','live10','verified10') AND s>=? AND s+60000<=? ORDER BY s DESC LIMIT 65000"),(path,'SELECT s,o,h,l,c,v FROM candles WHERE tf=1 AND s>=? AND s+60000<=? ORDER BY s DESC LIMIT 65000')):
        if not Path(file).exists():continue
        db=sqlite3.connect(Path(file).resolve().as_uri()+'?mode=ro',uri=True,timeout=3);db.row_factory=sqlite3.Row
        try:
            for r in db.execute(sql,(start,t-16000)):
                if r['s']%V20_M==0 and valid(*(r[k] for k in ('o','h','l','c','v'))):rows[r['s']]=dict(r)
        finally:db.close()
    return sorted(rows.values(),key=lambda z:z['s'])

def v20_history(path,hist,t):
    from bisect import bisect_right
    rows=v20_load(path,hist,t);mp={r['s']:r for r in rows};models={};sr={};samples={};reversal={}
    for tf in V20_TF:
        bars=v20_aggregate(rows,tf);ts=[r['s']+tf*V20_M for r in bars];cohorts={h:[] for h in V20_H};levels=defaultdict(lambda:[0,0,0,0]);origins=0
        reversal[str(tf)]=reversal_model(bars[-14400//tf:],tf)
        # One origin every five minutes. For each horizon use non-overlapping origins.
        for i in range(29,len(bars)):
            end=ts[i];origin=end+V20_M
            if end//V20_M%5:continue
            f=v20_features(bars[i-29:i+1],tf)
            if not f:continue
            x,atr,reg=f
            hs=[h for h in V20_H if end//V20_M%h==0]
            if not hs:continue
            future=[]
            for j in range(max(hs)):
                r=mp.get(origin+j*V20_M)
                if r is None:break
                future.append(r)
            # Distance cohort is based on the reference at origin, not the realized move.
            cand=sr_candidates132(bars[i-29:i+1],tf) if len(future)>=min(hs) else [];origins+=1
            for h in hs:
                if len(future)<h:continue
                z=future[:h];ret=z[-1]['c']/z[0]['o']-1
                if ret!=0:cohorts[h].append((origin,origin+h*V20_M+16000,x,int(ret>0)))
                hi=max(r['h'] for r in z);lo=min(r['l'] for r in z);seen=set()
                for a in cand:
                    k=(h,a['side'],a['band'])
                    if k in seen:continue
                    seen.add(k);v=levels[k];v[0]+=1;hit=hi>=a['price'] if a['side']==1 else lo<=a['price']
                    if hit:
                        v[1]+=1;d=a['side']*(z[-1]['c']-a['price']);tol=.1*a['atr'];v[2]+=int(d<-tol);v[3]+=int(d>tol)
        for h,ds in cohorts.items():
            samples[f'{tf}:{h}']=len(ds)
            for name,idx in V20_EXPERTS.items():
                if name!='flow':models[f'{tf}:{h}:{name}']=dict(v20_train(ds,idx),source='history')
        sr[str(tf)]={':'.join(map(str,k)):v for k,v in levels.items()}
    return dict(at=t,minutes=len(rows),models=models,sr=sr,samples=samples,reversal=reversal)

def v20_live_models(path,t):
    # 예측 당시 저장된 입력과 실제 확정 시각이 있는 결과만 사용한다.
    models={}
    db=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=3)
    try:
        for tf in V20_TF:
            for h in V20_H:
                price=[];flow=[];last_price=last_flow=None;step=h*V20_M
                rows=db.execute('''SELECT created,start,x,y,available FROM forecast2000
                    WHERE tf=? AND horizon=? AND y IN (0,1) AND available<?
                      AND created<start AND available>=start+horizon*60000
                    ORDER BY start DESC,created LIMIT 6000''',(tf,h,t))
                for created,start,x,y,available in rows:
                    vals=json.loads(x)
                    if len(vals) not in (10,14):continue
                    row=(created,available,vals,y)
                    if len(price)<V20_TRAIN_CAP and (last_price is None or last_price-start>=step):
                        price.append(row);last_price=start
                    if len(vals)==14 and len(flow)<V20_TRAIN_CAP and (last_flow is None or last_flow-start>=step):
                        flow.append(row);last_flow=start
                    if len(price)==len(flow)==V20_TRAIN_CAP:break
                for name,idx in V20_EXPERTS.items():
                    models[f'{tf}:{h}:{name}']=dict(v20_train(flow if name=='flow' else price,idx),source='live')
    finally:db.close()
    return dict(at=t,models=models)

def v20_policy(rows,side,tp_dist,sl_dist,managed,cost):
    if not rows or not v20_contiguous(rows,V20_M):return dict(status='gap',net=None)
    entry=rows[0]['o'];tp=entry*(1+side*tp_dist);sl=entry*(1-side*sl_dist);risk=abs(entry-sl);mfe=mae=0.;exit=rows[-1]['c'];status='timeout';closed=rows[-1]['s']+V20_M
    for r in rows:
        o,h,l,c=[r[k] for k in ('o','h','l','c')];good=h if side==1 else l;bad=l if side==1 else h
        # Opening gap has known ordering, otherwise same-bar double touch is excluded.
        if side*(o-sl)<=0:exit=o;status='SL'
        elif side*(o-tp)>=0:exit=tp;status='TP'
        else:
            a=side*(good-tp)>=0;b=side*(bad-sl)<=0
            if a and b:return dict(status='ambiguous',net=None)
            if a:exit=tp;status='TP'
            elif b:exit=sl;status='SL'
        if status!='timeout':closed=r['s']+V20_M;break
        mfe=max(mfe,side*(good-entry)/entry);mae=max(mae,-side*(bad-entry)/entry)
        # A completed-bar observation changes the NEXT bar only; no intrabar hindsight.
        if managed and side*(c-entry)>=risk:
            new=entry+side*max(0.,side*(c-entry)-risk)
            if side*(new-sl)>0:sl=new
    gross=side*(exit/entry-1);fees=cost['taker']+(exit/entry)*(cost['maker'] if status=='TP' else cost['taker']);slip=cost['slip']*(1+(0 if status=='TP' else exit/entry))
    return dict(status=status,net=gross-fees-slip,entry=entry,exit=exit,closed=closed,mfe=mfe,mae=mae,fees=fees,slip=slip)

class XGBChart:
    def __init__(self,e,db):
        self.e=e;self.db=db;self.frames={}
        self.selection_day = None
        self.selection_model = None
        self.selection_n = 0
        db.execute('''CREATE TABLE IF NOT EXISTS xgb_markers (
            tf INTEGER,s INTEGER,side INTEGER,plan TEXT,PRIMARY KEY(tf,s,side))''')

    def state(self,tf,first,end,live=False):
        section=self.frames.get(tf,{})
        signals=[dict(json.loads(row[0]),tf=tf) for row in self.db.execute(
            'SELECT plan FROM xgb_markers WHERE tf=? AND s>=? AND s<? ORDER BY s,side', (tf,first,end))]
        status=section.get('status','확정봉으로 학습 중' if tf in V20_TF else '1·3·5분에서 사용할 수 있어요')
        state = dict(signals=signals,latest=section.get('latest') if live else None,status=status)
        if live and tf in V20_TF:
            state.update(paper=section.get('paper'), asof=section.get('s'),
                         signal=section.get('signal'))
        if tf == 3:
            state['selection'] = dict(ready=self.selection_model is not None, n=self.selection_n)
        return state

    def fit_selection(self, day):
        if self.e.research_market:
            samples = []
            through = day - xgb_selection.TRAIN_DAYS * xgb_selection.DAY
        else:
            seed_path = Path(__file__).with_name('xgb_selection_seed.json')
            seed = json.loads(seed_path.read_text(encoding='utf-8'))
            samples = seed['samples']
            through = seed['source_end']
        first_close = max(day - xgb_selection.TRAIN_DAYS * xgb_selection.DAY,
                          through - xgb_selection.HORIZON + xgb_selection.MINUTE)
        last_close = day - xgb_selection.HORIZON
        if first_close <= last_close:
            terminal = self.e.terminal20
            marker_path = terminal.path.with_name('reversal_ai.sqlite3')
            reader = sqlite3.connect(marker_path.resolve().as_uri() + '?mode=ro', uri=True, timeout=3)
            try:
                marks = [json.loads(row[0]) for row in reader.execute(
                    'SELECT plan FROM xgb_markers WHERE tf=3 AND s BETWEEN ? AND ? ORDER BY s,side',
                    (first_close - xgb_selection.STEP, last_close - xgb_selection.STEP),
                )]
            finally:
                reader.close()
            if marks:
                rows = v20_load(terminal.path, self.e.research10.path, day + 16000)
                minutes = {bar['s']: bar for bar in rows}
                samples.extend(xgb_selection.make_samples(v20_aggregate(rows, 3), marks, minutes, day))
        count = len(xgb_selection.eligible_samples(samples, day))
        return xgb_selection.fit_daily(samples, day), count

    async def mark_selection(self, stamp, rows, signals):
        day = (stamp + xgb_selection.STEP) // xgb_selection.DAY * xgb_selection.DAY
        if self.selection_day != day:
            self.selection_model = None
            self.selection_n = 0
            self.selection_model, self.selection_n = await asyncio.to_thread(self.fit_selection, day)
            self.selection_day = day
        if self.selection_model is None:
            return
        marks = [mark for mark in signals if mark['s'] + xgb_selection.STEP >= day]
        if not marks:
            return
        features = xgb_selection.make_features(rows, marks)
        for mark in marks:
            feature = features.get(mark['s'])
            if feature is not None:
                mark['selected'] = xgb_selection.predict(self.selection_model, feature) > 0

    async def update(self,tf,t):
        step=tf*V20_M;cut=t-16000;s=bucket(cut,tf)-step
        section=self.frames.setdefault(tf,{})
        previous=section.get('s')
        if previous is not None and previous>=s:return
        rows=self.e.rows(tf,cut,800)
        if not rows or rows[-1]['s']!=s:
            section.update(latest=None,status='최신 확정봉 수신 대기')
            return
        first=s-449*step if previous is None else max(previous+step,s-449*step)
        signals,_=await asyncio.to_thread(xgb_reversal.replay,rows,step=step,first=first)
        if tf == 3:
            try:
                await self.mark_selection(s, rows, signals)
            except (KeyError, OSError, TypeError, ValueError, sqlite3.Error):
                # The baseline indicator still runs if optional selection data are unavailable.
                self.selection_model = None
                self.selection_n = 0
        notices=[]
        published=now()
        with self.db:
            for signal in signals:
                live_mark=(previous is not None and signal['s']==s and s==bucket(published-16000,tf)-step
                           and self.e.connected and self.e.ack and 0<=published-self.e.last<30000)
                if live_mark:
                    signal=dict(signal,observed_at=published)
                added=self.db.execute('INSERT OR IGNORE INTO xgb_markers VALUES(?,?,?,?)',
                    (tf,signal['s'],signal['side'],json.dumps(signal,allow_nan=False))).rowcount
                if added and previous is not None and signal['s']==s:
                    notices.append(signal)
        row=self.db.execute('SELECT plan FROM xgb_markers WHERE tf=? AND s<=? ORDER BY s DESC LIMIT 1',(tf,s)).fetchone()
        plan=json.loads(row[0]) if row else None
        evaluation=rows[-350:]
        recent_plans=[json.loads(r[0]) for r in self.db.execute(
            'SELECT plan FROM xgb_markers WHERE tf=? AND s BETWEEN ? AND ? ORDER BY s,side',
            (tf,evaluation[0]['s'],s))]
        paper=xgb_reversal.paper_summary(evaluation,recent_plans,step)
        latest=None
        if plan and plan['s']>=rows[0]['s']:
            tail=[bar for bar in rows if bar['s']>=plan['s']]
            if tail and tail[0]['s']==plan['s'] and v20_contiguous(tail,step):
                for bar in tail[1:]:plan=xgb_reversal.advance(plan,bar)
                if plan['active']:latest=dict(plan,tf=tf)
        n=1
        for a,b in zip(reversed(rows[:-1]),reversed(rows[1:])):
            if b['s']-a['s']!=step:break
            n+=1
        lookback=xgb_reversal.LOOKBACK
        bars_to_anchor=s//step%xgb_reversal.RETRAIN_EVERY
        if n<=lookback:status=f'연속 확정봉 {n}/{lookback+1}개 · 학습 대기'
        elif n<=lookback+bars_to_anchor:status='다음 모델 재학습 봉 대기'
        else:status='확정봉 반전 감시 중'
        signal={k:plan[k] for k in ('s','side','p')} if plan and plan['s']>=evaluation[0]['s'] else None
        section.update(s=s,latest=latest,status=status,paper=paper,signal=signal)
        current=now()
        if notices and s==bucket(current-16000,tf)-step and self.e.connected and self.e.ack:
            with self.e.db:
                for signal in notices:
                    side='▲ 바닥 반전(롱)' if signal['side']==1 else '▼ 고점 반전(숏)'
                    self.e.queue_research('xgb',f'{side}\n{self.e.symbol} · {tf}분 · {alert_time(s,tf)} (봉 마감)'
                        f'\n모델 점수 {signal["p"]:.1%}\n📍 진입가 {signal["entry"]:,.2f}'
                        f'\n🛑 손절가 {signal["sl"]:,.2f}\n1차 목표가 {signal["tp1"]:,.2f}'
                        f'\n2차 목표가 {signal["tp2"]:,.2f}\n3차 목표\n🎯 목표가 {signal["tp3"]:,.2f}'
                        f'\n신호 ID {operations.signal_id("xgb",s,tf,signal["side"])}'
                        '\n차트 연구용 후보')
        if tf==3 and self.e.connected and self.e.ack and s==bucket(current-16000,3)-STEP:
            await self.record_path_trial(rows,s,notices)

    async def record_path_trial(self,rows,stamp,notices):
        # Ignore historical replay signals and score the latest observable pivot only.
        if len(rows)<30 or not xgb_first_hit.pivot_side(rows,len(rows)-1):
            return
        rows=self.e.rows(3,stamp+STEP,2000)
        minutes=self.e.rows(1,stamp+STEP,3*len(rows))
        score=await asyncio.to_thread(xgb_first_hit.analyze,rows,minutes,stamp+STEP)
        observed=now()
        if score is None or stamp!=bucket(observed-16000,3)-STEP:
            return
        groups=['xgb_path_population']
        if any(m['s']==stamp and m['side']==score['side'] for m in notices):
            groups.append('xgb_path_reference')
        if score['selected']:
            groups.append('xgb_path_challenger')
        ref=operations.signal_id('xgb_path',stamp,3,score['side'])
        saved=self.e.db.execute("SELECT v FROM meta922 WHERE k='xgb_path_trial'").fetchone()
        records=json.loads(saved[0]) if saved else []
        if records and records[-1]['s']>=stamp:
            return
        records.append(dict(s=stamp,at=observed,groups=groups,id=ref,**score))
        with self.e.db:
            self.e.db.execute("INSERT OR REPLACE INTO meta922(k,v) VALUES('xgb_path_trial',?)",
                              (json.dumps(records[-1500:]),))

    async def loop(self):
        while True:
            if self.e.execution11.disk_mode=='normal':
                for tf in V20_TF:
                    try:await self.update(tf,now())
                    except asyncio.CancelledError:raise
                    except Exception as ex:
                        self.frames.setdefault(tf,{}).update(latest=None,status='반전 계산 지연 · '+type(ex).__name__)
            await asyncio.sleep(3)

def chart_studies(db, tf, bars, first, end):
    if tf != 3 or not bars:
        return dict(signals=[], flow=0, liquidation=0)
    flows = {row['s']: row for row in db.execute(
        "SELECT s,buy,sell,status,liq_long,liq_short,oi FROM flow1200 WHERE tf=3 AND s>=? AND s+?<=?",
        (bars[0]['s'], STEP, end),
    )}
    recent = [flows.get(bar['s']) for bar in bars if bar['s'] + STEP <= end][-20:]
    marks = chart_research.replay(bars, flows, bars[0]['s'], end)
    failures = {mark['s'] for mark in marks if mark['result'] == 'failed'}
    combined = chart_research.confluence(bars, flows, failures, first, end)
    combined['signals'].extend(mark for mark in marks if mark['s'] >= first)
    combined['signals'].sort(key=lambda mark: mark['s'])
    combined['flow'] = sum(chart_research.delta(row) is not None for row in recent)
    combined['liquidation'] = sum(chart_research.liquidations(row) is not None for row in recent)
    return combined


def trend_cloud_state(db,tf,bars,first,expected=None,decision=None):
    if not bars:
        return flow_cloud.build([],tf*60000,{},[],expected=expected,decision=decision)
    flows={row['s']:dict(row) for row in db.execute("""
        SELECT s,buy,sell,cluster_buy,cluster_sell,oi,imb FROM flow1200
        WHERE tf=? AND s BETWEEN ? AND ? AND status IN ('ok','anchored_open')
    """,(tf,bars[0]['s'],bars[-1]['s']))}
    return flow_cloud.build(bars,tf*60000,flows,flow_cloud.external_history(db),
                            first=first,expected=expected,decision=decision)


def operations_snapshot(path,t):
    uri = Path(path).resolve().as_uri()+'?mode=ro'
    since = t-operations.WEEK
    cutoff = t-16000
    end = bucket(cutoff,1)
    with closing(sqlite3.connect(uri,uri=True,timeout=3)) as db:
        db.row_factory = sqlite3.Row
        prices = {row['s']:row for row in db.execute(
            'SELECT s,o,h,l,c FROM candles WHERE tf=1 AND s>=? AND s<?',(since,end))}
        bars = list(db.execute('SELECT s,o,h,l,c,v FROM candles WHERE tf=3 AND s>=? AND s+?<=? ORDER BY s',
                               (since-100*STEP,STEP,cutoff)))
        studies = chart_studies(db,3,bars,since,cutoff)
        records = []
        for mark in studies['signals']:
            if mark['result']=='failed':
                continue
            stamp,side,kind = mark['s'],mark['side'],mark['kind']
            records.append(dict(s=stamp, at=stamp+STEP+16000, side=side,
                                groups=[kind], id=operations.signal_id(kind,stamp,3,side)))
        for key in ('ops_candidates','external_consensus_marks','ops_live_studies','xgb_path_trial'):
            saved = db.execute('SELECT v FROM meta922 WHERE k=?',(key,)).fetchone()
            for mark in json.loads(saved[0]) if saved else []:
                if not since<=mark.get('at',0)<=t:
                    continue
                if key=='external_consensus_marks':
                    mark['groups']=['external_live']
                records.append(mark)
        xgb_path=Path(path).with_name('reversal_ai.sqlite3')
        if xgb_path.exists():
            with closing(sqlite3.connect(xgb_path.resolve().as_uri()+'?mode=ro',uri=True)) as charts:
                for stamp,side in charts.execute(
                        'SELECT s,side FROM xgb_markers WHERE tf=3 AND s>=? AND s+?<=?',(since,STEP,cutoff)):
                    records.append(dict(s=stamp,at=stamp+STEP+16000,side=side,groups=['xgb'],
                                        id=operations.signal_id('xgb',stamp,3,side)))
        direction_records,gates = terminal_trials.snapshot(db,t)
        board, trace = operations.report(records+direction_records,prices,end)
        paper = [dict(row,id=operations.signal_id('final',row['s'],row['tf'],row['side'],row['strategy']))
                 for row in db.execute("""SELECT l.s,l.tf,l.strategy,l.side,l.lim,l.tp,l.sl,
                    l.vstatus,l.ventry,l.vfill,l.vclosed,l.vexit,f.qualified
                    FROM live1212 l JOIN fusion1300 f USING(s,tf,strategy,side)
                    WHERE f.created>=? ORDER BY f.created DESC LIMIT 30""",(since,))]
        for item in trace+paper:
            candle = db.execute('SELECT o,h,l,c FROM candles WHERE tf=? AND s=?',
                                (item.get('tf',3),item['s'])).fetchone()
            item['candle'] = list(candle) if candle else None
        ids={item['id'] for item in trace+paper}
        alerts={}
        delivery={}
        for msg,status,queued,attempt,receipt in db.execute("""
                SELECT o.msg,o.status,o.at,o.attempt,m.v
                FROM outbox o LEFT JOIN meta922 m ON m.k='ops_tg:'||o.at||':'||o.id
                WHERE o.at>=? AND o.msg LIKE ? ORDER BY o.id""",(since,'%'+chr(10)+'신호 ID %')):
            ref=msg.rsplit('\n신호 ID ',1)[-1].splitlines()[0]
            if ref in ids:
                alerts[ref]=status
                delivery[ref]=dict(status=status,queued=queued,attempt=attempt,
                                   **(json.loads(receipt) if receipt else {}))
        level_audit=terminal_trials.level_results(db,bars,bucket(cutoff,3),sr_reaction132)
        return dict(board=board,trace=trace,paper=paper,alerts=alerts,delivery=delivery,direction_gates=gates,
                    level_audit=level_audit,footprint=terminal_trials.footprint(db,bucket(t-95000,3)),
                    entry_trials=operations.route_report(records,prices,end),bonus_trial=xgb_bonus.report(path,t),
                    coverage=operations.coverage(db,cutoff))


def confluence_alert_tick(e, t):
    if not (e.telegram and e.research_alerts['confluence'] and e.connected and e.ack
            and 0 <= t - e.last < 30000):
        return
    cutoff = t - 16000
    close = bucket(cutoff, 3)
    stamp = close - STEP
    if close <= e.confluence_alert_since or stamp == e.confluence_alert_checked:
        return
    bars = e.rows(3, cutoff, 100)
    if not bars or bars[-1]['s'] != stamp:
        return
    data = chart_studies(e.db, 3, bars, stamp, cutoff)
    detail = data['confluence']
    if detail.get('s') != stamp or detail.get('oi') is None or detail.get('cvd') is None:
        return
    mark = next((m for m in data['signals'] if m['kind'] == 'confluence' and m['s'] == stamp), None)
    if mark is not None:
        side = 'LONG' if mark['side'] == 1 else 'SHORT'
        regime = {1: '상승 추세', -1: '하락 추세', 0: '횡보'}[mark['regime']]
        message = (f'{alert_side_head(mark["side"], e.symbol, 3)}\n{alert_time(stamp, 3)} · 확정봉'
                   f'\n장세 {regime} · VWAP {mark["level"]:,.2f}'
                   f'\nOI {detail["oi"]:+.2%} · 3봉 CVD {detail["cvd"]:+.2f}'
                   f'\n\n📍 기준가 {bars[-1]["c"]:,.2f}'
                   f'\n신호 ID {operations.signal_id("confluence",stamp,3,mark["side"])}')
        with e.db:
            claimed = e.db.execute(
                """INSERT INTO meta922(k,v) VALUES('research_confluence_last',?)
                   ON CONFLICT(k) DO UPDATE SET v=excluded.v
                   WHERE CAST(meta922.v AS INTEGER)<CAST(excluded.v AS INTEGER)""",
                (str(stamp),),
            ).rowcount
            if claimed:
                e.queue_research('confluence', message)
    e.confluence_alert_checked = stamp


def capture_live_studies(e,t):
    cutoff = t-16000
    close = bucket(cutoff,3)
    stamp = close-STEP
    if close <= e.started_study_at:
        return
    if not (e.connected and e.ack and 0 <= t-e.last < 30000):
        return
    bars = e.rows(3,cutoff,100)
    if not bars or bars[-1]['s'] != stamp:
        return
    marks = chart_studies(e.db,3,bars,stamp,cutoff)['signals']
    saved = e.db.execute("SELECT v FROM meta922 WHERE k='ops_live_studies'").fetchone()
    history = [r for r in json.loads(saved[0]) if r['at'] >= t-operations.WEEK] if saved else []
    fresh = operations.study_candidates(marks,stamp,t,{r['id'] for r in history})
    if not fresh:
        return
    decision = e.terminal20.direction_consensus42(3,t)
    final = final_signals42(e.db,t,{'3':decision},e.fusion13.quality(t)['ready'])['3']
    for item in fresh:
        item['baseline_side'] = final['side']
    if final['side'] and not any(r['s']==stamp and r['groups']==['baseline_study_live'] for r in history):
        side = final['side']
        fresh.append(dict(s=stamp,at=t,side=side,groups=['baseline_study_live'],
                          id=operations.signal_id('baseline_study_live',stamp,3,side),
                          final_ref=final['id']))
    with e.db:
        e.db.execute("INSERT OR REPLACE INTO meta922(k,v) VALUES('ops_live_studies',?)",
                     (json.dumps(history+fresh),))


def capture_direction_trials(e,t):
    market = None
    for tf in terminal_trials.FRAMES:
        close = bucket(t-16000,tf)
        stamp = close-tf*60000
        if close <= e.started_study_at or e.direction_trial_stamps.get(tf,0) >= stamp:
            continue
        if t-close < 38000:
            continue
        ready = e.connected and e.ack and 0 <= t-e.last < 30000
        reference = challenger = 0
        if not ready:
            stage,reason = 'connection','실시간 연결 대기'
        elif len(e.contiguous(tf,t-16000,30)) < 30:
            stage,reason = 'candles','최신 연속 확정봉 부족'
        else:
            if market is None:
                market = market_flow42(e,t)
            decision = e.terminal20.direction_consensus42(tf,t,market)
            reference = decision['side']
            challenger = reference or terminal_trials.challenger_side(decision)
            if not reference:
                directional = any(v in (-1,1) for v in decision['models'].values())
                stage = 'flow' if directional and decision['market'].get('futures') is None else 'models'
                reason = ' · '.join(decision['reasons'])
            else:
                final = final_signals42(e.db,t,{str(tf):decision},e.fusion13.quality(t)['ready'])[str(tf)]
                stage,reason = ('final','검증 진입 판정') if final['side'] else ('entry',final['reason'])
        terminal_trials.save(e.db,tf,stamp,t,stage,reason,reference,challenger)
        if tf==3 and t-close<=45000 and close%3600000==0 and ready:
            levels=sr_state132(e,tf,t,e.live.get('price')).get('levels',())
            terminal_trials.save_levels(e.db,close,t,levels)
        e.direction_trial_stamps[tf] = stamp


def capture_bonus_trial(e,t):
    if not (e.connected and e.ack and 0<=t-e.last<30000):
        return
    for tf in xgb_bonus.TF:
        step=tf*60000
        close=bucket(t-16000,tf)
        stamp=close-step
        if t-close<42000 or close<=e.started_study_at or e.bonus_trial_stamps.get(tf,0)>=stamp:
            continue
        bars=e.contiguous(tf,close,100)
        if len(bars)<30 or not bars[-1]['flow_ok']:
            continue
        observed=e.db.execute("""SELECT 1 FROM flow1200 WHERE tf=? AND s=?
                                  AND status IN ('ok','anchored_open')""",(tf,stamp)).fetchone()
        if not observed:
            continue
        for side in (1,-1):
            diagnostic={}
            plans=setups915(bars,tf,side,diagnostic)
            triggers=diagnostic.get('triggers',{})
            zones=[name for name in ('ob','fvg') if triggers.get(name)]
            candidate=next((d for d in plans if d['strategy']=='absorb'),None)
            if not zones or candidate is None:
                continue
            score,_=candidate931(e.multi915,tf,candidate)
            if score['tier']!='flow':
                continue
            match=e.terminal20.reversal_db.execute(
                "SELECT json_extract(plan,'$.observed_at') FROM xgb_markers WHERE tf=? AND s=? AND side=?",
                (tf,stamp,side)).fetchone()
            matched=bool(match and match[0] is not None and close<=match[0]<=t)
            section=e.terminal20.xgb.frames.get(tf,{})
            xgb_ready=matched or (section.get('s')==stamp and section.get('status')=='확정봉 반전 감시 중')
            e.bonus_trial.register(stamp,tf,side,t,dict(candidate,score=score['score']),
                                   score['threshold'],matched,zones,xgb_ready=xgb_ready)
        e.bonus_trial_stamps[tf]=stamp


def harmonic_alert_text(e,p,report,tf=HARMONIC_ALERT_TF):
    side=p['side'];d=p['points'][-1]['price']
    lines=[alert_side_head(side,e.symbol,tf),f"{p['name']} 패턴 · {'상승' if side==1 else '하락'} 반전",
           f"{alert_time(p['confirmed_s'],tf)} · 확정봉",f"D {d:,.2f} · 모양 일치 {p['fit']:.0%}"]
    entry,atr=p.get('entry'),p.get('atr')
    if entry and atr:
        # Same exits as the site's performance table: one ATR either way, at most HORIZON bars.
        lines+=['',f'📍 진입가 {entry:,.2f}',f'🎯 목표가 {entry+side*atr:,.2f}',f'🛑 손절가 {entry-side*atr:,.2f}',
                f'최대 {harmonic_detector.HORIZON}봉 보유']
    lines.append(f"1년 반전 비율 약 {p['score']:.0%} · 수익 보장 아님")
    return '\n'.join(lines)

def harmonic_alert_key(p):
    return (p['side'],tuple(round(x['price'],8) for x in p['points']))

def harmonic_alert_pick(pats,seen,expected,tf=HARMONIC_ALERT_TF):
    """New patterns confirmed on the latest closed bar. The first call only remembers what is already drawn."""
    if seen is None:
        return [],{x['id'] for x in pats}
    fresh=[x for x in pats if x['id'] not in seen and x['confirmed_s']>=expected-tf*60000]
    return fresh,seen|{x['id'] for x in pats}

def harmonic_early_key(side,points):
    return (side,tuple(round(x['price'],8) for x in points[:4]))

def harmonic_early_plan(rows):
    """Entry (last close) and the mean true range of the last ATR_LENGTH bars for a pattern sent before D is confirmed."""
    last=rows[-harmonic_detector.ATR_LENGTH-1:]
    trs=[max(float(r['h'])-float(r['l']),abs(float(r['h'])-float(q['c'])),abs(float(r['l'])-float(q['c']))) for q,r in zip(last,last[1:])]
    return float(rows[-1]['c']),sum(trs)/len(trs) if trs else 0

def harmonic_live_touch(f,price):
    """True while the live price is inside the pattern's D zone (reached its near edge, not past the far one)."""
    lo,hi=f['prz'];return price is not None and lo<=price<=hi

def harmonic_early_text(e,f,rows,tf,price=None,at=None):
    """Telegram body for a pattern whose D zone price has just reached: sent before D is a confirmed pivot.
    With `price` and `at` it is the live price of that moment, otherwise the close of the last bar."""
    side=f['side'];lo,hi=f['prz'];close,atr=harmonic_early_plan(rows);price=close if price is None else price
    lines=[alert_side_head(side,e.symbol,tf),f"{f['name']} 패턴 · {'상승' if side==1 else '하락'} 반전 · D 구역 도달",
           f"{alert_time(rows[-1]['s'],tf) if at is None else alert_time(at,0)} · D 확정 전 (빠른 알림)",f"D 구역 {lo:,.2f} ~ {hi:,.2f} · 모양 일치 {f['fit']:.0%}"]
    if atr>0:
        lines+=['',f'📍 진입가 {price:,.2f}',f'🎯 목표가 {price+side*atr:,.2f}',f'🛑 손절가 {price-side*atr:,.2f}',
                f'최대 {harmonic_detector.HORIZON}봉 보유']
    lines.append('D가 더 깊어질 수 있음 · 수익 보장 아님')
    return '\n'.join(lines)

async def harmonic_alert_loop(e):
    """Telegram alert when the site's AI harmonic study confirms a new pattern, on every chart timeframe."""
    seen={tf:None for tf in TFS};checked={};sent={};told={};early_ready=set();watch={}
    while True:
        try:
            if e.telegram and e.research_alerts.get('harmonic'):
                for tf in TFS:
                    cutoff=bucket(now()-16000,tf);expected=cutoff-tf*60000
                    if checked.get(tf)==expected:continue
                    rows=e.rows(tf,cutoff,5000)
                    if not rows or rows[-1]['s']!=expected:continue
                    report=await asyncio.to_thread(harmonic_detector.build,rows,tf,expected=expected)
                    fresh,seen[tf]=harmonic_alert_pick(report.get('patterns') or [],seen[tf],expected,tf)
                    checked[tf]=expected
                    # The same X-A-B-C-D found on several timeframes is sent once.
                    t=now();sent={k:v for k,v in sent.items() if t-v<30*60000}
                    # The owner asked not to wait for the confirming bars (2026-12-14): a pattern is sent as soon as
                    # price reaches its D zone, and the later confirmed alert for the same X-A-B-C is skipped.
                    told={k:v for k,v in told.items() if t-v<2*86400000}
                    early=[f for f in report.get('forming') or [] if f.get('touched') and harmonic_early_key(f['side'],f['points']) not in told]
                    for f in early:told[harmonic_early_key(f['side'],f['points'])]=t
                    if tf not in early_ready:early=[]          # what is already in its zone at start is only remembered
                    early_ready.add(tf)
                    fresh=[x for x in fresh if harmonic_alert_key(x) not in sent and harmonic_early_key(x['side'],x['points']) not in told]
                    if fresh:
                        with e.db:
                            for x in fresh:
                                sent[harmonic_alert_key(x)]=t
                                e.queue_research('harmonic',harmonic_alert_text(e,x,report,tf))
                    if early:
                        with e.db:
                            for f in early:e.queue_research('harmonic',harmonic_early_text(e,f,rows,tf))
                    watch[tf]=(report.get('forming') or [],rows[-harmonic_detector.ATR_LENGTH-1:])
                # Between bar closes: the live price entering a D zone sends the alert at once, not at the bar's close.
                t=now();live=getattr(e,'live',None) or {}
                price=live.get('price') if getattr(e,'connected',False) and 0<=t-live.get('ts',0)<15000 else None
                for tf,(forming,tail) in watch.items():
                    for f in forming:
                        key=harmonic_early_key(f['side'],f['points'])
                        if key in told or not harmonic_live_touch(f,price):continue
                        told[key]=t
                        with e.db:e.queue_research('harmonic',harmonic_early_text(e,f,tail,tf,price,t))
            else:
                seen={tf:None for tf in TFS};checked={};early_ready=set();watch={}
        except (sqlite3.Error,ValueError,TypeError,KeyError):
            pass
        await asyncio.sleep(10)

SMC_NEAR=.0015             # an order block counts as near once price is within 0.15% of its closer edge

SMC_SMALL_TF=5             # internal blocks, gaps and equal highs/lows alert from this timeframe up (smaller ones are noise)
SMC_SETTLED=10             # a trailing high/low or equal level must be this many bars old before it can alert
SMC_ROLE={'swing':('받쳐주는 자리','막는 자리'),'internal':('작은 받침 자리','작은 막는 자리'),
          'fvg':('빈 구간 · 채우러 온 뒤 반등 후보','빈 구간 · 채우러 온 뒤 하락 후보'),
          'equal':('같은 저점 · 손절 물량이 모인 자리','같은 고점 · 손절 물량이 모인 자리'),
          'level':('저점','고점')}

SMC_KIND_POINTS={'swing':3,'level':3,'equal':2,'fvg':1,'internal':1}
SMC_TF_POINTS={1:0,3:0,5:1,15:2,60:3,240:4}

SMC_MAX_R=3                # the target is never further than three times the risk
SMC_OVERLAP_TF=5           # places on smaller charts are too many to count as "the same spot"

def smc_plan(block,price,state,standing=None):
    """Limit price, stop and target the alert shows for one place. The target is the nearest opposing place on the way
    (5-minute chart and up, at least 1R away), capped at SMC_MAX_R; with nothing on the way it is 2R."""
    side=block['bias'];near,far=(block['high'],block['low']) if side==1 else (block['low'],block['high'])
    stop=far-side*(.1 if block['high']>block['low'] else .5)*state['atr'];risk=abs(near-stop)
    edges=[z['low'] if side==1 else z['high'] for t,zones in (standing or {}).items() if t>=SMC_OVERLAP_TF for z in zones if z['bias']==-side]
    ahead=[edge for edge in edges if side*(edge-near)>=risk]
    target=min(ahead,key=lambda edge:side*(edge-near)) if ahead else near+side*2*risk
    if side*(target-near)>SMC_MAX_R*risk:target=near+side*SMC_MAX_R*risk
    return near,stop,target

def smc_grade(block,tf,state,overlaps=0,book=None):
    """1-3 stars from the kind of place, its timeframe, places of other timeframes on the same spot, trend and a book wall.
    The weights are a rule of thumb, not a tested model: the results table shows how each grade actually does."""
    side=block['bias'];times=(book or {}).get(('bid' if side==1 else 'ask')+'_x')
    points=(SMC_KIND_POINTS.get(block.get('kind','swing'),1)+SMC_TF_POINTS.get(tf,0)+min(2,overlaps)
            +(state['trend']['swing']==side)+(times is not None and times>=2))
    return 3 if points>=8 else 2 if points>=5 else 1

def smc_alert_text(e,block,price,state,tf,stamp,book=None,grade=None,others=(),standing=None):
    """Telegram body: price came close to (or into) an important SMC place of this timeframe."""
    side=block['bias'];near,stop,target=smc_plan(block,price,state,standing)
    kind=block.get('kind','swing');name=block.get('name','Swing OB');box=block['high']>block['low']
    gap=max(0.,side*(price-near))/price
    trend=lambda bias:'상승 ▲' if bias==1 else '하락 ▼' if bias==-1 else '판단 전'
    role=SMC_ROLE[kind][0 if side==1 else 1]
    title=f'{name} · '+('잘 안 뚫리는 자리' if not block.get('weak') else '뚫리기 쉬운 자리') if kind=='level' else f"{name} {'▲' if side==1 else '▼'} · {role}"
    if grade and not block.get('weak'):title='★'*grade+' '+title
    lines=[alert_side_head(side,e.symbol,tf),title,
           f'{alert_time(stamp,1)} · 1분 확정봉',
           f'현재가 {price:,.2f} · '+(f'자리까지 {gap:.2%}' if gap>0 else '자리 안에 들어옴' if box else '자리에 닿음'),
           f"구역 {block['low']:,.2f} ~ {block['high']:,.2f}" if box else f"가격 {near:,.2f}",
           f"Swing {trend(state['trend']['swing'])} · Internal {trend(state['trend']['internal'])}"]
    if others:lines.append(f'겹친 자리 {len(others)}곳: '+' · '.join(others[:2])+(' 외' if len(others)>2 else ''))
    if book and box:
        # The side that has to hold the zone: bids under a bullish block, asks over a bearish one.
        label,key=('매수','bid') if side==1 else ('매도','ask');times=book.get(key+'_x')
        lines.append(f'구역 안 {label} 잔량 {book[key]:,.0f} {e.symbol.removesuffix("USDT")}'
                     +(f' · 호가창 평균의 {times:.1f}배' if times is not None else '')
                     +(' · 벽 있음' if times is not None and times>=2 else ' · 벽 없음' if times is not None and times<.5 else ''))
    if block.get('weak'):
        lines+=['⚠️ 약한 자리 · 추세 방향이라 뚫고 지나가기 쉬움 · 반대 매매 주의','','참고용, 수익 검증 안 됨']
        return '\n'.join(lines)
    if state['trend']['swing']==-side:lines.append('⚠️ Swing 추세와 반대 방향 · 짧게, 비중 작게')
    lines+=['',f'📍 지정가 {near:,.2f}',f'🎯 목표가 {target:,.2f}',f'🛑 손절가 {stop:,.2f}',
            '지정가 = 자리 가까운 끝 · 손절 = 자리 바깥 · 참고용, 수익 검증 안 됨']
    return '\n'.join(lines)

def smc_tf_name(tf):return f'{tf//60}시간' if tf>=60 else f'{tf}분'

def smc_touching(a,b,price):
    """Two places sit on the same spot: same side and their price ranges meet (0.1% of price as slack)."""
    slack=price*.001
    return a['bias']==b['bias'] and a['low']-slack<=b['high'] and b['low']-slack<=a['high']

def smc_merge(fresh,standing,price):
    """Group this minute's new alerts that sit on the same spot into one. `fresh` is [(tf, block)], `standing` {tf: zones}.
    Returns [(tf, block, others, overlaps)]: the most important place leads, `others` names every other place on it."""
    weight=lambda item:(-1 if item[1].get('weak') else SMC_KIND_POINTS.get(item[1]['kind'],1)+SMC_TF_POINTS.get(item[0],0),item[0])
    left=sorted(fresh,key=weight,reverse=True);out=[]
    while left:
        lead=left.pop(0);tf,block=lead
        group=[item for item in left if smc_touching(block,item[1],price)]
        left=[item for item in left if item not in group]
        # Named and counted: places from the 5-minute chart up, the biggest first.
        found={}
        for t,z in group+[(t,z) for t,zones in standing.items() if t!=tf for z in zones if smc_touching(block,z,price)]:
            if t>=SMC_OVERLAP_TF:found.setdefault(f"{smc_tf_name(t)} {z['name']}",(t,SMC_KIND_POINTS.get(z['kind'],1)))
        others=sorted(found,key=found.get,reverse=True)
        out.append((tf,block,others,len({name.split(' ')[0] for name in others})))
    return out

def smc_alert_pick(blocks,price,seen,tf,stamp=None):
    """Places that price has just come near. `seen` remembers every place already near, so each alerts once."""
    fresh=[]
    for block in blocks:
        side=block['bias'];near=block['high'] if side==1 else block['low'];kind=block.get('kind','swing')
        if kind in ('internal','fvg','equal') and tf<SMC_SMALL_TF:continue
        dist=side*(price-near)/price
        if kind in ('equal','level'):
            # A line, not a box: it must be an established level and price must be right at it, not far through it.
            if dist<-SMC_NEAR or (stamp is not None and stamp-block['s']<SMC_SETTLED*tf*60000):continue
        key=(tf,kind,side,block['s'])
        if dist<=SMC_NEAR and key not in seen:
            seen.add(key);fresh.append(block)
    return fresh

def side_gap(side,price,near):return side*(price-near)>0

def smc_entry_send(e):
    """Send the held SMC alerts whose limit price has now been reached (1-minute bars after the alert, or the live price)."""
    t=now();live=getattr(e,'live',None) or {}
    price=live.get('price') if getattr(e,'connected',False) and 0<=t-live.get('ts',0)<15000 else None
    count=0
    for rec in smc_stats.waiting(e.db):
        filled=smc_stats.progress(rec,[dict(zip(('s','h','l'),r)) for r in e.db.execute(
            'SELECT s,h,l FROM candles WHERE tf=1 AND s>? AND s+60000<=? ORDER BY s',(rec['s'],t))])
        if not filled and price is not None and (price<=rec['entry'] if rec['side']>0 else price>=rec['entry']):filled=True
        if not filled:continue
        lines=rec['text'].split('\n')
        lines[3]=f"✅ 지정가 {rec['entry']:,.2f} 닿음 · {time.strftime('%H:%M',time.gmtime(t/1000+9*3600))} KST · 진입 확인"
        smc_stats.sent(e.db,rec,e.queue_research('smc','\n'.join(lines)));count+=1
    return count

async def smc_alert_loop(e):
    """Each closed 1-minute bar: find the SMC places price has just come near on every chart timeframe, merge the ones
    on the same spot, store each in the results table and (when the alert is switched on) send it to Telegram."""
    states={};seen=set();primed=set();checked=None;failed=None
    try:
        with e.db:smc_stats.drop_before_start(e.db)
    except sqlite3.Error:pass
    while True:
        try:
            minute=bucket(now()-16000,1)-60000
            last=e.rows(1,minute+60000,1)
            if minute!=checked and last and last[-1]['s']==minute:
                price=last[-1]['c'];fresh=[];standing={}
                for tf in TFS:
                    cutoff=bucket(now()-16000,tf);expected=cutoff-tf*60000
                    if states.get(tf,(None,))[0]!=expected:
                        rows=e.rows(tf,cutoff,smc_lux.CANDLE_LIMIT)
                        if not rows or rows[-1]['s']!=expected or len(rows)<smc_lux.MIN_BARS:continue
                        states[tf]=(expected,await asyncio.to_thread(smc_lux.analyze,rows))
                    standing[tf]=smc_lux.zones(states[tf][1])
                    e.smc_standing=standing          # the absorption alert names the SMC place it happened on
                    e.smc_trend={k:v[1]['trend']['swing'] for k,v in states.items()}
                    picked=smc_alert_pick(standing[tf],price,seen,tf,minute)
                    if tf in primed:fresh+=[(tf,block) for block in picked]   # the first pass only remembers what is already near
                    primed.add(tf)
                send=bool(e.telegram and e.research_alerts.get('smc'))
                with e.db:
                    for tf,block,others,overlaps in smc_merge(fresh,standing,price):
                        state=states[tf][1];heat=getattr(e,'heat',None)
                        book=heat.resting(block['low'],block['high']) if heat and block['high']>block['low'] else None
                        grade=smc_grade(block,tf,state,overlaps,book)
                        # The owner asked for entries only (2026-12-14): an alert goes out when its limit price is reached,
                        # not when price merely comes near. Weak places carry no order, so they are not sent.
                        if block.get('weak'):continue
                        near,stop,target=smc_plan(block,price,state,standing)
                        text=smc_alert_text(e,block,price,state,tf,minute,book,grade,others,standing)
                        inside=not side_gap(block['bias'],price,near)
                        outbox=e.queue_research('smc',text) if send and inside else 0
                        smc_stats.store(e.db,tf=tf,block=block,stamp=minute,price=price,near=near,stop=stop,target=target,grade=grade,merged=others,outbox=outbox,text=text if send else None)
                    smc_entry_send(e)
                    smc_stats.settle(e.db,now())
                checked=minute
            else:
                with e.db:smc_entry_send(e)
        except asyncio.CancelledError:raise
        except Exception as ex:
            # One bad minute must not stop the alerts for good, and it must be visible in the log.
            import traceback
            where=' < '.join(f'{f.name}:{f.lineno}' for f in traceback.extract_tb(ex.__traceback__)[-4:])
            note=f'{type(ex).__name__}: {ex}'[:200]
            if note!=failed:print('smc alert',e.symbol,note,'@',where,flush=True)
            failed=note
        else:
            if minute==checked and failed:print('smc alert',e.symbol,'ok again',flush=True);failed=None
        await asyncio.sleep(10)

ABSORB_SMC_TFS=(15,60,240)   # an absorption counts as 'on a place' for the SMC places of these timeframes

def absorb_place(e,heat,price):
    """Name of the Swing OB of ABSORB_SMC_TFS the price sits on, or None. Only Swing OBs count: the smaller places
    (Internal OB, FVG, equal highs and lows) are everywhere and would name almost every absorption."""
    tol=max(2*heat.m.bin,price*.0005)
    for tf in ABSORB_SMC_TFS:
        for block in getattr(e,'smc_standing',{}).get(tf,()):
            if block.get('kind')=='swing' and block['low']-tol<=price<=block['high']+tol:
                return f"{smc_tf_name(tf)} {block['name']}"
    return None

def absorb_trend_text(with_trend,stats):
    return (f"15분 추세 방향 · 목표 크게 (손절의 {stats['r_with']:g}배)" if with_trend
            else f"15분 추세 반대 · 목표 짧게 (손절의 {stats['r_against']:g}배)")

def absorb_alert_text(e,heat,event,stats):
    """First alert: the absorption itself. No entry yet: the next 1-minute bar's delta has to confirm it."""
    side=event['side'];coin=heat.m.coin;level=event.get('level')
    title=(f'★ 자리 + 흡수 · {level}' if level else '흡수')+' · '+('매수벽이 시장가 매도를 받아냄' if side==1 else '매도벽이 시장가 매수를 받아냄')
    lines=[f'{ALERT_SIDE[side]} · {e.symbol} · 히트맵',title,alert_time(event['t'],0),
           f"벽 가격 {event['price']:,.2f} · 현재가 {event['mid']:,.2f}",
           f"30초 시장가 {'매도' if side==1 else '매수'} {event['vol']:,.1f} {coin} · 평소의 {event['x']:.1f}배",
           f"벽 잔량 {event['wall']:,.0f} {coin} (거래소 3곳 합)",absorb_trend_text(event.get('with_trend'),stats),'',
           f"⏳ 다음 1분봉 델타가 {'매수' if side==1 else '매도'} 쪽 {stats['delta']}% 넘으면 진입 알림을 한 번 더 보내요",
           f"손절 예정 {event['stop']:,.2f} (벽 바깥) · 참고용, 수익 검증 안 됨"]
    return '\n'.join(lines)

def absorb_entry_text(e,heat,trade,stats):
    """Second alert: the delta confirmed the absorption, with the entry, target and stop."""
    side=trade['side'];level=trade.get('level')
    board=stats['with_trend' if trade['with_trend'] else 'against']
    lines=[f'{ALERT_SIDE[side]} · {e.symbol} · 히트맵',
           f"✅ 델타 확인 · {'★ '+level+' + 흡수' if level else '흡수'} 진입",
           alert_time(trade['entered'],0),
           f"다음 1분봉 델타 {trade['delta']*100:+.0f}% (거래량 대비 매수−매도)",absorb_trend_text(trade['with_trend'],stats)]
    if board['n']:lines.append(f"{'추세 방향' if trade['with_trend'] else '추세 반대'} 성적: {board['n']}번 중 {board['win']}번 이익 · 합계 {board['sum']:+.2f}% (수수료 포함)")
    hold=stats['hold_with' if trade['with_trend'] else 'hold_against']
    lines+=['',f"📍 기준가 {trade['entry']:,.2f}",f"🎯 목표가 {trade['target']:,.2f}",f"🛑 손절가 {trade['stop']:,.2f}",
            f"손절 = 벽 바깥 · {hold}분 안에 안 닿으면 종료 · 참고용, 수익 검증 안 됨"]
    return '\n'.join(lines)

def ivwall_touch_text(e,side,w,price,tier=2):
    """The price reached the current IV Wall: a place to look for a fade, not an entry by itself."""
    top=side==-1;U='upper' if top else 'lower';hours=w.get('hours',24)
    inner,outer=(w[U+'68'],w[U+'80']) if tier==1 else (w[U],w[U+'95'])
    name=('상단' if top else '하단')+(' 안쪽' if tier==1 else ' 바깥')+' IV Wall'
    target=f"기준가 {w['base']:,.2f}" if tier==1 else f"68% 선 {w[U+'68']:,.2f}, 기준가 {w['base']:,.2f}"
    return '\n'.join([f'{ALERT_SIDE[side]} · {e.symbol} · IV Wall',
        f"{name} 도달 · {hours}시간 {'68%' if tier==1 else '90%'} 예상 범위의 {'위' if top else '아래'}쪽 끝",alert_time(now(),0),
        f"현재가 {price:,.2f} · Wall 구역 {min(inner,outer):,.2f} ~ {max(inner,outer):,.2f}",
        f"기준 {alert_time(w['day'],0)} 시가 {w['base']:,.2f} · IV {w['iv']:g}% (Deribit) · 1σ {w['sigma1']:,.2f}",'',
        f"반대매매({'숏' if top else '롱'}) 후보 자리예요. 여기서 흡수가 나오면 '★ IV Wall + 흡수' 알림이 따로 와요",
        f"참고: 손절은 구역 바깥 {outer:,.2f} 너머 · 되돌림 목표는 {target}",
        '추세가 강한 날은 Wall을 뚫고 가요 · 참고용, 수익 검증 안 됨'])

def ivwall_touch(e,side,w,price,tier=2):
    with e.db:e.queue_research('ivwall',ivwall_touch_text(e,side,w,price,tier))


async def absorb_alert_loop(e):
    """Send heatmap absorptions to Telegram: only an entry the next bar's delta confirms.
    Absorptions and entries already recorded at start are not sent. What it did is kept in heat.alert_log."""
    seen=entered=None
    while True:
        heat=getattr(e,'heat',None)
        try:
            if heat is not None:
                if seen is not None and not heat.alert_log:heat.alert_log.append(dict(at=now(),started=True))
                if heat.place_at is None:heat.place_at=lambda price,t:absorb_place(e,heat,price)
                if heat.trend_at is None:heat.trend_at=lambda:getattr(e,'smc_trend',{}).get(15)
                events=list(heat.absorbs);trades=[x for x in list(heat.trades) if x.get('confirmed') and x.get('entered')]
                # Start from the clock, not from the last record: the saved heatmap may be restored after this
                # loop starts, and its old records must not be sent again.
                if seen is None:seen=entered=now()-60_000
                fresh=[a for a in events if a['t']>seen and a.get('stop') is not None];confirmed=[x for x in trades if x['entered']>entered]
                if fresh or confirmed:
                    stats=heat.trade_stats();queued=[]
                    with e.db:
                        # The owner asked for entries only (2026-12-14): an absorption alone is not sent, only a trade
                        # the next bar's delta confirmed.
                        for trade in confirmed:queued.append(e.queue_research('absorb',absorb_entry_text(e,heat,trade,stats)))
                    if fresh:seen=fresh[-1]['t']
                    if confirmed:entered=max(x['entered'] for x in confirmed)
                    heat.alert_log.append(dict(at=now(),fresh=len(fresh),entries=len(confirmed),outbox=queued))
        except asyncio.CancelledError:
            raise
        except Exception as ex:
            # Never let one bad record stop the alerts; the error is shown on the heatmap API.
            if heat is not None:heat.alert_log.append(dict(at=now(),error=f'{type(ex).__name__}: {ex}'[:200]))
            print('absorb alert',e.symbol,type(ex).__name__,ex,flush=True)
        await asyncio.sleep(5)

SMC_LIVE_EVERY=60          # seconds between edits of one alert (Telegram limits edits per chat)
SMC_LIVE_DAYS=2            # alerts older than this are left as they are

async def smc_live_loop(e):
    """Edit each sent SMC alert in Telegram with its live state: waiting for the limit, filled with the current price
    and ROE, or how it ended. Each message is edited only when its text changes, and once more when it ends."""
    if not e.telegram:return
    shown={}
    async with ClientSession(timeout=ClientTimeout(total=12)) as sess:
        while True:
            try:
                t=now();price=e.live.get('price') if e.connected and 0<=t-e.live.get('ts',0)<15000 else None
                for rec in smc_stats.records(e.db):
                    box=rec.get('outbox')
                    if not box or t-rec['s']>SMC_LIVE_DAYS*86400000:continue
                    sent=e.db.execute('SELECT v FROM meta922 WHERE k=?',(f'tgmsg:{box}',)).fetchone()
                    row=e.db.execute('SELECT msg FROM outbox WHERE id=?',(box,)).fetchone()
                    if not sent or not row:continue
                    info=json.loads(sent[0])
                    if info.get('final'):continue
                    filled=rec['status']!='open' or smc_stats.progress(rec,[dict(zip(('s','h','l'),r)) for r in e.db.execute(
                        'SELECT s,h,l FROM candles WHERE tf=1 AND s>? AND s+60000<=? ORDER BY s',(rec['s'],t))])
                    if not filled and price is not None and (price<=rec['entry'] if rec['side']>0 else price>=rec['entry']):
                        filled=True          # touched since the last closed bar: do not show it a minute late
                    extra=smc_stats.live_text(rec,price,t,filled,_TELEGRAM_ROE_LEVERAGE)
                    text=row[0]+'\n\n'+'\n'.join(extra)
                    if shown.get(box)==extra[1:]:continue
                    payload=telegram_payload(e.chat,text);payload['message_id']=info['mid']
                    async with sess.post('https://api.telegram.org/bot'+e.token+'/editMessageText',json=payload) as res:
                        j=await res.json()
                    desc=str(j.get('description','')).lower()
                    if j.get('ok') or 'not modified' in desc:
                        shown[box]=extra[1:]
                        if rec['status']!='open':
                            info['final']=True
                            with e.db:e.db.execute('UPDATE meta922 SET v=? WHERE k=?',(json.dumps(info),f'tgmsg:{box}'))
                    elif 'not found' in desc or "can't be edited" in desc:
                        info['final']=True
                        with e.db:e.db.execute('UPDATE meta922 SET v=? WHERE k=?',(json.dumps(info),f'tgmsg:{box}'))
                    else:
                        await asyncio.sleep(max(3,min(60,int(j.get('parameters',{}).get('retry_after',3)))))
                    await asyncio.sleep(1.2)
            except asyncio.CancelledError:raise
            except Exception:
                pass
            await asyncio.sleep(SMC_LIVE_EVERY)

async def harmonic_stats_loop(e):
    """Store every drawn AI harmonic pattern on each chart timeframe and settle it for the results table."""
    done={};early=set()
    while True:
        try:
            for tf in TFS:
                cutoff=bucket(now()-16000,tf);expected=cutoff-tf*60000
                if done.get(tf)==expected:continue
                rows=e.rows(tf,cutoff,5000)
                if rows and rows[-1]['s']==expected:
                    report=await asyncio.to_thread(harmonic_detector.build,rows,tf,expected=expected)
                    with e.db:
                        harmonic_stats.store(e.db,report.get('patterns') or [],'live' if tf in done else 'replay',tf)
                        # Patterns whose D zone price has just reached (the fast alert): scored from this bar's close.
                        price,atr=harmonic_early_plan(rows)
                        for f in report.get('forming') or []:
                            key=(tf,)+harmonic_early_key(f['side'],f['points'])
                            if not f.get('touched') or key in early:continue
                            early.add(key)
                            if tf in done:harmonic_stats.store_early(e.db,f,expected,price,atr,tf)
                    done[tf]=expected
            with e.db:
                harmonic_stats.settle(e.db,now())
        except (sqlite3.Error,ValueError,TypeError,KeyError):
            pass
        await asyncio.sleep(15)

async def confluence_alert_loop(e):
    while True:
        try:
            capture_direction_trials(e,now())
            capture_live_studies(e, now())
            confluence_alert_tick(e, now())
            if e.execution11.disk_mode=='normal':
                capture_bonus_trial(e,now())
                e.bonus_trial.settle(now(),e.db,Live1212.move)
        except sqlite3.Error:
            # The next poll can retry an uncommitted signal.
            pass
        await asyncio.sleep(3)


async def toobit_paper_loop(e):
    paper=e.toobit_paper
    async with ClientSession(timeout=ClientTimeout(total=10)) as client:
        while True:
            if e.execution11.writable(now()) and e.execution11.disk_mode=='normal':
                try:
                    t=now()
                    active=paper.active()
                    params=dict(symbol=toobit_paper.SYMBOL,interval='1m',limit=8)
                    if active and t-active['last']>6*60000:
                        start=active['last']+60000
                        params.update(startTime=start,endTime=min(t-10000,start+100*60000-1),limit=100)
                    async with client.get(toobit_paper.BASE_URL+'/quote/v1/klines',params=params) as response:
                        response.raise_for_status()
                        rows=toobit_paper.closed_candles(await response.json(),now())
                    if not rows:
                        raise ValueError('Toobit 확정봉 응답 없음')
                    paper.run(rows,now())
                    paper.choose(e.bonus_trial.db,e.db,rows,now())
                    paper.error=''
                except (ClientError, asyncio.TimeoutError, ValueError, TypeError, sqlite3.Error) as ex:
                    code=getattr(ex,'status',None)
                    paper.error=f'Toobit HTTP {code}' if code else 'Toobit 수집 또는 모의 원장 대기'
            else:
                paper.error='저장 공간 보호'
            await asyncio.sleep(15)


async def bybit_score_loop(e):
    paper=e.bybit_score
    while True:
        if e.execution11.writable(now()) and e.execution11.disk_mode=='normal':
            try:
                t=now()
                records,prices,end=await asyncio.to_thread(bybit_performance.load_market,e.terminal20.path,t)
                current=now()
                paper.tick(records,prices,end,current,
                           connected=e.connected and e.ack and 0<=current-e.last<30000,
                           session=external_ensemble.session_open(current),
                           rate=max(e.execution11.taker,float(e.bybit_live.taker)))
            except (OSError,ValueError,TypeError,KeyError,sqlite3.Error):
                paper.reason='통합 성과 자료 대조 대기'
        else:
            paper.reason='저장 공간 보호'
        await asyncio.sleep(12)


def bybit_live_permitted(e,t):
    return bool(e.bybit_score.enabled and e.connected and e.ack and 0<=t-e.last<30000
                and external_ensemble.session_open(t) and e.execution11.writable(t)
                and e.execution11.disk_mode=='normal')


async def bybit_live_loop(e):
    live=e.bybit_live
    async with ClientSession(timeout=ClientTimeout(total=6)) as session:
        while True:
            try:
                if live.local_executor and live.local() is None:
                    live.ready=False
                else:
                    verified=bybit_demo.verified_recovery(e.terminal20.path.parent)
                    await live.tick(session,e.bybit_score,now,permitted=lambda:bybit_live_permitted(e,now()),
                                    demo_verified=verified)
            except bybit_live.LiveError as error:
                live.reason=str(error)
                live.ready=False
            except (ClientError,asyncio.TimeoutError,ValueError,TypeError,KeyError,IndexError,ArithmeticError,sqlite3.Error):
                live.reason='실전 거래소 연결 또는 원장 대조 대기'
                live.ready=False
            await asyncio.sleep(3 if live.credentials and (live.limits or live.local()) else 15)


class ExternalConsensus:
    def __init__(self, engine):
        self.engine = engine
        saved = engine.db.execute("SELECT v FROM meta922 WHERE k='external_consensus_marks'").fetchone()
        try:
            self.marks = json.loads(saved[0]) if saved else []
        except ValueError:
            self.marks = []
        self.status = dict(side=0, reason='새 확정봉 외부 자료 대기', votes={})
        self.start = now()
        self.blocked_venues = set()

    def snapshot(self, tf, first, end, heat_end=None):
        if tf != 3:
            return dict(signals=[], side=0, reason='외부 종합은 3분봉에서 지원', votes={})
        bound = min(end, heat_end) if heat_end is not None else end
        start = max(first, bound - 100 * 60000)
        columns = ('s', 'bid', 'bid_usd', 'ask', 'ask_usd', 'session')
        walls = list(self.engine.db.execute(
            'SELECT s,bid,bid_usd,ask,ask_usd,session FROM walls1200 WHERE s>=? AND s<? ORDER BY s',
            (start, bound),
        ))
        walls.extend(dict(zip(columns, (*row[:5], row[6])))
                     for row in self.engine.flow12.wall_ring if start <= row[0] < bound)
        return dict(self.status, signals=[m for m in self.marks if first <= m['s'] < end],
                    heat=external_ensemble.heat_cells(walls))

    async def read_venue(self, session, name, url, stamp):
        if name in self.blocked_venues:
            return None, 'HTTP 451'
        try:
            async with session.get(url) as response:
                response.raise_for_status()
                payload = await response.json()
            value = external_ensemble.observation(name, payload, stamp)
        except ClientResponseError as error:
            if error.status == 451:
                self.blocked_venues.add(name)
            return None, 'HTTP ' + str(error.status)
        except (ClientError, OSError, ValueError, TypeError, KeyError, IndexError):
            return None, '수신 실패'
        status = '확인' if value is not None else '확정 자료 대기'
        if name != 'kraken' or value is None:
            return value, status
        try:
            async with session.get(external_ensemble.KRAKEN_TRADES,
                                   params={'pair': 'XBTUSD', 'since': str(stamp*1000000-1)}) as response:
                response.raise_for_status()
                flow = external_ensemble.kraken_flow(payload, await response.json(), stamp)
        except (ClientError, OSError, ValueError, TypeError, KeyError, IndexError):
            flow = None
        return value, '체결 검증' if flow is not None else '가격 확인 · 체결 대기', flow

    async def loop(self):
        engine = self.engine
        attempted = {}
        async with ClientSession(timeout=ClientTimeout(total=6)) as client:
            while True:
                t = now()
                close = bucket(t - 16000, 3)
                stamp = close - STEP
                if close <= self.start:
                    self.status = dict(side=0, reason='새 확정봉 대기', votes={})
                elif 0 <= t - close < 2 * STEP and not any(m['s'] == stamp for m in self.marks[-1:]):
                    if attempted.get('stamp') != stamp:
                        attempted = dict(stamp=stamp, next=0, venues={})
                    if t >= attempted['next']:
                        try:
                            await self.evaluate(client, t, close, attempted['venues'])
                        except sqlite3.Error:
                            self.status = dict(side=0, reason='외부 종합 저장 재시도 대기', votes={})
                        attempted['next'] = now() + 15000
                await asyncio.sleep(3)

    async def evaluate(self, client, t, close, venues):
        engine = self.engine
        stamp = close - STEP
        names = [name for name in external_ensemble.SOURCES
                 if name not in venues or venues[name][0] is None
                 or (name == 'kraken' and len(venues[name]) == 3 and venues[name][2] is None)]
        observed = await asyncio.gather(*(self.read_venue(
            client, name, external_ensemble.SOURCES[name], stamp) for name in names))
        venues.update(zip(names, observed))
        t = now()
        if bucket(t - 16000, 3) != close:
            return
        values = {name: result[0] for name, result in venues.items()}
        kraken = venues.get('kraken', ())
        if len(kraken) == 3:
            values['kraken_flow'] = kraken[2]
        spot = engine.coinbase42.window(stamp, close, t)
        values['coinbase'] = spot[1] if spot else None
        sources = {name: result[1] for name, result in venues.items()}
        sources['coinbase'] = '확인' if spot else '검증 체결 대기'
        if not (engine.connected and engine.ack and 0 <= t - engine.last < 30000):
            self.status = dict(side=0, reason='Bybit 연결 대기', votes={}, sources=sources)
            return
        bars = engine.rows(3, close, 100)
        study = chart_studies(engine.db, 3, bars, stamp, close)
        detail = study.get('confluence', {})
        if detail.get('s') != stamp:
            detail = {}
        market = market_flow42(engine, t)
        risk = market['liquidation'] if market['end'] == close else {}
        reaction = direction_vote(risk.get('reaction'), .05) if (risk.get('multiple') or 0) >= 2 else None
        funding = engine.ticker.get('fundingRate')
        funding = funding[0] if funding and 0 <= t - funding[1] < 300000 else None
        blocks = engine.db.execute('SELECT status,cluster_buy,cluster_sell FROM flow1200 WHERE tf=3 AND s=?',
                                   (stamp,)).fetchone()
        ring = engine.flow12.wall_ring
        recent_walls = [dict(s=w[0], bid=w[1], bid_usd=w[2], ask=w[3], ask_usd=w[4], session=w[6])
                        for w in ring if close - 30000 <= w[0] < close and w[6] == engine.flow12.session]
        if not recent_walls or close - recent_walls[-1]['s'] > 10000:
            recent_walls = []
        cloud_micro = external_ensemble.microstructure(blocks,recent_walls,
                                                       bars[-1]['c'] if bars and bars[-1]['s']==stamp else None)
        micro = cloud_micro if detail else dict(cloud_micro,wall=None)
        flow_cloud.save_external(engine.db,close,t,values,cloud_micro['wall'])
        result = external_ensemble.decide(close, detail, values, market['premium'], funding, reaction, micro,
                                          all_hours=True)
        side = result['side']
        local_valid = (detail.get('side') in (-1, 1) and detail.get('oi') is not None
                       and detail.get('cvd') is not None)
        venue_count = sum(values.get(name) is not None for name in ('coinbase','binance','okx'))
        venue_count += int(values.get('kraken') is not None or values.get('kraken_flow') is not None)
        comparable = venue_count >= 2 and any(values.get(name) is not None
                                               for name in ('coinbase','binance','kraken_flow'))
        if local_valid and (comparable or t-close>=75000):
            base = external_ensemble.decide(close, detail, values, market['premium'], funding, reaction,
                                            all_hours=True)
            groups = ['bybit_observed']
            if comparable:
                groups.append('matched_bybit')
                if base['side']:
                    groups.append('matched_external')
                if side:
                    groups.append('matched_liquidity')
            with engine.db:
                saved = engine.db.execute("SELECT v FROM meta922 WHERE k='ops_candidates'").fetchone()
                candidates = json.loads(saved[0]) if saved else []
                if not candidates or stamp > candidates[-1]['s']:
                    candidates.append(dict(s=stamp, at=t, side=detail['side'], groups=groups,
                                           id=operations.signal_id('comparison',stamp,3,detail['side']),
                                           venue_count=venue_count, external_reason=base['reason'],
                                           liquidity_reason=result['reason'], micro=micro))
                    engine.db.execute("INSERT OR REPLACE INTO meta922(k,v) VALUES('ops_candidates',?)",
                                      (json.dumps(candidates[-1000:]),))
        previous = self.marks[-1] if self.marks else None
        live_session = external_ensemble.session_open(close) and external_ensemble.session_open(t)
        if live_session and side and not (previous and (stamp <= previous['s']
                        or previous['side'] == side and stamp - previous['s'] < 5 * STEP)):
            ref = operations.signal_id('external', stamp, 3, side)
            mark = dict(kind='external', result='aligned', side=side, s=stamp, at=t, id=ref,
                        votes=result['votes'])
            marks = (self.marks + [mark])[-500:]
            with engine.db:
                engine.db.execute("INSERT OR REPLACE INTO meta922(k,v) VALUES('external_consensus_marks',?)",
                                  (json.dumps(marks),))
                if engine.research_alerts['external'] and close > engine.external_alert_since:
                    names = {'binance': 'Binance 현물', 'coinbase': 'Coinbase', 'okx': 'OKX', 'kraken': 'Kraken'}
                    aligned = ', '.join(names[name] for name, vote in result['votes'].items() if vote == side)
                    direction = 'LONG' if side == 1 else 'SHORT'
                    engine.queue_research('external',
                        f'{alert_side_head(side, SYMBOL, 3)}\n{alert_time(stamp, 3)} · 확정봉'
                        f'\nBybit 검증 수급 확인 · 외부 합의 {aligned}\n신호 ID {ref}')
            self.marks = marks
        self.status = dict(result, s=stamp, sources=sources, micro=micro)
        if not live_session:
            self.status.update(side=0, reason='24시간 연구 수집 중 · 외부시장 알림 KST 09–21시')


class XGBBurstChart:
    HISTORY = 1000

    def __init__(self, terminal):
        self.terminal = terminal
        self.tracker = xgb_burst.Tracker()
        self.markers = {}
        self.last = None
        self.attempt = None
        self.detail = {}
        self.status = '확정 1분봉 수집 대기'

    def state(self, tf, first, end):
        if tf != 3:
            return dict(signals=[], status='급등·급락 연구는 3분봉에서 지원합니다')
        signals = [mark for stamp, mark in self.markers.items() if first <= stamp < end]
        return dict(signals=signals, status=self.status,
                    ready=bool(self.detail.get('ready')), n=self.detail.get('n', 0))

    def read_source(self, t, last):
        rows = v20_load(self.terminal.path, self.terminal.e.research10.path, t)
        source_bars = (xgb_burst.LOOKBACK + xgb_burst.RETRAIN_EVERY + xgb_burst.SCORE_WINDOW
                       + self.HISTORY + 32)
        start = last - source_bars * STEP
        rows = [row for row in rows if row['s'] >= start]
        return v20_aggregate(rows, 3), {row['s']: row for row in rows}

    async def update(self, t):
        stamp = bucket(t - 16000, 3) - STEP
        if self.last is not None and stamp <= self.last:
            return
        if self.attempt and stamp == self.attempt[0] and t - self.attempt[1] < 12000:
            return
        self.attempt = (stamp, t)
        bars, minutes = await asyncio.to_thread(self.read_source, t, stamp)
        if not bars or bars[-1]['s'] != stamp:
            self.detail = {}
            self.status = '최신 3분봉의 확정 1분봉 수신 대기'
            return
        first = stamp - (self.HISTORY - 1) * STEP
        marks, self.detail = await asyncio.to_thread(self.tracker.update, bars, minutes, first=first)
        self.markers = {s: mark for s, mark in self.markers.items() if s >= first}
        self.markers.update((mark['s'], mark) for mark in marks)
        self.last = stamp
        reason = self.detail.get('reason', '급등·급락 분석 중')
        self.status = f"{reason} · 학습 {self.detail.get('n', 0)}건"

    async def loop(self):
        while True:
            if self.terminal.e.execution11.disk_mode == 'normal':
                try:
                    await self.update(now())
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.detail = {}
                    self.status = '급등·급락 분석 지연 · ' + type(exc).__name__
            await asyncio.sleep(3)


class Terminal20:
    def __init__(self,e,path):
        self.e=e;self.db=e.db;self.path=Path(path);self.snapshot={};self.error='';self.worker='시작 대기';self.last_repair=0;self.last=0;self.cache={};self.score_cache={};self.repair_n=0;self.started=now()
        self.reversal_db=sqlite3.connect(self.path.parent/'reversal_ai.sqlite3');self.reversal_db.row_factory=sqlite3.Row
        self.reversal_db.execute('''CREATE TABLE IF NOT EXISTS markers (
            tf INTEGER,s INTEGER,side INTEGER,p REAL,created INTEGER,PRIMARY KEY(tf,s,side))''')
        self.reversal_seen={}
        self.xgb=XGBChart(e,self.reversal_db)
        self.burst = XGBBurstChart(self)
        self.ensemble = ExternalConsensus(e)
        self.db.executescript('''CREATE TABLE IF NOT EXISTS forecast2000(tf INTEGER,s INTEGER,horizon INTEGER,created INTEGER,start INTEGER,x TEXT,regime TEXT,p TEXT,base REAL,selected TEXT,y INTEGER,available INTEGER,PRIMARY KEY(tf,s,horizon));
CREATE INDEX IF NOT EXISTS forecast2000_pending ON forecast2000(available,start);
CREATE INDEX IF NOT EXISTS forecast2000_tf_start ON forecast2000(tf,horizon,start);
CREATE INDEX IF NOT EXISTS forecast2000_tf_avail ON forecast2000(tf,horizon,available);
CREATE TABLE IF NOT EXISTS profile2000(s INTEGER PRIMARY KEY,bin REAL,profile TEXT,grade TEXT);
CREATE TABLE IF NOT EXISTS policy2000(tf INTEGER,slot INTEGER,s INTEGER,strategy TEXT,side INTEGER,created INTEGER,start INTEGER,td REAL,sd REAL,cost TEXT,result TEXT,available INTEGER,PRIMARY KEY(tf,slot));
CREATE INDEX IF NOT EXISTS policy2000_pending ON policy2000(available,start);''');self.db.commit()
    def use_models(self,history,live):
        models=dict(history.get('models',{}))
        for key,model in live.get('models',{}).items():
            prior=models.get(key)
            if model['ready'] or prior is None or (not prior['ready'] and model['n']>=prior['n']):
                models[key]=model
        self.snapshot=dict(history,models=models,live_at=live.get('at'))
        self.cache={}
    def reversal_tick(self,t):
        if not(self.e.connected and self.e.ack and 0<=t-self.e.last<30000):return
        seen={};emitted=[]
        with self.reversal_db:
            for tf in V20_TF:
                model=self.snapshot.get('reversal',{}).get(str(tf),{})
                if not model.get('ready'):continue
                s=bucket(t-16000,tf)-tf*V20_M
                if s+tf*V20_M<self.started or s<=self.reversal_seen.get(tf,-1):continue
                rows=self.e.contiguous(tf,t-16000,30)
                if len(rows)<30:continue
                seen[tf]=s
                setup=reversal_setup(rows,tf)
                if not setup:continue
                side,x,_=setup
                p=v20_prob(model['w'],x,REVERSAL_FEATURES)
                cal=model.get('calibration')
                if not math.isfinite(p):continue
                if cal:p=cal[min(4,int(p*5))]
                if p is not None and p>=REVERSAL_MIN_PROB:
                    if self.reversal_db.execute('INSERT OR IGNORE INTO markers VALUES(?,?,?,?,?)',(tf,s,side,p,t)).rowcount:
                        emitted.append((tf,s,side,p))
        self.reversal_seen.update(seen)
        if emitted and self.e.research_alerts['reversal']:
            with self.db:
                for tf,s,side,p in emitted:
                    label='바닥 반전 후보' if side==1 else '고점 반전 후보'
                    self.e.queue_research('reversal',f'{alert_side_head(side,self.e.symbol,tf)}\n{label}\n{alert_time(s,tf)} · 확정봉'
                        f'\n다음 3봉 반전 조건 모델 추정 {p:.1%}\n차트 연구용 후보')
    def reversal_marks(self,tf,start,end):
        if tf not in V20_TF:return []
        return [dict(r) for r in self.reversal_db.execute(
            'SELECT s,tf,side,p FROM markers WHERE tf=? AND s>=? AND s<? ORDER BY s,side', (tf,start,end))]
    def reversal_status(self,tf):
        if tf not in V20_TF:return None
        model=self.snapshot.get('reversal',{}).get(str(tf),{})
        return dict(ready=bool(model.get('ready')),n=model.get('n',0),test=model.get('test',0),
                    reason=model.get('reason','확정봉 학습 대기'))
    def record_profile(self,s,grade,seen):
        if not seen or self.e.execution11.disk_mode!='normal':return
        # Source is the same deduplicated, OHLCV-validated trade buffer; use quote-volume by price.
        rows=list(seen.values());ref=rows[0][1];width=max(1.,round(ref*.0005));d=defaultdict(lambda:[0.,0.])
        for _,p,q,side in rows:d[round(p/width)*width][0 if side=='Buy' else 1]+=p*q
        if len(d)>512:return
        self.db.execute('INSERT OR IGNORE INTO profile2000 VALUES(?,?,?,?)',(s,width,json.dumps(sorted(d.items()),separators=(',',':')),grade))
    def features(self,tf,t):
        bars=self.e.contiguous(tf,t-16000,30);f=v20_features(bars,tf)
        if not f:return None
        x,atr,reg=f;end=bars[-1]['s']+tf*V20_M
        flow=self.db.execute("SELECT * FROM flow1210_effective WHERE tf=? AND s>=? AND s<? ORDER BY s",(tf,end-4*tf*V20_M,end)).fetchall()
        if len(flow)==4 and all(r['status'] in ('ok','anchored_open') and r['s']==end-(4-i)*tf*V20_M and all(r[k] is not None for k in ('buy','sell','lb','ls','imb','oi')) and r['oi']>0 for i,r in enumerate(flow)):
            buy=sum(r['buy'] for r in flow);sell=sum(r['sell'] for r in flow);lb=sum(r['lb'] for r in flow);ls=sum(r['ls'] for r in flow);x=x+[clip((buy-sell)/max(buy+sell,1e-9)),clip((lb-ls)/max(lb+ls,1e-9)),clip(avg([r['imb'] for r in flow])),clip((flow[-1]['oi']/flow[0]['oi']-1)*100) if flow[0]['oi'] and flow[-1]['oi'] else 0.]
        return bars[-1]['s'],x,reg,atr
    def horizon_research42(self,t,market):
        votes = {}
        if (t>=HORIZON_RESEARCH42['training_end'] and self.e.connected and self.e.ack
                and 0<=t-self.e.last<30000):
            bars = self.e.contiguous(1,t-16000,30)
            values = v20_features(bars,1)
            if values:
                for key,model in HORIZON_RESEARCH42['models'].items():
                    _,horizon,name = key.split(':')
                    p = v20_prob(model['w'],values[0],V20_EXPERTS[name])
                    calibration = model.get('calibration')
                    if calibration:
                        corrected = calibration[min(4,int(p*5))]
                        if corrected is not None:
                            p = corrected
                    votes[horizon] = 1 if p>=.55 else -1 if p<=.45 else 0
        return horizon_confirmation42(votes,market['frames'])

    def direction_consensus42(self,tf,t,market=None):
        market = market if market is not None else market_flow42(self.e,t)
        frame = next((row for row in market['frames'] if row['minutes']==tf), {})
        probabilities = {}
        diagnostics = {}
        f = self.features(tf,t)
        live = self.e.connected and self.e.ack and 0<=t-self.e.last<30000
        models = self.snapshot.get('models', {})
        board = self.scoreboard(tf,5,t) if live and f and models else {}
        for name, indices in V20_EXPERTS.items():
            model = models.get(f'{tf}:5:{name}', {})
            reason = model.get('reason') or '모델 학습 대기'
            research = None
            if not live:
                reason = '실시간 연결 대기'
            elif not f or max(indices)>=len(f[1]):
                reason = '연속봉 또는 검증 수급 입력 부족'
            elif model.get('w'):
                raw = v20_prob(model['w'],f[1],indices)
                if math.isfinite(raw):
                    research = 1 if raw>=.55 else -1 if raw<=.45 else 0
                    if board.get(name,{}).get('drift'):
                        reason = '최근 성능 저하'
                    elif model.get('ready'):
                        calibration = model.get('calibration')
                        p = calibration[min(4,int(raw*5))] if calibration else raw
                        if p is not None and math.isfinite(p):
                            probabilities[name]=p
                            reason = '실시간 판정 참여'
                        else:
                            reason = '확률 보정 표본 부족'
            diagnostics[name] = dict(n=model.get('n',0),reason=reason,research=research,source=model.get('source'))
        decision = consensus42(probabilities,frame,market)
        decision['diagnostics'] = diagnostics
        return decision

    def register(self,t):
        models=self.snapshot.get('models',{});start=bucket(t,1)+V20_M
        for tf in V20_TF:
            if not (self.e.connected and self.e.ack and 0<=t-self.e.last<30000):continue
            f=self.features(tf,t)
            if not f:continue
            s,x,reg,atr=f
            for h in V20_H:
                if self.db.execute("SELECT 1 FROM forecast2000 WHERE tf=? AND horizon=? AND start>? AND p!='{}' LIMIT 1",(tf,h,start-h*V20_M)).fetchone():continue
                ps={};ready=[];prior=None;board=None
                for name,idx in V20_EXPERTS.items():
                    m=models.get(f'{tf}:{h}:{name}',{})
                    if max(idx)>=len(x) or not m.get('w'):continue
                    p=v20_prob(m['w'],x,idx);cal=m.get('calibration');q=cal[min(4,int(p*5))] if cal else None
                    if not m['ready']:
                        weight=min(.8,m['n']/100);p=m['prior']+(p-m['prior'])*weight;q=None
                    ps[name]=p if q is None else q
                    if name=='combined':prior=m['prior']
                    if m['ready']:
                        if board is None:board=self.scoreboard(tf,h,t)
                        if not board[name]['drift']:ready.append((name,m['brier']-m['base']))
                # Keep raw expert forecasts for audit; only validated historical model enters selected stream.
                ready.sort(key=lambda z:z[1]);selected=ready[0][0] if ready else None
                rp,rm,stage=v201_research(models,tf,h,x,ps,selected)
                if rp is None:continue # Do not occupy future evaluation slots with empty forecasts.
                if prior is None:prior=models.get(f'{tf}:{h}:combined',{}).get('prior')
                ps.update(research=rp,_research_model=rm,_research_stage=stage)
                cur=self.db.execute('INSERT OR IGNORE INTO forecast2000(tf,s,horizon,created,start,x,regime,p,base,selected) VALUES(?,?,?,?,?,?,?,?,?,?)',(tf,s,h,t,start,json.dumps(x),reg,json.dumps(ps),prior,selected))
                if cur.rowcount:self.cache={}
        # One independent management experiment per five minute bucket and timeframe; no historical retro-signals.
        rows=self.db.execute('SELECT * FROM live1212 WHERE created>=? AND created<=? ORDER BY created,tf,strategy,side',(max(self.started,t-30000),t)).fetchall()
        for r in rows:
            slot=r['created']//300000;td=r['side']*(r['tp']/r['lim']-1);sd=r['side']*(1-r['sl']/r['lim'])
            if not 0<td<.1 or not 0<sd<.1:continue
            cost=dict(maker=self.e.execution11.maker,taker=self.e.execution11.taker,slip=self.e.execution11.slip)
            self.db.execute('INSERT OR IGNORE INTO policy2000(tf,slot,s,strategy,side,created,start,td,sd,cost) VALUES(?,?,?,?,?,?,?,?,?,?)',(r['tf'],slot,r['s'],r['strategy'],r['side'],t,start,td,sd,json.dumps(cost)))
    def settle(self,t):
        for r in self.db.execute('SELECT * FROM forecast2000 WHERE available IS NULL AND start+horizon*60000<=? ORDER BY start LIMIT 500',(t-16000,)).fetchall():
            end=r['start']+r['horizon']*V20_M;b=self.db.execute('SELECT s,o,c FROM candles WHERE tf=1 AND s>=? AND s<? ORDER BY s',(r['start'],end)).fetchall();good=len(b)==r['horizon'] and v20_contiguous(b,V20_M)
            if not good and t<end+600000:continue
            y=int(b[-1]['c']>b[0]['o']) if good and b[-1]['c']!=b[0]['o'] else -2 if good else -1
            self.db.execute('UPDATE forecast2000 SET y=?,available=? WHERE tf=? AND s=? AND horizon=?',(y,t,r['tf'],r['s'],r['horizon']))
        for r in self.db.execute('SELECT * FROM policy2000 WHERE available IS NULL AND start+3600000<=? ORDER BY start LIMIT 100',(t-16000,)).fetchall():
            end=r['start']+3600000;b=self.db.execute('SELECT s,o,h,l,c FROM candles WHERE tf=1 AND s>=? AND s<? ORDER BY s',(r['start'],end)).fetchall()
            if len(b)!=60 or not v20_contiguous(b,V20_M):
                if t<end+600000:continue
                res={k:dict(status='gap',net=None) for k in ('fixed','managed')}
            else:res={k:v20_policy(b,r['side'],r['td'],r['sd'],k=='managed',json.loads(r['cost'])) for k in ('fixed','managed')}
            self.db.execute('UPDATE policy2000 SET result=?,available=? WHERE tf=? AND slot=?',(json.dumps(res),t,r['tf'],r['slot']))
    def profile(self,t):
        end=bucket(t-300000,1);start=end-30*V20_M
        rows=self.db.execute("SELECT * FROM profile2000 WHERE s>=? AND s<? AND grade IN ('strict','anchored_open') ORDER BY s",(start,end)).fetchall()
        d=defaultdict(lambda:[0.,0.]);width=None
        for r in rows:
            if width is None:width=r['bin']
            for px,v in json.loads(r['profile']):
                k=round(px/width)*width;d[k][0]+=v[0];d[k][1]+=v[1]
        out=dict(n=len(rows),total=30,start=start,end=end,levels=[],chart_levels=[],poc=None,vah=None,val=None)
        if not d:return out
        allpx=sorted(d);poc=max(allpx,key=lambda p:sum(d[p]));i=allpx.index(poc);lo=hi=i;total=sum(sum(v) for v in d.values());acc=sum(d[poc])
        while acc<.7*total and (lo>0 or hi<len(allpx)-1):
            a=sum(d[allpx[lo-1]]) if lo>0 else -1;b=sum(d[allpx[hi+1]]) if hi<len(allpx)-1 else -1
            if a>=b:lo-=1;acc+=a
            else:hi+=1;acc+=b
        # 가격 단위를 넓혀 최대 64개 구간으로 표시하되 체결이 없는 그룹은 만들지 않는다.
        first=round(allpx[0]/width);last=round(allpx[-1]/width)
        group_size=(last-first+64)//64 if len(allpx)>64 else 1
        chart={}
        for p in allpx:
            key=(round(p/width)-first)//group_size
            group=chart.setdefault(key,dict(lo=p-width/2,hi=p+width/2,volume=0.))
            group['hi']=p+width/2
            group['volume']+=sum(d[p])
        out.update(poc=poc,vah=allpx[hi],val=allpx[lo],chart_levels=list(chart.values()),
                   levels=[dict(price=p,buy=d[p][0],sell=d[p][1]) for p in sorted(d,key=lambda p:sum(d[p]),reverse=True)[:10]])
        return out
    def scoreboard(self,tf,h,t):
        # 방향 판단과 화면에서 같은 사전 예측의 최근 성과를 사용한다.
        key=(tf,h);cached=self.score_cache.get(key)
        if cached and 0<=t-cached[0]<30000:return cached[1]
        rows=self.db.execute('SELECT start,p,base,y,selected FROM forecast2000 WHERE tf=? AND horizon=? AND available<? AND y IN (0,1) ORDER BY start DESC LIMIT 2000',(tf,h,t)).fetchall()
        z=[(r,json.loads(r['p'])) for r in rows];board={}
        for name in (*V20_EXPERTS,'selected','research'):
            scores=[];last=None
            for r,ps in z:
                p=ps.get(r['selected'] if name=='selected' else name);b=r['base'];y=r['y']
                if p is None or b is None:continue
                if last is not None and last-r['start']<h*V20_M:continue
                last=r['start'];scores.append((p,y,b,r['start']))
                if len(scores)==V20_TRAIN_CAP:break
            n=len(scores);recent=scores[:max(20,n//3)];drift=bool(len(recent)>=20 and avg([(p-y)**2 for p,y,_,_ in recent])>avg([(b-y)**2 for _,y,b,_ in recent])+.01);bins=[[a for a in scores if min(4,int(a[0]*5))==i] for i in range(5)];ece=sum(len(g)*abs(avg([a[0] for a in g])-avg([a[1] for a in g])) for g in bins if g)/n if n else None;board[name]=dict(drift=drift,ece=ece,n=n,days=len({a[3]//86400000 for a in scores}),accuracy=avg([int((p>=.5)==bool(y)) for p,y,_,_ in scores]),brier=avg([(p-y)**2 for p,y,_,_ in scores]),base=avg([(b-y)**2 for _,y,b,_ in scores]))
        self.score_cache[key]=(t,board)
        return board
    def metrics(self,t):
        out={};models=self.snapshot.get('models',{})
        for tf in V20_TF:
            for h in V20_H:
                board=self.scoreboard(tf,h,t)
                latest=self.db.execute("SELECT * FROM forecast2000 WHERE tf=? AND horizon=? AND p!='{}' ORDER BY created DESC LIMIT 1",(tf,h)).fetchone();p=json.loads(latest['p']) if latest else {};sel=latest['selected'] if latest else None
                fresh=bool(latest and t<latest['start']+h*V20_M and t>=latest['created'])
                value=p.get('research',p.get(sel)) if fresh else None;rm=p.get('_research_model',sel);stage=p.get('_research_stage','historical' if sel else 'waiting')
                # A live verified label needs both the selected stream and the actual selected expert to pass.
                verified=bool(value is not None and sel and rm==sel and models.get(f'{tf}:{h}:{sel}',{}).get('ready') and v201_live_pass(board['selected']) and v201_live_pass(board[sel]))
                m=models.get(f'{tf}:{h}:{rm if rm in V20_EXPERTS else "combined"}',{});hist=models.get(f'{tf}:{h}:combined',{})
                reason='학습 데이터 대기' if not hist else hist.get('reason','학습 대기')
                if value is None and hist.get('n',0)>=V201_BASE_MIN:reason='신규 확정봉·사전 예측 등록 대기'
                if value is not None:reason='기준 빈도만 표시' if stage=='baseline' else '독립 검증 통과' if verified else m.get('reason','독립 평가 대기') if stage=='warmup' else '실시간 독립 검증 대기'
                degraded=bool(value is not None and (board.get(rm,{}).get('drift') or board['research']['drift'] or (stage=='historical' and not m.get('ready') and bool(m))))
                if degraded:reason='최근 성능 저하 또는 재검증 미통과 · 연구 전용';verified=False
                out[f'{tf}:{h}']=dict(p=value,selected=sel,display_model=rm,stage='verified' if verified else 'degraded' if degraded else stage if value is not None else 'waiting',reason=reason,at=latest['created'] if latest else None,valid_until=latest['start']+h*V20_M if latest else None,regime=latest['regime'] if latest else None,verified=verified,board=board,progress=dict(n=hist.get('n',0),days=hist.get('days',0),min_n=100,source=hist.get('source'),early_min=V201_MIN,baseline_min=V201_BASE_MIN),experts={name:{k:v for k,v in models.get(f'{tf}:{h}:{name}',{}).items() if k!='w'} for name in V20_EXPERTS})
        return out
    def policy_stats(self,t):
        rows=self.db.execute('SELECT result,side,tf,created FROM policy2000 WHERE available<? ORDER BY start DESC LIMIT 1500',(t,)).fetchall();pairs=[];excluded=0;fail=defaultdict(int)
        for r in rows:
            d=json.loads(r['result']);a,b=d['fixed'],d['managed']
            if a.get('net') is None or b.get('net') is None:excluded+=1;continue
            pairs.append((a['net'],b['net'],r['created'],a['status'],b['status']))
            if a['net']<0:fail[a['status']]+=1
        n=len(pairs);v={}
        for i,key in enumerate(('fixed','managed')):
            a=[r[i] for r in pairs];loss=-sum(x for x in a if x<0);v[key]=dict(n=n,win=avg([int(x>0) for x in a]),net=avg(a),pf=sum(x for x in a if x>0)/loss if loss else None,stress=avg([x-.0005 for x in a]))
        daily=defaultdict(list)
        for a,b,at,*_ in pairs:daily[at//86400000].append(b-a)
        ds=[avg(a) for a in daily.values()];mu=avg(ds);lower=mu-2*math.sqrt(sum((x-mu)**2 for x in ds)/(len(ds)-1)/len(ds)) if len(ds)>=5 else None
        return dict(policies=v,excluded=excluded,paired=n,days=len(ds),advantage=avg([b-a for a,b,*_ in pairs]),lower=lower,promoted=bool(n>=100 and lower is not None and lower>0 and v['managed']['pf'] is not None and v['managed']['pf']>=1.3),pending=self.db.execute('SELECT count(*) FROM policy2000 WHERE available IS NULL').fetchone()[0],failures=dict(fail))
    def tick(self,t):
        if self.e.execution11.disk_mode!='normal' or not self.e.execution11.writable(t):return
        if t-self.last_repair>=300000:
            self.last_repair=t;self.repair_n+=self.e.restore_local1311(t);self.e.fast_repair922(t,force=True)
            # Only derived, transient footprint bins are pruned; no price, labels, models or forecasts are deleted.
            self.db.execute('DELETE FROM profile2000 WHERE s<?',(t-24*3600000,))
        self.settle(t);self.register(t);self.db.commit();self.reversal_tick(t);self.last=t;self.error=''
    def state(self,t,tf,sr):
        if not self.cache or t-self.cache['at']>=30000:
            self.cache=dict(at=t,worker=self.worker,error=self.error,trained_at=self.snapshot.get('at'),live_trained_at=self.snapshot.get('live_at'),history_minutes=self.snapshot.get('minutes',0),forecast=self.metrics(t),profile=self.profile(t),policy=self.policy_stats(t),repair=self.repair_n,quality=self.e.fusion13.quality(t),pending=self.db.execute('SELECT count(*) FROM forecast2000 WHERE available IS NULL').fetchone()[0],excluded=dict(self.db.execute('SELECT y,count(*) FROM forecast2000 WHERE y<0 GROUP BY y')))
        out=dict(self.cache);levels=[];stats=self.snapshot.get('sr',{}).get(str(tf),{})
        for z in sr.get('levels',[]):
            q=dict(z);q['horizons']={}
            for h in V20_H:
                n,hit,bounce,brk=stats.get(f'{h}:{z["side"]}:{z["band"]}',[0,0,0,0]);ok=sr.get('fresh') and sr.get('continuous') and n>=V20_MIN;q['horizons'][str(h)]=dict(n=n,hit=hit/n if ok else None,hit_n=hit,bounce=bounce/hit if ok and hit>=V20_MIN else None,breakout=brk/hit if ok and hit>=V20_MIN else None)
            levels.append(q)
        out['active']=[dict(r) for r in self.db.execute('SELECT tf,side,strategy,start,td,sd FROM policy2000 WHERE available IS NULL AND start<=? ORDER BY start DESC LIMIT 8',(t,))];out['levels']=levels;out['connected']=bool(self.e.connected and self.e.ack and 0<=t-self.e.last<30000);out['macro_risk']=self.e.macro131.risk(t);out['macro_status']=v201_macro_status(self.e.macro131,t)
        # Cached evaluations remain useful, but expired or disconnected predictions must not display.
        out['forecast']={k:dict(v) for k,v in out['forecast'].items()}
        for v in out['forecast'].values():
            if not out['connected'] or not v.get('valid_until') or t>=v['valid_until']:
                v.update(p=None,verified=False,stage='waiting',reason='실시간 연결 대기' if not out['connected'] else '신규 확정봉·사전 예측 등록 대기' if v.get('progress',{}).get('n',0)>=V201_BASE_MIN else v.get('reason','학습 대기'))
        return out

async def terminal20_loop(e):
    x=e.terminal20;next_history=next_live=0;history={};live={};job=None;source=None
    try:
        while True:
            t=now()
            if job and job.done():
                try:
                    if source=='live':live=job.result();x.worker='실시간 확정 표본 학습 완료'
                    else:history=job.result();x.worker='과거 확정봉 비교 완료'
                    x.use_models(history,live)
                except Exception as ex:x.worker='학습 실패: '+type(ex).__name__
                job=None
            try:x.tick(t)
            except asyncio.CancelledError:raise
            except Exception as ex:e.db.rollback();x.error=type(ex).__name__+': '+str(ex)[:120];x.cache={}
            if not job and e.execution11.disk_mode=='normal':
                if t>=next_live:
                    source='live';next_live=t+V20_LIVE_REFRESH;x.worker='실시간 확정 표본 학습 중'
                    job=asyncio.create_task(asyncio.to_thread(v20_live_models,x.path,t))
                elif t>=next_history:
                    source='history';next_history=t+1800000;x.worker='과거 확정봉 비교 중'
                    job=asyncio.create_task(asyncio.to_thread(v20_history,x.path,e.research10.path,t))
            await asyncio.sleep(10)
    finally:
        if job:job.cancel()


# V40: independent, paper-only execution ledger. No private exchange API or live order route.
AUTO40_DEFAULT=dict(enabled=False,min_grade='A+',margin=20.,leverage=1,capital=1000.,daily_loss=2.,risk_pct=.5,managed=True,macro_strict=False)
AUTO40_ACTIVE=('waiting','open','suspended')
# Deliberately simplified isolated-margin research assumptions, not Bybit risk tiers.
AUTO401_MMR=.005
AUTO401_BUFFER=.001
AUTO401_FEE=.00055
AUTO401_SLIP=.0002

def liquidation401(entry,side,lev,fee=AUTO401_FEE):
    if not entry or not lev or lev<1:return None
    # Initial margin + linear unrealized PnL = assumed maintenance + exit fee.
    p=entry*(side-1/lev)/(side-AUTO401_MMR-fee)
    return p if p>0 and math.isfinite(p) else None

def size401(d,c,eq):
    p=float(d['limit']);risk=abs(p-d['sl'])+p*(2*AUTO401_FEE+AUTO401_SLIP)
    lev=c['leverage'];qty=max(0.,min(c['margin']*lev/p,eq*lev/p,eq*c['risk_pct']/100/risk))
    liq=liquidation401(p,d['side'],lev)
    safe=liq is None or d['side']*(d['sl']-liq)>p*AUTO401_BUFFER
    return dict(qty=qty,notional=qty*p,margin=qty*p/lev,leverage=lev,liquidation=liq,stop_safe=safe,stop_loss_est=qty*risk,entry_fee=qty*p*AUTO401_FEE,exit_fee=qty*d['tp']*AUTO401_FEE)

def rank40(d,vote,regime,bonus=0,regbonus=0):
    risk=d['side']*(d['limit']-d['sl'])/d['limit']; reward=d['side']*(d['tp']-d['limit'])/d['limit']; rr=(reward-.0013)/(risk+.0013)
    raw=sum(d['components'].get(k,0) for k in ('structure','sweep','cvd','zone','whale'))
    score=max(0,min(100,raw+(8 if d['side']*vote>0 else -5 if d['side']*vote<0 else 0)+(5 if rr>=2 else 0)-(5 if regime=='volatile' else 0)+bonus+regbonus))
    return int(score),('S' if score>=80 else 'A' if score>=60 else 'B' if score>=40 else 'C'),rr

# V40.2: independent fixed-reference cohort is screening evidence, NOT V40 execution win rate.
# Hard thresholds deliberately favor abstention. No synthetic outcomes or score-to-probability conversion.
AUTO402_MIN_N=30
AUTO402_MIN_REG=12
AUTO402_MIN_WIN=.65
AUTO402_MIN_TP=.60

def stats402(rows):
    nets=[float(r['net']) for r in rows];n=len(nets);wins=sum(x>0 for x in nets);tp=sum(r['status']=='TP' for r in rows)
    gain=sum(x for x in nets if x>0);loss=-sum(x for x in nets if x<0);p=wins/n if n else None
    z=1.96; lower=(p+z*z/(2*n)-z*math.sqrt(p*(1-p)/n+z*z/(4*n*n)))/(1+z*z/n) if n else None
    return dict(n=n,win=p,tp=tp/n if n else None,lower=lower,avg=avg(nets),pf=gain/loss if loss else None,no_loss=bool(n and loss==0 and gain>0),days=len({day40(r['s']) for r in rows}),recent_win=avg([float(x>0) for x in nets[:10]]),recent_avg=avg(nets[:10]))

def evidence402(db,t,cut,d,reg):
    # One 3-minute strategy-side reference result per signal, at most one per 30-minute block.
    # Verified tick outcome with funding available; only outcomes observable before signal close.
    rows=db.execute("""SELECT a.s,a.status,a.net,a.fees,a.slippage,a.available,a.entry,a.tp,a.lim,a.sl,b.regime
        FROM trade1100 a JOIN signal1100 b USING(s,tf,strategy,side)
        WHERE a.tf=3 AND a.strategy=? AND a.side=? AND b.tier='flow' AND a.policy='reference'
        AND a.available<? AND a.s<? AND a.s>=? AND a.entry IS NOT NULL AND a.net IS NOT NULL
        AND a.status IN ('TP','SL','timeout') ORDER BY a.available DESC,a.s DESC LIMIT 600""",
        (d['strategy'],d['side'],cut,cut,cut-30*86400000)).fetchall()
    cohorts={}
    for row in rows:
        r=dict(row);r['net']-=max(0.,2*AUTO401_FEE+AUTO401_SLIP-(r['fees']+r['slippage']))
        k=r['s']//1800000
        # Conservative representative of clustered signals, not a statistical independence claim.
        if k not in cohorts or r['net']<cohorts[k]['net']:cohorts[k]=r
    rows=sorted(cohorts.values(),key=lambda r:(r['available'],r['s']),reverse=True)[:120]
    a=stats402(rows);g=stats402([r for r in rows if r['regime']==reg]);why=[]
    if a['n']<AUTO402_MIN_N or a['days']<3:why.append('검증 표본/관측일 부족')
    else:
        if a['win']<AUTO402_MIN_WIN or a['tp']<AUTO402_MIN_TP or a['lower']<.50:why.append('과거 적중률 기준 미달')
        if a['avg']<=0 or not (a['no_loss'] or (a['pf'] is not None and a['pf']>=1.3)):why.append('비용 반영 손익 기준 미달')
        if a['recent_win']<.60 or a['recent_avg']<=0:why.append('최근 성능 저하')
    if g['n']<AUTO402_MIN_REG:why.append('동일 국면 표본 부족')
    elif g['win']<.60 or g['tp']<.55 or g['avg']<=0:why.append('동일 국면 성과 미달')
    return dict(overall=a,regime=g,ok=not why,reasons=why,source='V11 검증 틱 고정 연구 · V40 거래와 별도')

def compare_accuracy42(db, start, end):
    candidates = db.execute("""
        SELECT t.s,t.strategy,t.side,t.status,t.reason,t.entry,t.available,t.net,
               t.fees,t.slippage,b.regime
        FROM trade1100 t JOIN signal1100 b USING(s,tf,strategy,side)
        WHERE t.tf=3 AND b.tier='flow' AND t.policy='reference'
        AND t.s>=? AND t.s<?
        ORDER BY t.s,t.strategy,t.side
    """, (start-STEP, end-STEP)).fetchall()
    groups = {'전체 기준 신호': [], '기존 성과 필터': [], '동일 국면 강화 후보': []}
    missing = {}
    qualified = {name: 0 for name in groups}
    for row in candidates:
        cut = row['s'] + STEP
        evidence = evidence402(db, cut, cut, row, row['regime'])
        regime = evidence['regime']
        matched = ['전체 기준 신호']
        if evidence['ok']:
            matched.append('기존 성과 필터')
            if regime['n'] >= 30 and regime['lower'] >= .50:
                matched.append('동일 국면 강화 후보')
        for name in matched:
            qualified[name] += 1
        if (row['status'] not in ('TP', 'SL', 'timeout') or row['entry'] is None
                or row['net'] is None or row['available'] is None or row['available'] >= end):
            key = (row['reason'] or row['status'] if row['available'] is not None and row['available'] < end
                   else '평가 종료 시점까지 결과 없음')
            missing[key] = missing.get(key, 0) + 1
            continue
        result = dict(row)
        result['net'] -= max(0., 2*AUTO401_FEE + AUTO401_SLIP - row['fees'] - row['slippage'])
        for name in matched:
            groups[name].append(result)

    metrics = {}
    for name, rows in groups.items():
        stats = stats402(rows)
        metrics[name] = {'통과': qualified[name], '비용검증완료': stats['n'],
                         '승률': stats['win'] if stats['n'] >= 30 else None,
                         'TP도달률': stats['tp'] if stats['n'] >= 30 else None,
                         '평균순수익률': stats['avg'], 'Profit Factor': stats['pf'],
                         '관측손실없음': stats['no_loss']}
    return {'후보': len(candidates), '결과미포함': missing, '정책별': metrics}


def model_audit42(db,start,end):
    rows = db.execute("""
        SELECT s.tf,s.side,s.created,s.regime,s.context,
               t.status,t.entry,t.fill_ms,t.available,t.net
        FROM signal1100 s JOIN trade1100 t USING(s,tf,strategy,side)
        WHERE t.policy='reference' AND s.tf IN (1,3,5) AND s.created>=? AND s.created<?
          AND json_extract(s.context,'$.direction_audit42.at')=s.created
        ORDER BY s.created,s.tf,s.side,s.strategy
    """, (start,end)).fetchall()
    names = {'all':'전체 기록','price':'가격 AI','structure':'구조 AI','flow':'수급 AI',
             'combined':'종합 AI','pair':'연구 모델 합의','horizon':'15·60분 수급 확인','final':'최종 합의'}
    groups = defaultdict(dict)
    for row in rows:
        ctx = json.loads(row['context'])
        decision = ctx['direction_audit42']
        research = {k:z['research'] for k,z in decision['diagnostics'].items()}
        matching = ['all', *(k for k,v in research.items() if v==row['side'])]
        pool = [research.get(k) for k in ('price','structure','flow')]
        if pool.count(row['side'])>=2 and -row['side'] not in pool:
            matching.append('pair')
        if (ctx.get('horizon_research42') or {}).get('side')==row['side']:
            matching.append('horizon')
        if decision['side']==row['side']:
            matching.append('final')
        key=(row['tf'],row['side'],row['created']//300000)
        for model in matching:
            groups[('전체',model)].setdefault(key,row)
            groups[(row['regime'],model)].setdefault(key,row)

    out = {}
    for regime in sorted({'전체', *(g for g,_ in groups)}):
        out[regime] = {}
        for model,label in names.items():
            candidates = groups[(regime,model)].values()
            verified = [r for r in candidates if r['status'] in ('TP','SL','timeout')
                        and r['entry'] is not None and r['net'] is not None
                        and r['fill_ms'] is not None and r['fill_ms']>r['created']
                        and r['available'] is not None and r['fill_ms']<=r['available']<end]
            n = len(verified)
            out[regime][label] = dict(candidates=len(candidates),verified=n,
                tp=avg([r['status']=='TP' for r in verified]) if n>=30 else None,
                win=avg([r['net']>0 for r in verified]) if n>=30 else None,
                net=avg([r['net'] for r in verified]) if n>=30 else None)
    return dict(recorded=len(rows),regimes=out)


def day40(t):return (t+9*3600000)//86400000

class Auto40:
    def __init__(self,e,path):
        self.e=e;self.db=sqlite3.connect(Path(path).parent/'auto4000.sqlite3');self.db.row_factory=sqlite3.Row;self.db.execute('PRAGMA journal_mode=WAL');self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''CREATE TABLE IF NOT EXISTS cfg(k TEXT PRIMARY KEY,v TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS orders(id TEXT PRIMARY KEY, signal INTEGER, created INTEGER, side INTEGER, strategy TEXT, grade TEXT, score INTEGER, regime TEXT, plan TEXT, status TEXT, qty REAL, remain REAL, entry REAL, stop REAL, peak REAL, realized REAL DEFAULT 0, filled INTEGER, closed INTEGER, reason TEXT, last INTEGER, half INTEGER DEFAULT 0);
CREATE INDEX IF NOT EXISTS auto40_status ON orders(status);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY,at INTEGER,event TEXT,detail TEXT);
CREATE TABLE IF NOT EXISTS scans(s INTEGER PRIMARY KEY,at INTEGER,detail TEXT);
CREATE TABLE IF NOT EXISTS pnl(id INTEGER PRIMARY KEY,oid TEXT,at INTEGER,net REAL);
CREATE INDEX IF NOT EXISTS auto40_pnl_time ON pnl(at);''')
        self.ledger_issue=recovery_audit.paper_ledger(self.db)
        self.backup_at=0
        self.backup_error=''
        self.pnl_cache={};self.cfg=dict(AUTO40_DEFAULT);r=self.db.execute("SELECT v FROM cfg WHERE k='settings'").fetchone()
        if r:self.cfg.update(json.loads(r[0]))
        self.cfg['enabled']=False;self.save();self.active=self.load();self.last_tick=0;self.session=0;self.reason='재시작 · 자동진입 OFF';self.last_scan=0;self.error='';self.alerts=[]
        if self.active:
            if self.active['status']=='waiting':self.cancel(now(),'재시작 미체결 취소')
            else:self.suspend(now(),'재시작 중 가격 경로 미확인')
        self.db.commit()
    def load(self):
        r=self.db.execute("SELECT * FROM orders WHERE status IN ('waiting','open','suspended') ORDER BY created DESC LIMIT 1").fetchone();return dict(r) if r else None
    def save(self):self.db.execute("INSERT OR REPLACE INTO cfg VALUES('settings',?)",(json.dumps(self.cfg),));self.db.commit()
    def audit(self,t,event,detail):
        self.db.execute('INSERT INTO audit(at,event,detail) VALUES(?,?,?)',(t,event,json.dumps(detail,ensure_ascii=False,allow_nan=False)))
    def update(self,**kw):
        if not self.active:return
        self.db.execute('UPDATE orders SET '+','.join(k+'=?' for k in kw)+' WHERE id=?',(*kw.values(),self.active['id']));self.active.update(kw)
    def note(self,t,event,reason):
        self.audit(t,event,{'id':self.active['id'] if self.active else None,'reason':reason});self.alerts.append('V40 모의매매 · '+event+'\n'+reason)
    def cancel(self,t,reason):
        if self.active and self.active['status']=='waiting':
            self.update(status='cancelled',closed=t,reason=reason);self.note(t,'미체결 취소',reason);self.db.commit();self.active=None
    def suspend(self,t,reason):
        if self.active and self.active['status']=='waiting':self.cancel(t,reason)
        if self.active and self.active['status']=='open':
            self.update(status='suspended',reason=reason);self.note(t,'관측 중단',reason);self.db.commit()
        if self.cfg['enabled']:self.cfg['enabled']=False;self.save()
        self.reason=reason
    def connected(self,t):
        return bool(self.e.connected and self.e.ack and 0<=t-self.e.last<15000 and 0<=t-self.e.live.get('ts',0)<15000)
    def equity(self):
        if 'total' not in self.pnl_cache:self.pnl_cache['total']=float(self.db.execute('SELECT coalesce(sum(net),0) FROM pnl').fetchone()[0])
        return self.cfg['capital']+self.pnl_cache['total']
    def day_net(self,t):
        day=day40(t)
        if self.pnl_cache.get('day')!=day:self.pnl_cache.update(day=day,net=float(self.db.execute('SELECT coalesce(sum(net),0) FROM pnl WHERE at>=?',(day*86400000-9*3600000,)).fetchone()[0]))
        return self.pnl_cache['net']
    def unrealized(self,p):
        a=self.active
        return a['side']*(p-a['entry'])*a['remain']-p*a['remain']*json.loads(a['plan'])['fee'] if a and a['entry'] and p else 0.
    def blocked(self,t):
        if self.ledger_issue:return self.ledger_issue
        if not self.connected(t):return '실시간 체결 연결 대기'
        if self.e.execution11.disk_mode!='normal':return '저장 공간 보호'
        if self.e.macro131.risk(t):return '경제 발표 위험 구간'
        if self.cfg['macro_strict'] and '위험 판단 불가' in v201_macro_status(self.e.macro131,t):return '경제 일정 미확보'
        start=self.equity()-self.day_net(t)
        if start<=0 or self.day_net(t)<=-start*self.cfg['daily_loss']/100:return '일일 손실 제한'
        if self.equity()<=0:return '모의 잔고 부족'
        return ''
    def configure(self,values,t):
        if not isinstance(values,dict):raise ValueError('설정 형식')
        if set(values)-set(AUTO40_DEFAULT):raise ValueError('지원하지 않는 설정')
        c=dict(self.cfg);c.update(values)
        for k,lo,hi in [('margin',1,100000),('leverage',1,100),('capital',100,1000000),('daily_loss',.1,10),('risk_pct',.05,2)]:
            v=c[k]
            if isinstance(v,bool) or not isinstance(v,(int,float)) or not math.isfinite(v) or not lo<=v<=hi:raise ValueError({'margin':'증거금','leverage':'모의 레버리지','capital':'초기 모의자본','daily_loss':'일일 손실 제한','risk_pct':'거래당 위험 한도'}[k]+f' 허용 범위: {lo}~{hi}')
        if int(c['leverage'])!=c['leverage']:raise ValueError('레버리지 정수')
        if c['min_grade'] not in ('A+','A','S'):raise ValueError('등급 오류')
        for k in ('enabled','managed','macro_strict'):
            if type(c[k]) is not bool:raise ValueError(k+' 형식 오류')
        if c['capital']!=self.cfg['capital'] and self.db.execute('SELECT 1 FROM orders LIMIT 1').fetchone():raise ValueError('기존 장부의 초기자본 변경 금지')
        if c['enabled'] and self.ledger_issue:raise ValueError(self.ledger_issue)
        if c['enabled'] and self.active and self.active['status']=='suspended':raise ValueError('중단 포지션 먼저 정리')
        self.cfg=c;self.save();self.audit(t,'설정 변경',c)
        if not c['enabled']:self.cancel(t,'자동진입 OFF')
        self.db.commit()
    def stats(self,strategy=None,side=None,regime=None,version402=False):
        clauses=["status='closed'", "reason NOT IN ('관측 중단 수동 정리','비상 청산')"];args=[]
        if version402:clauses.append("json_extract(plan,'$.gate402.ok')=1")
        for k,v in [('strategy',strategy),('side',side),('regime',regime)]:
            if v is not None:clauses.append(k+'=?');args.append(v)
        rows=self.db.execute('SELECT realized,reason FROM orders WHERE '+' AND '.join(clauses)+' ORDER BY closed DESC LIMIT 120',args).fetchall();nets=[r[0] for r in rows];gain=sum(x for x in nets if x>0);loss=-sum(x for x in nets if x<0)
        return dict(n=len(nets),win=sum(x>0 for x in nets),loss=sum(x<0 for x in nets),sl=sum(r[1]=='SL' for r in rows),avg=sum(nets)/len(nets) if nets else None,pf=gain/loss if loss else None,recent=sum(nets[:20]),tp=sum(r[1]=='TP' for r in rows))
    def losses402(self,t,strategy=None,side=None):
        args=[t];q="SELECT realized,closed FROM orders WHERE status='closed' AND closed<=? AND reason NOT IN ('관측 중단 수동 정리','비상 청산')"
        if strategy is not None:q+=' AND strategy=? AND side=?';args.extend((strategy,side))
        rows=self.db.execute(q+' ORDER BY closed DESC, id DESC LIMIT 3',args).fetchall();n=0
        for r in rows:
            if r['realized']>=0:break
            n+=1
        until=(rows[0]['closed']+(6*3600000 if strategy is not None else 30*60000)) if rows and n>=(2 if strategy is not None else 3) else 0
        return dict(streak=n,until=until,blocked=t<until)
    def gate402(self,d,rs,market,htfs,t,cut,decision):
        side=d['side'];why=[];atr=market.get('atr');ref=rs[-1]['c'];p=self.e.live.get('price');reg=market['regime']
        if side != decision['side']:why.append('가격·구조·수급 방향 합의 미충족')
        if d['grade'] not in {'A+':('A','S'),'A':('A',),'S':('S',)}[self.cfg['min_grade']]:why.append('등급 미달')
        if d['score40']<70:why.append('적중률 우선 점수 70 미만')
        if reg!=('up' if side==1 else 'down'):why.append('추세 국면 불일치')
        if htfs.get(5)!=side or htfs.get(15)!=side or htfs.get(60)==-side or htfs.get(240)==-side:why.append('5·15분 방향 합의 부족/상위 역추세')
        if d['coverage']<4 or not all(r['flow_ok'] for r in rs[-4:]) or market.get('cvd') is None or side*market['cvd']<.04:why.append('최근 4봉 실측 수급 합의 부족')
        if side*(rs[-1]['c']-rs[-1]['o'])<=0 or side*(ref-rs[-2]['c'])<=0:why.append('확정봉 방향 불일치')
        if d['projected'] or d['rr']<1.2:why.append('실제 목표/비용 손익비 부족')
        if not atr or not .8<=abs(d['limit']-d['sl'])/atr<=2.5 or abs(d['tp']-d['limit'])/atr>3:why.append('ATR 손절/목표 거리 제한')
        if not p or side*(p-d['limit'])<=0 or (atr and abs(p-ref)>.5*atr):why.append('현재가 이탈/즉시 체결 위험')
        if not size401(d,self.cfg,self.equity())['stop_safe']:why.append('모의 청산 경계 위험')
        loss=self.losses402(t,d['strategy'],side)
        if loss['blocked']:why.append('전략 연속 손실 6시간 중지')
        ev=evidence402(self.e.db,t,cut,d,reg);why.extend(ev['reasons'])
        return dict(ok=not why,reasons=why,evidence=ev,loss=loss)
    def scan(self,t):
        if self.active and self.active['status']=='waiting'  and t>=json.loads(self.active['plan'])['expires']:self.cancel(t,'지정가 유효시간 종료')
        if self.active and self.active['status'] in ('waiting','open') and (not self.connected(t) or (self.session and self.session!=self.e.since)):
            if self.active['status']=='waiting':self.cancel(t,'체결 연결 중단')
            else:self.suspend(t,'체결 연결 중단')
        if not self.connected(t):self.reason='실시간 체결 연결 대기';return
        if self.active and self.active['status']=='waiting' and self.blocked(t):self.cancel(t,'진입 제한 · '+self.blocked(t))
        # Confirmed bars only; wait 16 seconds after exchange close. Never replay old signals into orders.
        cut=bucket(t-16000,3);s=cut-STEP
        if t>=cut+STEP:return
        if self.db.execute('SELECT 1 FROM scans WHERE s=?',(s,)).fetchone():return
        rs=self.e.contiguous(3,cut,100)
        if len(rs)<30:self.reason='연속 3분봉 '+str(len(rs))+'/30';return
        market=market930(rs,3);reg=market['regime'];vote=0;known=0;htfs={}
        for tf in (5,15,60,240):
            h=self.e.contiguous(tf,cut,100)
            if len(h)>=30:
                htfs[tf]=int((structure(h) or {}).get('trend',0) or 0);vote+=htfs[tf];known+=1
        if self.active and self.active['status']=='waiting' and json.loads(self.active['plan']).get('gate402') and (reg!=('up' if self.active['side']==1 else 'down') or htfs.get(5)!=self.active['side'] or htfs.get(15)!=self.active['side'] or htfs.get(60)==-self.active['side'] or htfs.get(240)==-self.active['side']):self.cancel(t,'확정봉 추세 무효 · 미체결 취소')
        candidates=[]
        decision = self.e.terminal20.direction_consensus42(3,t)
        for side in (1,-1):
            for d in setups915(rs,3,side):
                st=self.stats(d['strategy'],side);rg=self.stats(d['strategy'],side,reg)
                bonus=(8 if st['avg']>0 and st['pf'] is not None and st['pf']>=1.3 and st['recent']>0 else -8 if st['avg']<0 else 0) if st['n']>=30 else 0
                rb=(4 if rg['avg']>0 else -4) if rg['n']>=30 else 0
                score,grade,rr=rank40(d,vote,reg,bonus,rb)
                d.update(score40=score,grade=grade,rr=rr,regime=reg,htf=vote,htf_n=known,stats=st,signal=s)
                d['gate402']=self.gate402(d,rs,market,htfs,t,cut,decision);candidates.append(d)
        candidates.sort(key=lambda d:(not d['gate402']['ok'],-(d['gate402']['evidence']['overall']['lower'] or 0),-d['score40'],-d['rr'],d['strategy']))
        allowed=[d for d in candidates if d['gate402']['ok']]
        reason=self.blocked(t) or ('자동진입 OFF' if not self.cfg['enabled'] else '기존 모의 주문 진행' if self.active else '연속 순손실 3회 · 30분 중지' if self.losses402(t)['blocked'] else '적중률 우선 보류 · '+(' / '.join(candidates[0]['gate402']['reasons'][:2]) if candidates else '신호 없음') if not allowed else '')
        if not reason and any(d['side']!=allowed[0]['side'] for d in allowed):reason='반대 적격 신호 충돌'
        prev=self.db.execute('SELECT max(signal) FROM orders').fetchone()[0]
        if not reason and prev is not None and s-prev<4*STEP:reason='대표 신호 간격 4봉'
        if not reason and not size401(allowed[0],self.cfg,self.equity())['stop_safe']:reason='모의 청산가와 손절가 간격 부족 · 신규 진입 차단'
        detail=dict(s=s,regime=reg,vote=vote,htf_n=known,htfs=htfs,candidates=[{k:d[k] for k in ('strategy','side','grade','score40','rr','limit','tp','sl','coverage','projected','stats','gate402')} for d in candidates[:20]],reason=reason or '모의 주문 생성')
        try:
            self.db.execute('INSERT INTO scans VALUES(?,?,?)',(s,t,json.dumps(detail,ensure_ascii=False,allow_nan=False)))
            if not reason:
                d=allowed[0];eq=self.equity();fee=AUTO401_FEE;slip=AUTO401_SLIP;size=size401(d,self.cfg,eq);qty=size['qty']
                if qty>0 and math.isfinite(qty):
                    oid=f'40:{s}:{d["side"]}:{d["strategy"]}';plan=dict(d,fee=fee,slip=slip,expires=t+2*STEP,managed=self.cfg['managed'],initial_r=abs(d['limit']-d['sl']),sizing401=size,funding401=dict(status='pending',net=0.,next=None,events=0))
                    self.db.execute('INSERT INTO orders(id,signal,created,side,strategy,grade,score,regime,plan,status,qty,remain,stop,peak,last) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(oid,s,t,d['side'],d['strategy'],d['grade'],d['score40'],reg,json.dumps(plan,allow_nan=False),'waiting',qty,qty,d['sl'],d['limit'],t));self.active=self.load();self.session=self.e.since;self.last_tick=0;self.note(t,'지정가 대기',f'{d["grade"]} {"LONG" if d["side"]==1 else "SHORT"} · {d["limit"]:.2f} / TP {d["tp"]:.2f} / SL {d["sl"]:.2f}')
            self.db.execute('DELETE FROM scans WHERE s<?',(t-7*86400000,));self.db.execute('DELETE FROM audit WHERE at<?',(t-30*86400000,));self.db.commit()
        except Exception:self.db.rollback();self.active=self.load();raise
        self.reason=detail['reason']
    def funding_obs401(self,t,boundary=None):
        db=getattr(self.e,'db',None)
        if db is None:return None
        if boundary is None:
            return db.execute('SELECT next,rate,mark,observed FROM funding1100 WHERE observed<=? AND observed>=? AND next>? ORDER BY observed DESC LIMIT 1',(t,t-180000,t)).fetchone()
        return db.execute('SELECT next,rate,mark,observed FROM funding1100 WHERE next=? AND observed>=? AND observed<? ORDER BY observed DESC LIMIT 1',(boundary,boundary-180000,boundary)).fetchone()
    def funding_tick401(self,t,plan):
        f=plan.get('funding401');a=self.active
        if not f or f['status']=='pending':return
        if not f.get('next'):
            if t-getattr(self,'fund_retry401',0)<15000:return
            self.fund_retry401=t
            q=self.funding_obs401(t)
            if q:f['next']=q[0];self.update(plan=json.dumps(plan,allow_nan=False));self.db.commit()
            return
        if t<f['next']:return
        due=f['next'];q=self.funding_obs401(t,due)
        if q is not None:
            net=-a['side']*q[1]*q[2]*a['remain'];f['net']+=net;f['events']+=1
            self.db.execute('INSERT INTO pnl(oid,at,net) VALUES(?,?,?)',(a['id'],due,net));self.pnl_cache.clear();self.update(realized=a['realized']+net)
            self.audit(t,'펀딩 추정 반영',dict(id=a['id'],boundary=due,net=net,rate=q[1]))
        else:f['status']='unknown'
        q=self.funding_obs401(t);f['next']=q[0] if q else None
        if not q:f['status']='unknown'
        self.update(plan=json.dumps(plan,allow_nan=False));self.db.commit()
    def exit_part(self,t,p,qty,reason,final):
        a=self.active;plan=json.loads(a['plan']);net=a['side']*(p-a['entry'])*qty-p*qty*plan['fee'];self.db.execute('INSERT INTO pnl(oid,at,net) VALUES(?,?,?)',(a['id'],t,net));self.pnl_cache.clear();self.update(remain=0. if final else a['remain']-qty,realized=a['realized']+net,last=t,**(dict(status='closed',closed=t,reason=reason) if final else dict(half=1)))
        self.note(t,reason,f'모의 체결 {p:.2f} · 비용 반영 {net:+.4f} USDT');self.db.commit()
        if final:self.active=None
    def tick(self,ts,p,received):
        a=self.active
        if not a or a['status']=='suspended':return
        if ts<a['created'] or ts<self.last_tick:return
        if not self.e.connected or not self.e.ack or self.e.since!=self.session or abs(received-ts)>5000 or (self.last_tick and ts-self.last_tick>15000):
            if a['status']=='waiting':self.cancel(received,'체결 관측 공백')
            else:self.suspend(received,'체결 관측 공백')
            return
        self.last_tick=ts;plan=json.loads(a['plan']);side=a['side']
        if a['status']=='waiting':
            if received>=plan['expires'] or not self.cfg['enabled']:self.cancel(received,'진입 제한 또는 유효시간 종료');return
            if side*(p-plan['limit'])<0:
                block=self.blocked(received)
                if block:self.cancel(received,block);return
                entry=plan['limit'];fee=entry*a['qty']*plan['fee'];f=plan.get('funding401');q=self.funding_obs401(ts) if f else None
                if f:
                    f.update(status='estimated' if q else 'unknown',next=q[0] if q else None);self.update(plan=json.dumps(plan,allow_nan=False))
                self.db.execute('INSERT INTO pnl(oid,at,net) VALUES(?,?,?)',(a['id'],received,-fee));self.pnl_cache.clear();self.update(status='open',entry=entry,filled=received,last=ts,realized=-fee);self.note(received,'모의 진입',f'{entry:.2f} · 수량 {a["qty"]:.8f}');self.db.commit()
            else:return
        self.funding_tick401(ts,plan)
        liq=plan.get('sizing401',{}).get('liquidation')
        if liq is not None and side*(p-liq)<=0:
            self.exit_part(received,p*(1-side*plan['slip']),a['remain'],'모의 청산 경계 통과',True);self.cfg['enabled']=False;self.save();return
        # Adverse gap through stop uses observed price, never optimistic stop price.
        if side*(p-a['stop'])<=0:self.exit_part(received,p*(1-side*plan['slip']),a['remain'],'SL',True);return
        start=self.equity()-self.day_net(received)
        if self.day_net(received)+self.unrealized(p)<=-start*self.cfg['daily_loss']/100:
            self.exit_part(received,p*(1-side*plan['slip']),a['remain'],'일일 손실 제한',True);self.cfg['enabled']=False;self.save();return
        if side*(p-plan['tp'])>0:self.exit_part(received,plan['tp'],a['remain'],'TP',True);return
        if received-a['filled']>=3600000:self.exit_part(received,p*(1-side*plan['slip']),a['remain'],'시간 종료',True);return
        if plan['managed']:
            r=plan['initial_r'];halfpx=a['entry']+side*r
            if not a['half'] and side*(p-halfpx)>0:
                self.exit_part(received,halfpx,a['remain']/2,'분할 익절',False)
                be=a['entry']*(1+side*2*plan['fee']);self.update(stop=max(a['stop'],be) if side==1 else min(a['stop'],be),peak=p);self.db.commit()
            elif a['half'] and side*(p-a['peak'])>0:
                stop=p-side*r
                if side*(stop-a['stop'])>=max(r*.05,p*.00001):self.update(peak=p,stop=stop);self.db.commit()
    def emergency(self,t):
        self.cfg['enabled']=False;self.save()
        if not self.active:return
        if self.active['status']=='waiting':self.cancel(t,'비상 취소');return
        if not self.connected(t):raise ValueError('현재 체결가 미확보 · 포지션 보존')
        a=self.active;reason='관측 중단 수동 정리' if a['status']=='suspended' else '비상 청산';plan=json.loads(a['plan'])
        if a['status']=='suspended' and plan.get('funding401'):
            plan['funding401']['status']='unknown';self.update(plan=json.dumps(plan,allow_nan=False));self.db.commit()
        elif a['status']=='open':self.funding_tick401(self.e.live['ts'],plan)
        p=self.e.live['price']*(1-a['side']*plan['slip']);self.exit_part(t,p,a['remain'],reason,True)
    def history401(self):
        rows=[]
        for r in self.db.execute('SELECT id,side,strategy,grade,status,realized,reason,closed,plan FROM orders ORDER BY created DESC LIMIT 20'):
            a=dict(r);p=json.loads(a.pop('plan'));sz=p.get('sizing401');f=p.get('funding401')
            a['roe']=100*a['realized']/sz['margin'] if sz and sz['margin']>0 and a['status']=='closed' else None
            a['funding_status']=f['status'] if f else 'legacy';a['funding_net']=f['net'] if f else None;rows.append(a)
        return rows
    def board4021(self,t):
        # Read-only evidence, independent of whether a signal exists. Cache by confirmed cut.
        cut=bucket(t-16000,3)
        old=getattr(self,'_board4021',None)
        if old and old['cut']==cut and 0<=t-old['at']<60000:return old
        rs=self.e.contiguous(3,cut,100)
        regime=market930(rs,3)['regime'] if len(rs)>=30 else None
        items=[]
        for strategy in STRATEGIES915:
            for side in (1,-1):
                ev=evidence402(self.e.db,t,cut,dict(strategy=strategy,side=side),regime)
                items.append(dict(strategy=strategy,side=side,**ev))
        out=dict(at=t,cut=cut,regime=regime,items=items)
        self._board4021=out
        return out
    def state(self,t):
        r=self.db.execute('SELECT detail FROM scans ORDER BY s DESC LIMIT 1').fetchone();a=self.active
        scan=json.loads(r[0]) if r else None
        candidate=next((d for d in (scan or {}).get('candidates',[]) if d.get('gate402',{}).get('ok') and d['grade'] in {'A+':('A','S'),'A':('A',),'S':('S',)}[self.cfg['min_grade']]),None)
        preview=dict(candidate=candidate,**size401(candidate,self.cfg,self.equity())) if candidate else None
        pos=None
        if a:
            plan=json.loads(a['plan']);sz=plan.get('sizing401');p=self.e.live.get('price') if self.connected(t) and a['status']=='open' else None
            if sz:
                used=sz['margin'];liq=sz['liquidation'];un=self.unrealized(p) if p else None
                pos=dict(leverage=sz['leverage'],margin=used,notional=sz['notional'],liquidation=liq,remaining_notional=a['remain']*p if p else None,roe=100*(a['realized']+un)/used if un is not None and used>0 else None,liq_distance=100*a['side']*(p-liq)/p if liq is not None and p else None,funding=plan.get('funding401'),entry_fee=a['qty']*(a['entry'] or plan['limit'])*plan['fee'],estimated_exit_fee=a['remain']*p*plan['fee'] if p else None)
        return dict(version='V40.2.1-paper',board4021=self.board4021(t),accuracy402=dict(loss=self.losses402(t),actual=self.stats(),new=self.stats(version402=True),min_n=AUTO402_MIN_N,min_reg=AUTO402_MIN_REG,min_win=AUTO402_MIN_WIN,min_tp=AUTO402_MIN_TP),preview401=preview,position401=pos,mode='PAPER_ONLY' ,settings=self.cfg,reason=self.reason,error=self.error,connected=self.connected(t),equity=self.equity(),day_net=self.day_net(t),unrealized=self.unrealized(self.e.live.get('price')) if self.connected(t) else None,active=dict(a,plan=json.loads(a['plan'])) if a else None,scan=json.loads(r[0]) if r else None,history=self.history401(),strategies={k:self.stats(k) for k in STRATEGIES915},audit=[dict(x) for x in self.db.execute('SELECT at,event,detail FROM audit ORDER BY id DESC LIMIT 12')],macro=v201_macro_status(self.e.macro131,t))

async def auto40_loop(e):
    while True:
        try:
            if e.execution11.writable(now()):e.auto40.scan(now())
            else:e.auto40.suspend(now(),'저장 공간 부족')
            while e.auto40.alerts:
                e.queue(e.auto40.alerts.pop(0));e.db.commit()
            e.auto40.error=''
        except asyncio.CancelledError:raise
        except Exception as ex:
            e.auto40.db.rollback();e.auto40.pnl_cache.clear();e.auto40.active=e.auto40.load();e.auto40.cfg['enabled']=False;e.auto40.error=type(ex).__name__+': '+str(ex)[:100]
        await asyncio.sleep(2)


async def ledger_backup_loop(e):
    paper=e.auto40
    while True:
        if e.execution11.writable(now()) and e.execution11.disk_mode=='normal':
            try:
                paper.ledger_issue=recovery_audit.paper_ledger(paper.db)
                source=Path(paper.db.execute('PRAGMA database_list').fetchone()[2])
                target=source.with_name('auto4000.backup.sqlite3')
                t=now()
                age=t-int(target.stat().st_mtime*1000) if target.is_file() else 86400000
                if age>=86400000:
                    await asyncio.to_thread(recovery_audit.backup,source,target)
                paper.backup_at=int(target.stat().st_mtime*1000)
                paper.backup_error=''
            except (OSError,sqlite3.Error) as error:
                paper.backup_error=type(error).__name__
        await asyncio.sleep(300)

AUTO40_PAGE=r'''<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><title>SMC V40 · 모의 자동매매</title><style>
:root{color-scheme:dark;font-family:system-ui,-apple-system,sans-serif;background:#0b111b;color:#e5edf8}*{box-sizing:border-box}body{margin:0 auto;max-width:680px;padding:14px 12px calc(30px + env(safe-area-inset-bottom));font-size:13px}h1{font-size:20px;margin:0}h2{font-size:15px;margin:0 0 10px}a{color:#a8c9ff}article{background:#121c29;border:1px solid #263548;border-radius:13px;padding:12px;margin:10px 0}small,.muted{color:#a8b6c9}.row{display:flex;justify-content:space-between;align-items:center;gap:8px}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.metric{background:#192535;padding:9px;border-radius:8px}.metric b{display:block;font-size:19px;margin-top:4px}.up{color:#39d9b4}.dn{color:#fb8295}.warn{color:#e6b66a}input,select,button{font:inherit;font-size:16px;border:1px solid #394a61;border-radius:8px;background:#172638;color:#e5edf8;min-height:44px;padding:8px;width:100%}label{display:block;min-width:0}label span{display:block;margin:0 0 4px;color:#b8c7d8;font-size:12px}button{cursor:pointer;font-weight:700}button:disabled{opacity:.45}button.primary{background:#155e56}button.danger{background:#6b2637}table{width:100%;border-collapse:collapse;table-layout:fixed;font-size:12px}td,th{text-align:left;padding:8px 3px;border-bottom:1px solid #263548;overflow-wrap:anywhere}td:last-child,th:last-child{text-align:right}p{margin:7px 0;overflow-wrap:anywhere}details summary{cursor:pointer;min-height:32px}pre{white-space:pre-wrap;word-break:break-word;font-size:11px} .status{font-weight:700;color:#e6b66a}.tiny{font-size:11px}.levquick{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:5px;margin:10px 0}.levquick button{font-size:13px;padding:5px;min-height:40px}#pos401[hidden]{display:none}#preview401{display:block;margin-top:5px;line-height:1.6}
.acc4021{table-layout:fixed}.acc4021 th,.acc4021 td{white-space:normal;overflow-wrap:anywhere;vertical-align:top}.acc4021 th:first-child{width:28%}.acc4021 th:nth-child(2){width:27%}.acc4021 th:last-child{width:45%}#accuracy4021 small{overflow-wrap:anywhere}#accuracy4021 select{width:auto;max-width:110px}</style></head><body><div class="row"><h1>SmartMoney V40.2.1</h1><a href="/">기존 차트</a></div><p class="warn">PAPER ONLY · 실거래 주문 없음 · BTCUSDT 3분 · <a href="#accuracy4021">적중률 검증 바로가기</a></p><article><div class="row"><h2>자동매매 상태</h2><b id="status" class="status">연결 중</b></div><div class="grid"><div class="metric"><small>모의 자산 USDT</small><b id="equity">—</b></div><div class="metric"><small>오늘 실현손익</small><b id="pnl">—</b></div></div><p id="reason" class="muted">—</p><p id="macro" class="muted">—</p><p id="active">—</p><div class="grid" id="pos401" hidden><div class="metric"><small>진입 증거금 · 배율</small><b id="margin401">—</b></div><div class="metric"><small>총 평가 ROE (추정)</small><b id="roe401">—</b></div><div class="metric"><small>모의 청산 경계</small><b id="liq401">—</b></div><div class="metric"><small>청산 경계 거리</small><b id="distance401">—</b></div></div><p class="muted tiny" id="cost401"></p><div class="grid"><button id="off">자동진입 OFF</button><button id="emergency" class="danger">모의 비상 정리</button></div><p class="tiny muted">OFF는 신규 진입만 차단. 이미 진입한 포지션은 관측 가능한 동안 관리. 재시작·수신 공백 시 중단 상태로 보존.</p></article><article id="accuracy4021"><div class="row"><h2>적중률 검증</h2><span class="muted tiny">V40.2.1</span></div><div class="grid"><div class="metric"><small>전체 모의 순익 적중률</small><b id="accAll4021">—</b><small id="accAllN4021">수집 대기</small></div><div class="metric"><small>V40.2 이후 순익 적중률</small><b id="accNew4021">—</b><small id="accNewN4021">수집 대기</small></div><div class="metric"><small>V40.2 이후 TP 종료율</small><b id="accTP4021">—</b><small id="accTPN4021">수집 대기</small></div><div class="metric"><small>V40.2 이후 SL 종료</small><b id="accSL4021">—</b><small id="accSLN4021">수집 대기</small></div></div><p id="accState4021" class="muted tiny">검증 데이터 요청 중</p><div class="row"><h2>전략별 과거 검증</h2><select id="accSide4021" aria-label="검증 방향"><option value="all">전체</option><option value="1">LONG</option><option value="-1">SHORT</option></select></div><p class="tiny muted">신호가 없어도 모든 전략의 롱·숏 표본을 표시합니다. 순익 65% · TP 60% · 전체 30건 · 동일 국면 12건 등 기존 기준 적용.</p><table class="acc4021"><thead><tr><th>전략 / 방향</th><th>순익 / TP</th><th>연구 판정</th></tr></thead><tbody id="accBoard4021"><tr><td colspan="3">데이터 요청 중</td></tr></tbody></table><p class="tiny muted">고정형 검증 틱 연구와 동적 모의 거래 성과는 별개. 연구 통과는 주문 허용을 의미하지 않음. 표본 부족·펀딩 미확보 등으로 제외될 수 있음. 최근 30일 연구 및 장부 최근 최대 120건 기준.</p></article><article><h2>최근 자체 신호</h2><p id="reg" class="muted">—</p><table><thead><tr><th>전략 / 방향</th><th>등급 / 점수</th><th>순손익비</th></tr></thead><tbody id="signals"></tbody></table><p class="tiny muted">A/S 점수는 승률 아님. 70점 이상 · 검증 틱 순익 적중 65%·TP 60% 이상 · 같은 국면 12건 이상 · 5/15분 방향 합의 필수.</p><p id="quality402" class="warn"></p><table><thead><tr><th>후보</th><th>연구 순익 / TP</th><th>판정 / 표본</th></tr></thead><tbody id="gates402"></tbody></table><p class="tiny muted">V11 고정 연구 표본은 V40 주문과 별도. 30분 군집 보수 집계 · 과거 성과이며 미래 확률 아님.</p></article><article><h2>지지·저항 · 30분 도달률</h2><table><thead><tr><th>레벨</th><th>강도</th><th>도달 / 표본</th></tr></thead><tbody id="levels"></tbody></table><p class="tiny muted">강도와 도달 확률은 별개. 표본 부족 시 —.</p></article><article><h2>자동매매 설정</h2><div class="grid"><label><span>최소 등급</span><select id="min_grade"><option value="A+">A 이상</option><option value="A">A만</option><option value="S">S만</option></select></label><label><span>1회 증거금 USDT</span><input id="margin" type="number" min="1" max="100000" step="1"></label><label><span>레버리지 (모의)</span><input id="leverage" type="number" min="1" max="100" step="1"></label><label><span>일일 손실 제한 %</span><input id="daily_loss" type="number" min="0.1" max="10" step="0.1"></label><label><span>거래당 위험 한도 %</span><input id="risk_pct" type="number" min="0.05" max="2" step="0.05"></label><label><span>초기 모의자본</span><input id="capital" type="number" min="100" max="1000000" step="1"></label><label><span>청산 관리</span><select id="managed"><option value="true">동적 관리</option><option value="false">고정 TP/SL</option></select></label><label><span>경제 일정 미확보</span><select id="macro_strict"><option value="false">모의 허용</option><option value="true">진입 차단</option></select></label></div><div class="levquick" aria-label="모의 레버리지 빠른 선택"><button data-lev="10">10x</button><button data-lev="20">20x</button><button data-lev="25">25x</button><button data-lev="50">50x</button><button data-lev="100">100x</button></div><p class="warn tiny">고배율은 작은 가격 변화로도 증거금 손실이 커짐. 모의 청산 경계와 손절이 너무 가까우면 진입 차단.</p><div class="metric"><small>설정상 최대 명목금액 / 위험 제한 적용 전</small><b id="notional401">—</b><small id="preview401">후보 대기</small></div><p id="message" role="status" class="warn"></p><div class="grid"><button id="save">설정 저장</button><button id="on" class="primary">모의 자동진입 ON</button></div></article><article><h2>모의 거래 이력</h2><table><thead><tr><th>전략 / 등급</th><th>상태</th><th>실현 USDT / ROE</th></tr></thead><tbody id="history"></tbody></table></article><article><details><summary>전략 성과 · 최근 120건 이내 (펀딩 추정/미확보 혼합)</summary><table><thead><tr><th>전략</th><th>승 / 표본</th><th>평균 순익</th></tr></thead><tbody id="stats"></tbody></table></details><details><summary>감사 기록</summary><pre id="audit"></pre></details></article><p class="muted tiny">모의 체결은 관측 가격 통과 기준. 청산 경계는 유지증거금률 0.5% 고정·격리 가정·최근 체결가 기준이며 실제 거래소 청산가와 다름. 펀딩은 발표 전 관측 추정치만 반영, 미확보 비용은 제외. 실전 수익률 아님.</p><script>
const $=id=>document.getElementById(id), keys=['min_grade','margin','leverage','daily_loss','risk_pct','capital','managed','macro_strict'];let initial=false,editing=false,busy=false,last401=null;const fmt=(v,n=2)=>v==null?'—':Number(v).toFixed(n),side=v=>v===1?'LONG':'SHORT';function rows(id,data){const b=$(id);b.replaceChildren();for(const r of data){let tr=document.createElement('tr');for(const v of r){let td=document.createElement('td');td.textContent=v;tr.append(td)}b.append(tr)}}
function config(){let d={};for(const k of keys)d[k]=k==='min_grade'?$(k).value:['managed','macro_strict'].includes(k)?$(k).value==='true':Number($(k).value);return d}
function preview401(){let c=config(),a=last401;let valid=c.leverage>=1&&c.leverage<=100&&Number.isInteger(c.leverage)&&c.margin>=1;$('notional401').textContent=valid?fmt(c.margin*c.leverage)+' USDT':'범위 확인';let d=a?.preview401?.candidate;if(!valid||!d||!a||!a.connected||Date.now()-(a.scan?.s||0)>540000||!(c.risk_pct>=.05&&c.risk_pct<=2)){ $('preview401').textContent='최근 후보 또는 유효 설정 필요';return }if(c.min_grade!==a.settings.min_grade){$('preview401').textContent='등급 저장 후 후보 확인';return}let eq=a.equity,lev=c.leverage,p=d.limit,risk=Math.abs(p-d.sl)+p*.0013,q=Math.max(0,Math.min(c.margin*lev/p,eq*lev/p,eq*c.risk_pct/100/risk)),liq=p*(d.side-1/lev)/(d.side-.00555);let safe=liq<=0||d.side*(d.sl-liq)>p*.001;$('preview401').textContent=side(d.side)+' · '+fmt(q,8)+' BTC · '+fmt(q*p)+' USDT · 증거금 '+fmt(q*p/lev)+' · 손절 손실 추정 '+fmt(q*risk)+' USDT · 청산 경계 '+(liq>0?fmt(liq):'—')+(safe?'':' · 진입 차단');}
function render4021(a){const q=a.accuracy402||{},old=q.actual||{},n=q.new||{},b=a.board4021;const p=(k,v)=>k?fmt(v*100/k,1)+'%':'—';$('accAll4021').textContent=p(old.n,old.win);$('accAllN4021').textContent=(old.win||0)+'승 / '+(old.n||0)+'건';$('accNew4021').textContent=p(n.n,n.win);$('accNewN4021').textContent=(n.win||0)+'승 / '+(n.n||0)+'건';$('accTP4021').textContent=p(n.n,n.tp);$('accTPN4021').textContent=(n.tp||0)+' / '+(n.n||0)+'건';$('accSL4021').textContent=n.n?String(n.sl):'—';$('accSLN4021').textContent='순손실 '+(n.loss||0)+'건 · 전체 '+(n.n||0)+'건';let f=$('accSide4021').value;const names={sweep:'스윕',choch:'CHoCH',bos:'BOS',ob:'OB',fvg:'FVG',cvd:'CVD',absorb:'흡수',trap:'가짜 돌파',liquidity:'유동성',range:'횡보',trend_follow:'추세 추종'};const pct=v=>v==null?'—':fmt(v*100,1)+'%';$('accState4021').textContent=b?'연구 갱신 '+new Date(b.at).toLocaleTimeString()+' · 확정 국면 '+(b.regime||'미확보')+' · '+(a.connected?'수신 중':'연결 대기')+' · 최근 후보 '+(a.scan?.candidates?.length||0)+'개 (마지막 스캔)':'연구 데이터 미확보';const data=(b?.items||[]).filter(x=>f==='all'||String(x.side)===f).map(x=>[(names[x.strategy]||x.strategy)+' '+side(x.side),pct(x.overall.win)+' / '+pct(x.overall.tp)+' · '+x.overall.n+'건',x.ok?'연구 통과 · 국면 '+x.regime.n+'건':(x.reasons||[]).join(' · ')+' · 국면 '+x.regime.n+'건']);rows('accBoard4021',data.length?data:[['데이터 미확보','—','갱신 대기']]);}
$('accSide4021').addEventListener('change',()=>{if(last401)render4021(last401)});
function render(a){last401=a;render4021(a);let z=a.position401;$('pos401').hidden=!z;$('margin401').textContent=z?fmt(z.margin)+' / '+z.leverage+'x':'—';$('roe401').textContent=z&&z.roe!=null?fmt(z.roe)+'%':'—';$('liq401').textContent=z?fmt(z.liquidation):'—';$('distance401').textContent=z&&z.liq_distance!=null?fmt(z.liq_distance)+'%':'—';$('cost401').textContent=z?'진입 수수료 '+fmt(z.entry_fee,4)+' · 예상 청산 수수료 '+fmt(z.estimated_exit_fee,4)+' USDT · 펀딩 '+(z.funding?.status==='unknown'?'일부/전체 미확보':z.funding?.status==='pending'?'진입 대기':'관측 추정')+' '+fmt(z.funding?.net,4)+' USDT':a.active?'기존 주문 · 저장된 레버리지 정보 없음':'';$('status').textContent=(a.settings.enabled?'ON':'OFF')+' · '+(a.connected?'수신 중':'연결 대기');$('equity').textContent=fmt(a.equity);$('pnl').textContent=fmt(a.day_net,4);$('reason').textContent=a.error||a.reason;$('macro').textContent=a.macro;let p=a.active;$('active').textContent=p?`${p.grade} ${side(p.side)} · ${p.status} | 진입 ${fmt(p.plan.limit)} · TP ${fmt(p.plan.tp)} · SL ${fmt(p.stop)} · 평가 ${fmt(a.unrealized,4)} USDT`:'진행 중인 모의 주문 없음';let s=a.scan;$('reg').textContent=s?`${new Date(s.s+180000).toLocaleTimeString()} 확정 · ${s.regime} · HTF ${s.vote} (${s.htf_n}개) · ${s.reason}`:'확정봉 대기';rows('signals',(s?.candidates||[]).map(x=>[x.strategy+' '+side(x.side),x.grade+' / '+x.score40,fmt(x.rr)]));let q=a.accuracy402||{},act=q.actual||{},nw=q.new||{},loss=q.loss||{};let pct402=v=>v==null?'—':fmt(v*100,0)+'%';$('quality402').textContent='모의 장부 순익 적중 '+(act.n?fmt(100*act.win/act.n,1)+'%':'—')+' · '+(act.win||0)+'/'+(act.n||0)+' · 순손실 '+(act.loss||0)+' · SL 종료 '+(act.sl||0)+' · 연속 순손실 '+(loss.streak||0)+(loss.blocked?' · 중지 '+new Date(loss.until).toLocaleTimeString():'')+' | V40.2 별도 '+(nw.n?fmt(100*nw.win/nw.n,1)+'%':'—')+' ('+(nw.win||0)+'/'+(nw.n||0)+')';rows('gates402',(s?.candidates||[]).map(x=>{let g=x.gate402||{},ev=g.evidence||{},o=ev.overall||{},r=ev.regime||{};return [x.strategy+' '+side(x.side),pct402(o.win)+' / '+pct402(o.tp)+' · '+(o.n||0)+'건',g.ok?'통과 · 국면 '+r.n+'건':(g.reasons||['이전 기록']).join(' · ')+' · 국면 '+(r.n||0)+'건']}));rows('levels',(a.levels||[]).map(x=>[(x.side===1?'R ':'S ')+fmt(x.price),x.strength+'/5',x.p==null?'— / '+x.n:fmt(x.p*100,0)+'% / '+x.n]));rows('history',a.history.map(x=>[x.strategy+' '+x.grade,x.status+(x.reason?' · '+x.reason:''),fmt(x.realized,4)+(x.roe==null?'':' / '+fmt(x.roe,1)+'%')+(x.funding_status==='unknown'?' · 펀딩 미확보':x.funding_status==='legacy'?' · 이전 기록':'')]));rows('stats',Object.entries(a.strategies).map(([k,x])=>[k,x.win+' / '+x.n,fmt(x.avg,4)]));$('audit').textContent=a.audit.map(x=>new Date(x.at).toLocaleString()+' '+x.event+' '+x.detail).join('\n');if(!initial||!editing){for(const k of keys)$(k).value=String(a.settings[k]);initial=true}preview401()}
async function refresh(){if(busy)return;try{const r=await fetch('/api/auto40',{cache:'no-store'});if(!r.ok)throw Error('상태 요청 '+r.status);render(await r.json())}catch(e){$('status').textContent='연결 오류';$('reason').textContent=e.message}}
async function act(action,values){if(busy)return;busy=true;for(const id of ['save','on','off','emergency'])$(id).disabled=true;try{let r=await fetch('/api/auto40',{method:'POST',headers:{'Content-Type':'application/json','X-SMC40':'admin'},body:JSON.stringify({action,values})});if(!r.ok)throw Error(await r.text());$('message').textContent='설정 적용';editing=false;render(await r.json())}catch(e){$('message').textContent=e.message}finally{busy=false;for(const id of ['save','on','off','emergency'])$(id).disabled=false}}
for(const k of keys)$(k).addEventListener('input',()=>{editing=true;preview401()});for(const b of document.querySelectorAll('[data-lev]'))b.onclick=()=>{$('leverage').value=b.dataset.lev;editing=true;preview401()};$('save').onclick=()=>act('configure',config());$('on').onclick=()=>{if(confirm('모의 주문 자동진입을 시작할까요?'))act('configure',{...config(),enabled:true})};$('off').onclick=()=>act('configure',{enabled:false});$('emergency').onclick=()=>{if(confirm('모의 주문을 취소 또는 현재 관측가로 정리할까요?'))act('emergency',{})};refresh();setInterval(refresh,4000);
</script></body></html>'''

class Engine:
    def __init__(self,path,*,symbol=SYMBOL,price_seed=None,reviewed_capture=True):
        if symbol not in (SYMBOL,ETH_SYMBOL):raise ValueError('지원하지 않는 종목')
        self.reviewed_capture922=reviewed_capture
        self.symbol=symbol
        self.research_market=symbol!=SYMBOL
        self.db=sqlite3.connect(path);self.db.row_factory=sqlite3.Row;self.db.execute('PRAGMA journal_mode=WAL');self.db.execute('PRAGMA synchronous=NORMAL')
        self.db.executescript('''CREATE TABLE IF NOT EXISTS candles(tf INTEGER,s INTEGER,o REAL,h REAL,l REAL,c REAL,v REAL,buy REAL,sell REAL,lb REAL,ls REAL,flow_ok INTEGER,imb REAL,oi REAL,funding REAL,source TEXT,PRIMARY KEY(tf,s));
CREATE TABLE IF NOT EXISTS trades(s INTEGER PRIMARY KEY,side INTEGER,sweep INTEGER,detail TEXT,x TEXT,p REAL,base REAL,approved INTEGER,due INTEGER,entry REAL,tp REAL,sl REAL,last INTEGER,status TEXT,net REAL,y INTEGER,closed INTEGER,exit REAL);
CREATE UNIQUE INDEX IF NOT EXISTS once_sweep ON trades(side,sweep);
CREATE TABLE IF NOT EXISTS model(id INTEGER PRIMARY KEY,w TEXT,n INTEGER,win INTEGER);
CREATE TABLE IF NOT EXISTS diagnostic(reason TEXT PRIMARY KEY,n INTEGER);
CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY,at INTEGER,msg TEXT,status TEXT DEFAULT 'pending',attempt INTEGER DEFAULT 0,next INTEGER DEFAULT 0);''')
        self.db.executescript('''CREATE TABLE IF NOT EXISTS quality1210(kind TEXT,s INTEGER,grade TEXT,detail TEXT,PRIMARY KEY(kind,s));
CREATE TABLE IF NOT EXISTS quality1210_counts(kind TEXT,grade TEXT,n INTEGER,PRIMARY KEY(kind,grade));
CREATE INDEX IF NOT EXISTS quality1210_time ON quality1210(s);
CREATE TABLE IF NOT EXISTS compare_skip1210(s INTEGER,tf INTEGER,strategy TEXT,side INTEGER,reason TEXT,PRIMARY KEY(s,tf,strategy,side));
CREATE TABLE IF NOT EXISTS flow1210_legacy(tf INTEGER,s INTEGER,buy REAL,sell REAL,lb REAL,ls REAL,imb REAL,oi REAL,funding REAL,cluster_buy REAL,cluster_sell REAL,liq_long REAL,liq_short REAL,liq_n INTEGER,status TEXT,book_n INTEGER,err REAL,PRIMARY KEY(tf,s));
CREATE VIEW IF NOT EXISTS flow1210_effective AS SELECT f.* FROM flow1200 f WHERE f.status IN ('ok','anchored_open') OR NOT EXISTS(SELECT 1 FROM flow1210_legacy l WHERE l.tf=f.tf AND l.s=f.s) UNION ALL SELECT l.* FROM flow1210_legacy l WHERE NOT EXISTS(SELECT 1 FROM flow1200 f WHERE f.tf=l.tf AND f.s=l.s AND f.status IN ('ok','anchored_open'));''')
        self.db.execute('INSERT OR IGNORE INTO model VALUES(1,?,0,0)',(json.dumps([0.]*9),));self.db.commit()
        self.connected=False;self.ack=False;self.last=0;self.since=0;self.error='';self.rest_error='';self.rest_retry=0;self.live={};self.pending={};self.flows={};self.seen=OrderedDict();self.bids={};self.asks={};self.u=None;self.seq=None;self.book_last=0;self.ticker={};self.ticker_ts=0;self.reason='확정봉 대기';self.detail=None
        self.coinbase42=CoinbaseFlow(symbol.removesuffix('USDT')+'-USD')
        self.imported_prices=0;self.import_error='';self.rest_errors={};self.rest_due={};self.import_prices(Path(path).parent/'live.sqlite3')
        self.init_research(Path(path).parent/'live.sqlite3');self.token=os.getenv('TELEGRAM_BOT_TOKEN','');self.chat=os.getenv('TELEGRAM_CHAT_ID','');self.telegram=bool(re.fullmatch(r'\d+:[A-Za-z0-9_-]+',self.token) and re.fullmatch(r'-?\d+',self.chat)) and os.getenv('TELEGRAM_RESEARCH','1')=='1'
        self.archive_status='공식 과거 CSV 대기';self.init904();self.multi915=Multi915(self);self.smc_ml=smc_learning.Research(self.db,path,smc_learning_plans,STRATEGIES915,COST);self.init922();self.lab940=Lab940(self);self.research10=Research10(self,path);self.execution11=Execution11(self,path);self.stability111=Stability111(self);self.flow12=Flow12(self);self.live1212=Live1212(self);self.fusion13=Fusion13(self);self.macro131=Macro131(self,path);self.local_repaired1311=0;self.local_repair_at1311=0;self.local_repair_error1311='';self.restore_local1311(now());self.terminal20=Terminal20(self,path);self.bonus_trial=xgb_bonus.Trial(path,now())
        if price_seed is not None:
            try:
                self.imported_prices+=restore_eth_price_seed(self,price_seed,now())
                self.fast_repair922(now(),force=True)
            except (OSError,ValueError,KeyError,TypeError,sqlite3.Error):
                self.import_error='ETH 확정봉 초기 자료 검증 실패'
        if not self.research_market:
            self.auto40=Auto40(self,path);self.toobit_paper=toobit_paper.Paper(path,now());self.bybit_score=bybit_performance.Paper(path,now());self.bybit_live=bybit_live.Live(path)
    def init922(self):
        self.db.execute('CREATE TABLE IF NOT EXISTS meta922(k TEXT PRIMARY KEY,v TEXT)')
        self.confluence_alert_since = now()
        self.started_study_at = self.confluence_alert_since
        self.direction_trial_stamps = {}
        self.bonus_trial_stamps = {}
        self.external_alert_since = self.confluence_alert_since
        self.confluence_alert_checked = None
        self.telegram_ready=asyncio.Event()
        self.research_alerts={kind:kind in ('harmonic','smc','absorb','ivwall') or kind in ('rf','heat_ai','turn') and self.research_market for kind in RESEARCH_ALERT_PREFIX}
        for kind in self.research_alerts:
            saved=self.db.execute('SELECT v FROM meta922 WHERE k=?',('research_alert_'+kind,)).fetchone()
            if saved is not None:self.research_alerts[kind]=saved[0]=='1'
        # RF plus is the ETH 1-minute model; BTC has no such signal and never sends one.
        if not self.research_market:self.research_alerts['rf']=False
        self.rf_plus=rf_plus.Live(now(),self.symbol) if self.research_market else None
        self.backup922=False;self.backup_error922='';self.backup_last922=0;self.recovered922=0;self.archive_price922='대기';self.last_fast922=0
        self.confirmed_stream922=dict(connected=False,last_at=None,saved=0,error='')
        self.rest_host = REST
        self.rest_recovered = 0
        self.rest_host_status = {}
        try:
            captured=0
            if self.reviewed_capture922:
                captured=restore_captured_bybit(self,Path(__file__).with_name('bybit_candle_repair.json'),now())
            else:
                self.rest_host_status['Bybit 이중 확인 원본']='SQLite 백업 미확보 · 원본 묶음 적용 대기'
            if captured:
                self.rest_recovered = captured
                self.rest_host_status['Bybit 이중 확인 원본'] = f'누락 확정봉 {captured}개 복구'
        except (OSError,ValueError,TypeError,KeyError,sqlite3.Error):
            self.rest_host_status['Bybit 이중 확인 원본'] = '복구 묶음 검증 실패'
        saved = dict(self.db.execute("SELECT k,v FROM meta922 WHERE k IN ('rest403_until','rest_shared_until','rest_shared_issue')"))
        # Legacy entries stored a blanket one-hour delay for every 403. Honor
        # at least ten minutes before the first classified probe.
        shared = max(int(saved.get('rest_shared_until',0)),
                     int(saved.get('rest403_until',0))-50*60000)
        if shared > now():
            self.rest_due={tf:shared for tf in TFS}
            self.rest_error=saved.get('rest_shared_issue') or 'Bybit REST · 재요청 제한 유지'
            self.rest_errors={tf:self.rest_error for tf in TFS}
        self.db.commit();self.fast_repair922(now(),force=True)
    def price922(self,tf,s,vals,source='ws_price'):
        # Confirmed price persisted immediately, independent of later flow validation.
        n=self.insert(tf,s,vals,source)
        if n:
            self.db.commit()
            if tf==1 and self.rf_plus and source in ('ws','ws_price','ws_backup'):self.rf_plus.wake.set()
        return n
    def fast_repair922(self,t,force=False):
        if not force and t-self.last_fast922<3000:return
        self.last_fast922=t
        # Recent repair on every scan; historical pass remains in recover().
        for tf,src in ((3,1),(5,1),(15,3),(60,3),(240,3)):
            step=tf*60000;ss=src*60000;last=bucket(t-15000,tf)-step
            count=350 if force else 4
            rows=self.db.execute('SELECT s,o,h,l,c,v FROM candles WHERE tf=? AND s BETWEEN ? AND ? ORDER BY s',(src,last-(count-1)*step,last+step-ss)).fetchall();groups=defaultdict(list)
            for r in rows:groups[bucket(r['s'],tf)].append(r)
            for a,g in groups.items():
                if len(g)!=tf//src or any(r['s']!=a+i*ss for i,r in enumerate(g)):continue
                self.recovered922+=int(self.insert(tf,a,(g[0]['o'],max(r['h'] for r in g),min(r['l'] for r in g),g[-1]['c'],sum(r['v'] for r in g)),'aggregate'))
        self.db.commit()
    def restore_local1311(self,t):
        # Recover only previously verified same-exchange price records. No synthetic candles or flow.
        self.local_repair_at1311=t
        path=self.research10.path
        if not path.exists() or not self.execution11.writable(t):return 0
        end=bucket(t-20000,1);start=end-24*60*60000
        try:
            have={r[0] for r in self.db.execute('SELECT s FROM candles WHERE tf=1 AND s>=? AND s<?',(start,end))}
            hdb=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=.1)
            try:
                rows=hdb.execute("SELECT s,o,h,l,c,v FROM h WHERE s>=? AND s<? AND source IN ('rest10','live10','verified10') ORDER BY s",(start,end)).fetchall()
            finally:hdb.close()
            n=0
            for a,*v in rows:
                if a in have or a%60000 or not valid(*v):continue
                n+=int(self.insert(1,a,v,'history_repair'))
            self.db.commit();self.local_repaired1311+=n;self.local_repair_error1311=''
            if n:self.fast_repair922(t,force=True)
            return n
        except (sqlite3.Error,ValueError,OSError) as ex:
            self.local_repair_error1311=type(ex).__name__;return 0
    def instant_context1312(self,t):
        # Separate, read-only gap-aware price analysis. No stitched candles, no model updates,
        # no historical signal generation, no claimed execution or calibrated probability.
        result={};cut=t-16000
        for tf in (1,3,5):
            step=tf*60000;expected=bucket(cut,tf)-step
            rows=self.rows(tf,cut,100)
            if not rows:
                result[str(tf)]=dict(mode='empty',n=0,continuous=0,reason='저장 가격봉 없음');continue
            segments=[]
            for r in rows:
                if not segments or r['s']!=segments[-1][-1]['s']+step:segments.append([])
                segments[-1].append(r)
            latest=rows[-1];tail=segments[-1];fresh=latest['s']==expected
            strict=len(tail)>=30 and fresh
            # Most recent complete historical block; do not treat its levels as unspent after a gap.
            prior=next((x for x in reversed(segments[:-1]) if len(x)>=20),None)
            refblock=tail[:-1] if len(tail)>=21 else prior
            if refblock is None:refblock=max(segments,key=len) if len(max(segments,key=len))>=10 else []
            # Never include the current bar when constructing comparison levels.
            refblock=[x for x in refblock if x['s']<latest['s']][-30:]
            historical=market930(refblock,tf) if len(refblock)>=30 else {}
            hist_structure=structure(refblock) or {}
            lo=min((x['l'] for x in refblock),default=None);hi=max((x['h'] for x in refblock),default=None)
            live_ok=bool(self.connected and self.ack and 0<=t-self.live.get('ts',0)<15000)
            live=self.live.get('price') if live_ok else None
            if live is not None and (not math.isfinite(live) or live<=0):live=None
            # Latest candle evidence is independent of earlier gaps. Never infer missing bar movement.
            b=latest;body=b['c']/b['o']-1;movement=tail[-1]['c']/tail[0]['o']-1
            flow=[x for x in tail[-4:] if x['flow_ok'] and x['v']>0 and x['buy'] is not None and x['sell'] is not None]
            vol=sum(x['v'] for x in flow);delta=sum(x['buy']-x['sell'] for x in flow)/vol if vol else None
            side=lambda x:1 if x>0 else -1 if x<0 else 0
            # Direction describes the observed segment, not a forecast. Only fresh observations count.
            direction=side(movement) if fresh else None
            events=[]
            if fresh and lo is not None and hi is not None and len(refblock)>=10:
                if b['c']>hi:events.append('과거 관측 상단 위 마감')
                elif b['c']<lo:events.append('과거 관측 하단 아래 마감')
                if b['l']<lo<b['c']:events.append('과거 하단 이탈 후 복귀 관측')
                if b['h']>hi>b['c']:events.append('과거 상단 이탈 후 복귀 관측')
            if fresh and delta is not None:events.append('관측 체결 매수 우세' if delta>0 else '관측 체결 매도 우세' if delta<0 else '관측 체결 균형')
            result[str(tf)]=dict(mode='strict' if strict else 'provisional' if fresh else 'stale',n=len(rows),continuous=len(tail) if fresh else 0,missing=(expected-rows[0]['s'])//step+1-len(rows),latest=b['s'],expected=expected,live=live,close=b['c'],body=body,move=movement,direction=direction,low=lo,high=hi,reference_n=len(refblock),reference_end=refblock[-1]['s']+step if refblock else None,reference_trend=hist_structure.get('trend'),reference_regime=historical.get('regime'),flow_n=len(flow) if fresh else 0,delta=delta if fresh else None,events=events,reason='정규 연구 가능' if strict else '저장봉 + 최신 실측봉 잠정 분석 · 정규 신호/학습 분리' if fresh else '최신 확정봉 미수신 · 과거 참고만')
        return result
    def gap_state922(self,t):
        result={}
        for tf in TFS:
            step=tf*60000;cut=t-16000;last=bucket(cut,tf)-step
            total=self.db.execute('SELECT count(*) FROM candles WHERE tf=?',(tf,)).fetchone()[0]
            rows=self.rows(tf,cut,350);have={r['s'] for r in rows}
            missing=[a for a in range(last-(350-1)*step,last+1,step) if rows and a>=rows[0]['s'] and a not in have]
            # The latest completed bar may still be arriving; distinguish that from deletion.
            n=len(self.contiguous(tf,cut,350));tail=0
            if rows:
                tail=1
                for a,b in zip(reversed(rows[:-1]),reversed(rows[1:])):
                    if b['s']-a['s']!=step:break
                    tail+=1
            result[str(tf)]=dict(total=total,continuous=n,saved_tail=tail,latest=rows[-1]['s'] if rows else None,expected=last,missing=len(missing),missing_times=missing[-8:],delayed=bool(rows and rows[-1]['s']<last))
        status=recovery_audit.candle_status(self.db,result,self.rest_errors,self.rest_due,t)
        return dict(frames=result,price_recovery=status,recovered=self.recovered922,backup=self.backup922 and 0<=t-self.backup_last922<90000,backup_error=self.backup_error922,archive=self.archive_price922,local_repaired=self.local_repaired1311,local_repair_error=self.local_repair_error1311,
                    rest_recovered=self.rest_recovered,rest_hosts=dict(self.rest_host_status),confirmed_stream=dict(self.confirmed_stream922))
    def init904(self):
        self.db.executescript("""CREATE TABLE IF NOT EXISTS quality904(s INTEGER PRIMARY KEY, reason TEXT, book_reason TEXT, expected REAL, observed REAL, error_ratio REAL, book_n INTEGER, rejected INTEGER, duplicate INTEGER, session INTEGER);
CREATE TABLE IF NOT EXISTS sample904(s INTEGER,mode TEXT,side INTEGER,cohort TEXT,x TEXT,p REAL,base REAL,due INTEGER,tp REAL,sl REAL,entry REAL,last INTEGER,status TEXT,net REAL,y INTEGER,PRIMARY KEY(s,mode,side));
CREATE INDEX IF NOT EXISTS sample904_active ON sample904(status,mode,side);
CREATE TABLE IF NOT EXISTS model904(mode TEXT PRIMARY KEY,w TEXT,n INTEGER,win INTEGER);
CREATE TABLE IF NOT EXISTS meta904(k TEXT PRIMARY KEY,v TEXT);""")
        for mode,dim in (('partial',11),('price',6)):
            self.db.execute('INSERT OR IGNORE INTO model904 VALUES(?,?,0,0)',(mode,json.dumps([0.]*dim)))
        self.db.commit()
        if not self.db.execute("SELECT 1 FROM meta904 WHERE k='bootstrap'").fetchone():
            window=[]
            for r in self.rows(3,bucket(now())-STEP,2000):
                if window and r['s']!=window[-1]['s']+STEP:window=[]
                window=(window+[r])[-180:];self.settle904(r['s'])
                if len(window)>=40:self.scan904(window,'historical')
            self.db.execute("UPDATE sample904 SET status='bootstrap_end' WHERE cohort='historical' AND status IN ('waiting','open')")
            self.db.execute("INSERT INTO meta904 VALUES('bootstrap','done')");self.db.commit()
    def weights904(self,mode):
        w,n,win=self.db.execute('SELECT w,n,win FROM model904 WHERE mode=?',(mode,)).fetchone();return json.loads(w),n,win
    def scan904(self,rows,cohort):
        if len(rows)<40:return
        s=rows[-1]['s']
        for mode in ('partial','price'):
            for side in (1,-1):
                d=smc_observation(rows,side,mode);x=d.get('x')
                if x is None:continue
                if self.db.execute("SELECT 1 FROM sample904 WHERE mode=? AND side=? AND (status IN ('waiting','open') OR s>?)",(mode,side,s-5*STEP)).fetchone():continue
                w,n,win=self.weights904(mode);p=sigmoid(sum(a*b for a,b in zip(w,x)));base=(win+1)/(n+2)
                if self.db.execute("INSERT OR IGNORE INTO sample904(s,mode,side,cohort,x,p,base,due,tp,sl,status) VALUES(?,?,?,?,?,?,?,?,?,?,'waiting')",(s,mode,side,cohort,json.dumps(x),p,base,s+2*STEP,d['tp'],d['sl'])).rowcount and cohort=='live':
                    self.queue(single_alert('candidate',side,3,s,'보조 · '+ALERT_TIER[mode],d['ref'],d['tp'],d['sl'],extra=(f'AI TP 추정 {p:.1%} · 학습 {n}회' if n else 'AI 미학습')+'\n다음 전체 봉 시가 모의평가'))
    def settle904(self,cut):
        for rr in self.db.execute("SELECT * FROM sample904 WHERE status IN ('waiting','open') AND due<=? ORDER BY s,mode,side",(cut,)).fetchall():
            r=dict(rr);side=r['side'];mode=r['mode'];key=(r['s'],mode,side)
            for a in range(r['due'] if r['last'] is None else r['last']+STEP,cut+1,STEP):
                b=self.db.execute('SELECT * FROM candles WHERE tf=3 AND s=?',(a,)).fetchone();status='open';px=None
                if b is None:
                    if cut-a>=5*STEP:self.db.execute("UPDATE sample904 SET status='gap' WHERE s=? AND mode=? AND side=?",key)
                    break
                if r['status']=='waiting':
                    e=b['o'];risk=side*(e-r['sl'])/e;reward=side*(r['tp']-e)/e
                    if not (.0005<=risk<=.012 and reward>COST and (reward-COST)/(risk+COST)>=.5):
                        self.db.execute("UPDATE sample904 SET status='invalid_entry' WHERE s=? AND mode=? AND side=?",key);break
                    r.update(entry=e,status='open');self.db.execute("UPDATE sample904 SET entry=?,status='open' WHERE s=? AND mode=? AND side=?",(e,*key))
                e=r['entry'];tp=r['tp'];sl=r['sl']
                if (b['l']<=sl if side==1 else b['h']>=sl):status='SL';px=min(b['o'],sl) if side==1 else max(b['o'],sl)
                elif (b['h']>=tp if side==1 else b['l']<=tp):status='TP';px=tp
                elif a>=r['due']+(HOLD-1)*STEP:status='timeout';px=b['c']
                self.db.execute('UPDATE sample904 SET last=? WHERE s=? AND mode=? AND side=?',(a,*key))
                if px is not None:
                    y=int(status=='TP');net=side*(px/e-1)-COST;w,n,win=self.weights904(mode);x=json.loads(r['x']);p=sigmoid(sum(v*z for v,z in zip(w,x)));w=[max(-8,min(8,v+.035*(y-p)*z)) for v,z in zip(w,x)]
                    self.db.execute('UPDATE model904 SET w=?,n=?,win=? WHERE mode=?',(json.dumps(w),n+1,win+y,mode))
                    self.db.execute('UPDATE sample904 SET status=?,net=?,y=? WHERE s=? AND mode=? AND side=?',(status,net,y,*key))
                    if r['cohort']=='live':self.queue(single_alert(status,side,3,a,'보조 · '+ALERT_TIER[mode],e,exit=px,net=net,extra='신호 '+alert_time(r['s'],3)))
                    break
    def state904(self,t):
        rows=self.contiguous(3,t-15000,180);models=[]
        for mode in ('partial','price'):
            w,n,win=self.weights904(mode);obs=[]
            for side in (1,-1):
                d=smc_observation(rows,side,mode);x=d.pop('x',None);d['p']=sigmoid(sum(v*z for v,z in zip(w,x))) if x is not None and n else None;obs.append(d)
            models.append(dict(mode=mode,train=n,obs=obs,stats=[dict(r) for r in self.db.execute('SELECT cohort,count(*) candidates,count(y) settled,avg(net) net,avg(y) tp,avg((p-y)*(p-y)) brier,avg((base-y)*(base-y)) baseline FROM sample904 WHERE mode=? GROUP BY cohort',(mode,))]))
        return dict(models=models,quality=[dict(r) for r in self.db.execute('SELECT * FROM quality904 ORDER BY s DESC LIMIT 16')],reasons=[list(r) for r in self.db.execute('SELECT reason,count(*) FROM quality904 GROUP BY reason ORDER BY count(*) DESC')],recent=[dict(r) for r in self.db.execute('SELECT s,mode,side,cohort,status,p,entry,tp,sl,net FROM sample904 ORDER BY s DESC LIMIT 20')],archive=self.archive_status,archive_replay=json.loads(self.db.execute("SELECT v FROM meta904 WHERE k='archive_report'").fetchone()[0]) if self.db.execute("SELECT 1 FROM meta904 WHERE k='archive_report'").fetchone() else None)
    def import_prices(self,path):
        # Read only price/volume, never copy prior signals, models or flow.
        if not path.is_file():return
        old=None
        try:
            old=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=2)
            tables={r[0] for r in old.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            t=now();total=0
            if 'trend565_bars' in tables:
                for tf in TFS:
                    last=bucket(t,tf)-tf*60000
                    for a,o,h,l,c,v in old.execute('SELECT start,o,h,l,c,v FROM trend565_bars WHERE tf=? AND start BETWEEN ? AND ? ORDER BY start',(tf,last-349*tf*60000,last)):
                        if a%(tf*60000)==0 and all(x is not None for x in (o,h,l,c,v)) and valid(o,h,l,c,v):total+=self.insert(tf,a,(o,h,l,c,v),'rest')
            if {'bars','price553_confirmed'}<=tables:
                last=bucket(t)-STEP
                for a,o,h,l,c,v in old.execute('SELECT b.start,b.o,b.h,b.l,b.c,b.volume FROM bars b JOIN price553_confirmed p USING(start) WHERE b.start BETWEEN ? AND ? ORDER BY b.start',(last-349*STEP,last)):
                    if a%STEP==0 and all(x is not None for x in (o,h,l,c,v)) and valid(o,h,l,c,v):total+=self.insert(3,a,(o,h,l,c,v),'rest')
            self.db.commit();self.imported_prices=total
        except (sqlite3.Error,OSError,ValueError,TypeError) as ex:
            self.db.commit();self.import_error=type(ex).__name__
        finally:
            if old:old.close()
    def init_research(self,path):
        self.db.executescript("""CREATE TABLE IF NOT EXISTS research903(s INTEGER,side INTEGER,cohort TEXT,x TEXT,p REAL,base REAL,due INTEGER,tp REAL,sl REAL,entry REAL,last INTEGER,status TEXT,net REAL,y INTEGER,PRIMARY KEY(s,side));
CREATE INDEX IF NOT EXISTS research903_active ON research903(status,side);
CREATE TABLE IF NOT EXISTS model903(id INTEGER PRIMARY KEY,w TEXT,n INTEGER,win INTEGER);
CREATE TABLE IF NOT EXISTS meta903(k TEXT PRIMARY KEY,v TEXT);""")
        self.db.execute('INSERT OR IGNORE INTO model903 VALUES(1,?,0,0)',(json.dumps([0.]*10),));self.db.commit()
        self.research_import=0;self.research_error='';self.aggregated=0;self.last_aggregate=0;self.last_scan=None
        # One-time chronological bootstrap. Never import old AI or trade results.
        if self.db.execute("SELECT 1 FROM meta903 WHERE k='bootstrap'").fetchone():return
        old=None
        try:
            if path.is_file():
                old=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=2)
                tables={r[0] for r in old.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                if {'bars','flow510_bars','price553_confirmed'}<=tables:
                    end=bucket(now())-2*STEP
                    for a,o,h,l,c,v,buy,sell,lb,ls,reason in old.execute("SELECT b.start,b.o,b.h,b.l,b.c,b.volume,b.buy,b.sell,f.large_buy,f.large_sell,b.reason FROM bars b JOIN flow510_bars f USING(start) JOIN price553_confirmed p USING(start) WHERE b.start BETWEEN ? AND ? AND p.source='ws' ORDER BY b.start",(end-2000*STEP,end)):
                        if reason not in ('checks_passed','book_sparse') or a%STEP or not all(z is not None and math.isfinite(z) for z in (o,h,l,c,v,buy,sell,lb,ls)) or not valid(o,h,l,c,v) or v<=0 or min(buy,sell,lb,ls)<0 or abs(buy+sell-v)>max(1e-5,v*.001) or lb>buy+1e-5 or ls>sell+1e-5:continue
                        self.insert(3,a,(o,h,l,c,v),'rest')
                        self.research_import+=self.db.execute("UPDATE candles SET buy=?,sell=?,lb=?,ls=?,flow_ok=1,source='legacy_flow' WHERE tf=3 AND s=? AND source='rest' AND o=? AND h=? AND l=? AND c=? AND v=?",(buy,sell,lb,ls,a,o,h,l,c,v)).rowcount
            cut=bucket(now())-2*STEP;rows=self.rows(3,cut+STEP,2000);window=[]
            for r in rows:
                if window and r['s']!=window[-1]['s']+STEP:window=[]
                window=(window+[r])[-180:];self.research_settle(r['s'])
                if len(window)>=40:self.research_scan(window,'historical')
            # Unresolved historical samples must not become live results.
            self.db.execute("UPDATE research903 SET status='bootstrap_end' WHERE cohort='historical' AND status IN ('waiting','open')")
            self.db.execute("INSERT INTO meta903 VALUES('bootstrap','done')");self.db.commit()
        except (sqlite3.Error,OSError,ValueError,TypeError) as ex:
            self.db.rollback();self.research_import=0;self.research_error=type(ex).__name__
        finally:
            if old:old.close()
    def research_model(self):
        r=self.db.execute('SELECT w,n,win FROM model903 WHERE id=1').fetchone();return json.loads(r[0]),r[1],r[2]
    def research_scan(self,rows,cohort):
        s=rows[-1]['s']
        for side in (1,-1):
            d=smc_observation(rows,side);x=d.get('x')
            if x is None:continue
            if self.db.execute("SELECT 1 FROM research903 WHERE side=? AND (status IN ('waiting','open') OR s>?)",(side,s-5*STEP)).fetchone():continue
            w,n,win=self.research_model();p=sigmoid(sum(a*b for a,b in zip(w,x)));base=(win+1)/(n+2)
            if self.db.execute("INSERT OR IGNORE INTO research903(s,side,cohort,x,p,base,due,tp,sl,status) VALUES(?,?,?,?,?,?,?,?,?,'waiting')",(s,side,cohort,json.dumps(x),p,base,s+2*STEP,d['tp'],d['sl'])).rowcount and cohort=='live':
                self.queue(single_alert('candidate',side,3,s,'전체 수급 연구',d['ref'],d['tp'],d['sl'],extra=(f'AI TP 추정 {p:.1%} · 학습 {n}회' if n else 'AI 미학습')+'\n다음 전체 봉 시가 모의평가'))
    def research_settle(self,cut):
        for rr in self.db.execute("SELECT * FROM research903 WHERE status IN ('waiting','open') AND due<=? ORDER BY s,side",(cut,)).fetchall():
            r=dict(rr);side=r['side'];start=r['due'] if r['last'] is None else r['last']+STEP
            for s in range(start,cut+1,STEP):
                b=self.db.execute('SELECT * FROM candles WHERE tf=3 AND s=?',(s,)).fetchone();status='open';px=None
                if not b:
                    if cut-s>=5*STEP:self.db.execute("UPDATE research903 SET status='gap' WHERE s=? AND side=?",(r['s'],side))
                    break
                if r['status']=='waiting':
                    e=b['o'];risk=side*(e-r['sl'])/e;reward=side*(r['tp']-e)/e
                    if not (.0005<=risk<=.012 and reward>COST and (reward-COST)/(risk+COST)>=.5):
                        self.db.execute("UPDATE research903 SET status='invalid_entry' WHERE s=? AND side=?",(r['s'],side));break
                    r.update(entry=e,status='open');self.db.execute("UPDATE research903 SET entry=?,status='open' WHERE s=? AND side=?",(e,r['s'],side))
                e=r['entry'];sl=r['sl'];tp=r['tp']
                if (b['l']<=sl if side==1 else b['h']>=sl):status='SL';px=min(b['o'],sl) if side==1 else max(b['o'],sl)
                elif (b['h']>=tp if side==1 else b['l']<=tp):status='TP';px=tp
                elif s>=r['due']+(HOLD-1)*STEP:status='timeout';px=b['c']
                self.db.execute('UPDATE research903 SET last=? WHERE s=? AND side=?',(s,r['s'],side))
                if px is not None:
                    y=int(status=='TP');net=side*(px/e-1)-COST;w,n,win=self.research_model();x=json.loads(r['x']);p=sigmoid(sum(a*b for a,b in zip(w,x)));w=[max(-8,min(8,a+.035*(y-p)*b)) for a,b in zip(w,x)]
                    self.db.execute('UPDATE model903 SET w=?,n=?,win=? WHERE id=1',(json.dumps(w),n+1,win+y));self.db.execute('UPDATE research903 SET status=?,net=?,y=? WHERE s=? AND side=?',(status,net,y,r['s'],side))
                    if r['cohort']=='live':self.queue(single_alert(status,side,3,s,'전체 수급 연구',e,exit=px,net=net,extra='신호 '+alert_time(r['s'],3)))
                    break
    def aggregate_prices(self,t):
        # Only exact, complete confirmed constituent groups; never synthesize flow.
        for tf,src in ((3,1),(5,1),(15,3),(60,3),(240,3)):
            step=tf*60000;ss=src*60000;last=bucket(t-15000,tf)-step
            rows=self.db.execute('SELECT s,o,h,l,c,v FROM candles WHERE tf=? AND s BETWEEN ? AND ? ORDER BY s',(src,last-349*step,last+step-ss)).fetchall();groups=defaultdict(list)
            for r in rows:groups[bucket(r['s'],tf)].append(r)
            for a,g in groups.items():
                if len(g)!=tf//src or any(r['s']!=a+i*ss for i,r in enumerate(g)):continue
                self.aggregated+=self.insert(tf,a,(g[0]['o'],max(r['h'] for r in g),min(r['l'] for r in g),g[-1]['c'],sum(r['v'] for r in g)),'aggregate')
        self.db.commit()
    def research_state(self,t):
        # During the 15-second finalization grace use the last available confirmed candle.
        cut=t-15000;rows=self.contiguous(3,cut,180);w,n,win=self.research_model();obs=[]
        for side in (1,-1):
            d=smc_observation(rows,side);x=d.pop('x',None);d['p']=sigmoid(sum(a*b for a,b in zip(w,x))) if x is not None and n else None;obs.append(d)
        stats=[dict(r) for r in self.db.execute('SELECT cohort,count(*) candidates,count(y) settled,avg(y) tp,avg(net) net,avg((p-y)*(p-y)) brier,avg((base-y)*(base-y)) baseline FROM research903 GROUP BY cohort')]
        return dict(obs=obs,stats=stats,train=n,last_scan=self.last_scan,confirmed=rows[-1]['s'] if rows else None,price_n=len(rows),flow_n=sum(r['flow_ok'] for r in rows[-4:]),book_n=sum(r['imb'] is not None for r in rows[-4:]),imported=self.research_import,legacy_total=self.db.execute("SELECT count(*) FROM candles WHERE source='legacy_flow'").fetchone()[0],error=self.research_error,aggregated=self.aggregated,rest_retry=max(self.rest_due.values(),default=0))
    def note(self,reason):
        self.reason=reason;self.db.execute('INSERT INTO diagnostic VALUES(?,1) ON CONFLICT(reason) DO UPDATE SET n=n+1',(reason,))
    def queue(self,msg):
        if not self.research_market and self.telegram and msg.startswith('V13 통합 AI | 검증 후보 | '):
            # Warning only; never suppress the legacy research signal or change its evaluation.
            if hasattr(self,'macro131') and ('신규 신호' in msg or '통합 AI' in msg):
                try:risk=self.macro131.risk(now())
                except Exception:risk=None
                if risk:msg+='\n경제지표 발표 구간 · '+risk+' · 변동성 주의'
            if hasattr(self,'terminal20') and ('신규 신호' in msg or '통합 AI' in msg):
                try:
                    match=re.search(r'BTCUSDT[^\n]*?([135])분',msg);tf=int(match.group(1)) if match else None;t=now()
                    if tf and self.connected and self.ack:
                        r=self.db.execute("SELECT * FROM forecast2000 WHERE tf=? AND horizon=5 AND created<=? AND start+300000>? AND p!='{}' ORDER BY created DESC LIMIT 1",(tf,t,t)).fetchone()
                        if r and 0<=t-self.last<30000:
                            ps=json.loads(r['p']);p=ps.get('research',ps.get(r['selected']));stage=ps.get('_research_stage','historical')
                            label={'baseline':'과거 방향 빈도','warmup':'초기 연구 추정','historical':'시간순 비교 통과 연구'}.get(stage,'연구 추정')
                            if p is not None:msg+=f'\nV20.1 5분 시장 방향 ({label}): 상승 {p:.1%} / 하락 {1-p:.1%} · 보합 제외 · TP확률과 별도'
                except Exception:pass
            self.db.execute('INSERT INTO outbox(at,msg) VALUES(?,?)',(now(),msg))
            self.telegram_ready.set()
    def queue_research(self,kind,body):
        if not self.telegram or not self.research_alerts.get(kind):return 0
        cur=self.db.execute('INSERT INTO outbox(at,msg) VALUES(?,?)',(now(),RESEARCH_ALERT_PREFIX[kind]+body))
        if cur.rowcount:self.telegram_ready.set()
        return cur.lastrowid if cur.rowcount else 0
    def rows(self,tf=3,cut=None,n=160):
        cut=now() if cut is None else cut
        return [dict(r) for r in reversed(self.db.execute('SELECT * FROM candles WHERE tf=? AND s+?<=? ORDER BY s DESC LIMIT ?',(tf,tf*60000,cut,n)).fetchall())]
    def contiguous(self,tf,cut,n):
        rs=self.rows(tf,cut,n); step=tf*60000; last=bucket(cut,tf)-step
        if not rs or rs[-1]['s']!=last:return []
        i=len(rs)-1
        while i>0 and rs[i]['s']-rs[i-1]['s']==step:i-=1
        return rs[i:]
    def flow(self,s):return self.flows.setdefault(s,dict(buy=0.,sell=0.,lb=0.,ls=0.,books={},bad=False,rejected=0,duplicate=0))
    def begin(self,t):
        self.connected=True;self.ack=False;self.since=t;self.last=t;self.flows={};self.bids={};self.asks={};self.u=self.seq=None;self.book_last=0;self.ticker={};self.ticker_ts=0;self.live={};self.stability111.reset(t);self.flow12.reset(t)
    def feed(self,m,t):
        topic=m.get('topic')
        if topic and topic.rsplit('.',1)[-1]!=self.symbol:return
        self.feed_legacy(m,t)
        if self.connected and self.ack and not self.stability111.book_resync:
            self.flow12.processed_through=t
        try:self.live1212.feed(m,t)
        except Exception as ex:self.live1212.error=type(ex).__name__+' · 실시간 관측 오류';self.live1212.reset(t)
        try:self.execution11.feed(m,t)
        except Exception as ex:self.execution11.error=type(ex).__name__+' · 체결 기록 오류';self.execution11.reset(t)
    def feed_legacy(self,m,t):
        self.last=t; topic=m.get('topic','');d=m.get('data')
        if m.get('op')=='subscribe':
            if not m.get('success'):raise ValueError('구독 실패')
            self.ack=True;self.since=t;self.flow12.reset(t);return
        if topic==f'publicTrade.{self.symbol}':
            for x in d:
                ts=int(x['T']);p=float(x['p']);q=float(x['v']);side=x['S'];ident=str(x['i'])
                if abs(ts-t)>60000 or not (math.isfinite(p) and math.isfinite(q) and p>0 and q>0 and side in ('Buy','Sell')):
                    if bucket(t)-4*STEP<=bucket(ts)<=bucket(t):self.flow(bucket(ts))['rejected']+=1
                    continue
                if ident in self.seen:
                    if bucket(t)-4*STEP<=bucket(ts)<=bucket(t):self.flow(bucket(ts))['duplicate']+=1
                    continue
                self.seen[ident]=1
                if len(self.seen)>100000:self.seen.popitem(last=False)
                if ts>=self.since:
                    a=self.flow(bucket(ts));k='buy' if side=='Buy' else 'sell';a[k]+=q
                    if p*q>=100000:a['lb' if side=='Buy' else 'ls']+=q
                    self.stability111.cluster(ts,side,p,q);self.flow12.trade(ts,side,p,q)
                if ts>=self.live.get('ts',0):self.live.update(price=p,ts=ts)
                if ts>=self.since and hasattr(self,'auto40'):
                    try:self.auto40.tick(ts,p,t)
                    except Exception as ex:
                        self.auto40.db.rollback();self.auto40.pnl_cache.clear();self.auto40.active=self.auto40.load();self.auto40.cfg['enabled']=False;self.auto40.error=type(ex).__name__+' · 모의 체결 중단'
                        try:self.auto40.suspend(t,'체결 처리 오류')
                        except Exception:pass
        elif topic==f'orderbook.50.{self.symbol}':
            ts=int(m.get('cts',m['ts']));u=int(d['u']);seq=int(d['seq']);snapshot=m.get('type')=='snapshot' or u==1
            if abs(ts-t)>60000:self.stability111.book_invalid(t,'호가 시각 이상');return
            z=self.stability111
            if snapshot:
                if self.u is not None:self.flow(bucket(ts))['bad']=True;self.flow12.invalid_book(ts)
                self.bids={};self.asks={};z.book_resync=False
            elif self.u is None:return
            elif u==self.u and seq==self.seq:return
            elif u<=self.u or seq<self.seq or ts<z.book_ts or (z.book_ts and ts-z.book_ts>10000):
                z.book_invalid(ts,'호가 순서/수신 공백');return
            for key,book in (('b',self.bids),('a',self.asks)):
                for p,q in d.get(key,[]):
                    p,q=float(p),float(q)
                    if not(math.isfinite(p) and math.isfinite(q) and p>0 and q>=0):raise ValueError('호가 값 오류')
                    if q==0:book.pop(p,None)
                    else:book[p]=q
            self.u,self.seq=u,seq;z.book_ts=ts
            if not self.bids or not self.asks or max(self.bids)>=min(self.asks) or max(len(self.bids),len(self.asks))>50:z.book_invalid(ts,'호가 범위 이상');return
            if ts//1000<=self.book_last:return
            self.book_last=ts//1000
            b=sorted(self.bids.items(),reverse=True)[:20];a=sorted(self.asks.items())[:20];bv=sum(v for _,v in b);av=sum(v for _,v in a)
            if min(len(b),len(a))>=20 and bv+av>0 and ts>=self.since:
                im=(bv-av)/(bv+av);self.flow(bucket(ts))['books'][ts//1000]=im;self.live.update(imb=im,book_ts=ts,bid_wall=max(b,key=lambda x:x[1])[0],ask_wall=max(a,key=lambda x:x[1])[0]);self.flow12.book(ts,b,a,im)
        elif topic==f'tickers.{self.symbol}':
            if not isinstance(d, dict):return
            try:ts=int(str(m['ts']))
            except (KeyError,ValueError):return
            if abs(ts-t)>10000 or ts<self.ticker_ts:return
            self.ticker_ts=ts
            if m.get('type')=='snapshot':self.ticker={}
            for k in ('openInterest','fundingRate','lastPrice','indexPrice'):
                if k in d:
                    try:v=float(d[k])
                    except (ValueError,TypeError):self.ticker.pop(k,None);continue
                    if math.isfinite(v) and (v>=0 if k=='openInterest' else abs(v)<=.05 if k=='fundingRate' else v>0):self.ticker[k]=(v,ts)
                    else:self.ticker.pop(k,None)
                elif m.get('type')=='delta' and k in self.ticker:self.ticker[k]=(self.ticker[k][0],ts)
            self.stability111.tickers_at(ts);self.flow12.ticker(ts)
        elif topic==f'allLiquidation.{self.symbol}':self.flow12.liquidations(m,t)
        elif topic.startswith('kline.'):
            tf=int(topic.split('.')[1])
            if tf not in TFS:return
            step=tf*60000
            snapshots=self.live.setdefault('forming',{})
            emitted=int(m.get('ts',t))
            for x in d:
                s=int(x['start']); vals=tuple(float(x[k]) for k in ('open','high','low','close','volume'))
                if s%step or not valid(*vals):continue
                confirmed=x.get('confirm')
                previous=snapshots.get(tf)
                if confirmed is not True:
                    if (confirmed is False and s==bucket(t,tf)
                            and (previous is None or (s,emitted)>=(previous[1][0],previous[0]))):
                        snapshots[tf]=(emitted,[s,*vals])
                    continue
                if s+step>t+5000:continue
                if previous and previous[1][0]<=s:snapshots.pop(tf,None)
                if tf==3:
                    self.price922(tf,s,vals);self.pending[s]=vals
                else:self.price922(tf,s,vals,'ws')
    def insert(self,tf,s,vals,source='rest',flow=None,imb=None,oi=None,funding=None):
        if not valid(*vals):return False
        flow=flow or {};ok=int(bool(flow))
        row=(tf,s,*vals,flow.get('buy'),flow.get('sell'),flow.get('lb'),flow.get('ls'),ok,imb,oi,funding,source)
        return bool(self.db.execute('INSERT INTO candles VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(tf,s) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v,buy=excluded.buy,sell=excluded.sell,lb=excluded.lb,ls=excluded.ls,flow_ok=excluded.flow_ok,imb=excluded.imb,oi=excluded.oi,funding=excluded.funding,source=excluded.source WHERE candles.source IN (\'rest\',\'aggregate\',\'ws_price\',\'ws_backup\',\'archive_price\',\'history_repair\',\'tape_price\') AND excluded.source=\'ws\'',row).rowcount)
    def flush(self,t):
        for s,vals in sorted(list(self.pending.items())):
            if t<s+STEP+15000:continue
            a=self.flows.pop(s,{});v=vals[-1];flow=None;imb=None
            total=a.get('buy',0)+a.get('sell',0);session=bool(self.connected and self.ack and self.since<=s);ratio=abs(total-v)/v if v>0 else None
            reason='session_partial' if not session else 'no_trades' if not a or total<=0 else 'zero_volume' if v<=0 else 'volume_mismatch' if abs(total-v)>max(1e-5,v*.001) else 'ok'
            if reason=='ok':flow=a
            keys=sorted(a.get('books',{}));book_reason='session_partial' if not session else 'book_reset' if a.get('bad') else 'book_sparse' if len(keys)<120 else 'book_boundary_gap' if keys[0]>s//1000+5 or keys[-1]<(s+STEP)//1000-6 else 'book_internal_gap' if any(y-x>10 for x,y in zip(keys,keys[1:])) else 'ok'
            if book_reason=='ok':imb=avg(list(a['books'].values()))
            self.db.execute('INSERT OR IGNORE INTO quality904 VALUES(?,?,?,?,?,?,?,?,?,?)',(s,reason,book_reason,v,total,ratio,len(keys),a.get('rejected',0),a.get('duplicate',0),int(session)))
            def observed(k):
                return self.stability111.observed(s,k)
            self.insert(3,s,vals,'ws',flow,imb,observed('openInterest'),observed('fundingRate'));self.stability111.finish_cluster(s,reason=='ok')
            self.research_settle(s);self.settle904(s);self.advance(s,t,live=True);self.pending.pop(s,None);self.db.commit()
        for s in list(self.flows):
            if s<t-4*STEP:self.flows.pop(s,None)
        self.stability111.prune_memory(t);self.db.commit()
    def model(self):
        r=self.db.execute('SELECT w,n,win FROM model WHERE id=1').fetchone();return json.loads(r[0]),r[1],r[2]
    def metrics(self):
        r=self.db.execute('SELECT count(*),avg((p-y)*(p-y)),avg((base-y)*(base-y)),avg(net),avg(y) FROM (SELECT * FROM trades WHERE y IS NOT NULL ORDER BY closed DESC LIMIT 100)').fetchone()
        sel=self.db.execute('SELECT count(*),avg(net) FROM (SELECT * FROM trades WHERE y IS NOT NULL AND approved=1 ORDER BY closed DESC LIMIT 100)').fetchone()
        return dict(n=r[0],brier=r[1],baseline=r[2],avg_net=r[3],tp_rate=r[4],approved_n=sel[0],approved_net=sel[1],ready=bool(r[0]>=MIN_LIVE and r[1]<r[2] and r[3]>0 and sel[0]>=10 and sel[1]>0))
    def finish(self,r,status,s,px=None):
        net=None;y=None
        if px is not None:
            net=r['side']*(px/r['entry']-1)-COST;y=int(status=='TP');w,n,win=self.model();x=json.loads(r['x']);p=sigmoid(sum(a*b for a,b in zip(w,x)));w=[max(-8,min(8,a+.035*(y-p)*b)) for a,b in zip(w,x)];self.db.execute('UPDATE model SET w=?,n=?,win=? WHERE id=1',(json.dumps(w),n+1,win+y))
        self.db.execute('UPDATE trades SET status=?,net=?,y=?,closed=?,exit=?,last=? WHERE s=?',(status,net,y,s,px,s,r['s']))
    def settle(self,cut):
        r=self.db.execute("SELECT * FROM trades WHERE status IN ('waiting','open') ORDER BY s LIMIT 1").fetchone()
        if not r:return
        r=dict(r);start=r['due'] if r['last'] is None else r['last']+STEP
        for s in range(start,cut+1,STEP):
            b=self.db.execute('SELECT * FROM candles WHERE tf=3 AND s=?',(s,)).fetchone()
            if not b:
                if cut-s>=5*STEP:self.finish(r,'gap',s)
                break
            if r['status']=='waiting':
                e=b['o'];risk=r['side']*(e-r['sl'])/e;reward=r['side']*(r['tp']-e)/e
                if not (.0005<=risk<=.012 and reward>COST and (reward-COST)/(risk+COST)>=1.2):self.finish(r,'invalid_entry',s);break
                r.update(entry=e,status='open');self.db.execute("UPDATE trades SET entry=?,status='open' WHERE s=?",(e,r['s']))
            side=r['side'];sl=r['sl'];tp=r['tp'];e=r['entry']
            if (b['l']<=sl if side==1 else b['h']>=sl):self.finish(r,'SL',s,min(b['o'],sl) if side==1 else max(b['o'],sl));break
            if (b['h']>=tp if side==1 else b['l']<=tp):self.finish(r,'TP',s,tp);break
            if s>=r['due']+(HOLD-1)*STEP:self.finish(r,'timeout',s,b['c']);break
            self.db.execute('UPDATE trades SET last=? WHERE s=?',(s,r['s']));r['last']=s
    def advance(self,s,t,live=False):
        self.settle(s)
        if not live or not(self.connected and self.ack and s+STEP<=t<s+2*STEP and 0<=t-self.last<30000):return
        self.last_scan=s
        if self.execution11.disk_mode!="normal":self.note('저장 공간 보호 · 신규 연구 대기');return
        rows=self.contiguous(3,s+STEP,180)
        if len(rows)>=40:self.research_scan(rows,'live');self.scan904(rows,'live')
        if self.db.execute("SELECT 1 FROM trades WHERE status IN ('waiting','open')").fetchone():self.note('모의 포지션 진행 중');return
        if len(rows)<40:self.note(f'연속 3분봉 {len(rows)}/40개 대기');return
        self.detail=None
        for side in (1,-1):
            d=detect(rows,side)
            if d is None:continue
            self.detail=d
            if d['reason']!='후보':self.note(d['reason']);continue
            frames=[structure(self.contiguous(tf,s+STEP,120)) for tf in (15,60,240)]
            trends=[f['trend'] for f in frames if f]
            d['higher']=trends
            risk=side*(d['ref']-d['sl'])/d['ref'];reward=side*(d['tp']-d['ref'])/d['ref']
            x=[1.,clip(d['cvd']*3),clip(d['large']*8),clip(d['book'] or 0),float(d['book'] is not None),clip((reward-COST)/(risk+COST)/3),avg([side*x for x in trends]) if trends else 0.,len(trends)/3,float(d['kind']=='CHoCH')]
            w,n,win=self.model();p=sigmoid(sum(a*b for a,b in zip(w,x)));base=(win+1)/(n+2);approved=int(p>=.55 and p>(risk+COST)/(risk+reward))
            if self.db.execute('INSERT OR IGNORE INTO trades(s,side,sweep,detail,x,p,base,approved,due,tp,sl,status) VALUES(?,?,?,?,?,?,?,?,?,?,?,\'waiting\')',(s,side,d['sweep'],json.dumps(d),json.dumps(x),p,base,approved,s+2*STEP,d['tp'],d['sl'])).rowcount:
                self.note('스마트머니 연구 후보 등록');return
            self.note('동일 스윕 중복 제외');return
        if not self.detail or self.detail.get('reason')=='후보':self.note('스윕 후 구조 돌파 대기')
    def signals1211(self):
        # Read-only projection of each alert-producing engine. Never insert or settle trades here.
        result={}
        sources=[
            ('smc_ml',"SELECT m.s,m.tf,m.strategy,m.side,m.tier,m.p,m.ref,m.lim,m.entry,m.tp,m.sl,m.status,m.net,m.closed,m.exit,m.calibration_n FROM smcresearch.smc_ml_plan m","m","m.selected=1","m.s"),
            ('multi',"SELECT m.s,m.tf,m.strategy,m.side,m.tier,m.score,m.p,m.ref,m.lim,m.entry,m.tp,m.sl,m.status,m.net,m.closed,m.exit,m.projected,c.tag AS competition_tag,k.grade,k.regime FROM multi915 m LEFT JOIN comp920_pick c USING(s,tf,strategy,side) LEFT JOIN context930 k USING(s,tf,strategy,side)","m", "1", "m.s"),
            ('full',"SELECT m.s,3 AS tf,m.side,'flow' AS tier,m.p,c.c AS ref,m.entry,m.tp,m.sl,m.status,m.net,m.last,m.due FROM research903 m LEFT JOIN candles c ON c.tf=3 AND c.s=m.s","m","m.cohort='live'","m.s"),
            ('aux',"SELECT m.s,3 AS tf,m.mode,m.side,m.mode AS tier,m.p,c.c AS ref,m.entry,m.tp,m.sl,m.status,m.net,m.last,m.due FROM sample904 m LEFT JOIN candles c ON c.tf=3 AND c.s=m.s","m","m.cohort='live'","m.s"),
            ('strict',"SELECT m.s,3 AS tf,m.side,m.p,m.detail,m.entry,m.tp,m.sl,m.status,m.net,m.closed,m.exit FROM trades m","m","1","m.s"),
            ('v10',"SELECT a.s,a.tf,a.strategy,a.side,a.tier,a.regime,a.p,a.asof AS created,b.lim,b.entry,b.tp,b.sl,b.status,b.net,b.closed,b.exit FROM eval1000 a JOIN lab940_trade b USING(s,tf,strategy,side)","b","a.qualified=1 AND b.policy='reference'","a.s"),
            ('v11',"SELECT a.s,a.tf,a.strategy,a.side,a.tier,a.regime,a.created,a.selected,b.cal AS p,b.lim,b.entry,b.tp,b.sl,b.status,b.net,b.closed,b.exit FROM signal1100 a JOIN trade1100 b USING(s,tf,strategy,side)","b","a.qualified=1 AND b.policy=a.selected","a.s")]
        for source,query,alias,where,sort in sources:
            # Include ongoing positions even when older than the recent window.
            suffixes=[' ORDER BY '+sort+' DESC LIMIT 60', ' AND '+alias+".status IN ('waiting','open') ORDER BY "+sort+' DESC LIMIT 200']
            if source=='multi':suffixes.append(" AND EXISTS(SELECT 1 FROM live1212 l WHERE l.s=m.s AND l.tf=m.tf AND l.strategy=m.strategy AND l.side=m.side AND l.vstatus IN ('waiting','open')) ORDER BY m.s DESC LIMIT 200")
            for suffix in suffixes:
                for row in self.db.execute(query+' WHERE '+where+suffix):
                    r=dict(row);r['source']=source;r['signal_close']=r['s']+r['tf']*60000
                    r['prob_kind']='profit' if source in ('v10','v11') else 'tp'
                    r['entry_kind']='next_open' if source in ('full','aux','strict') else 'limit'
                    if source=='strict':
                        try:d=json.loads(r.pop('detail') or '{}');r['ref']=d.get('ref');r['kind']=d.get('kind')
                        except (ValueError,TypeError,AttributeError):r['ref']=None
                    if source in ('full','aux'):
                        # These legacy tables store last evaluated candle, not every closure timestamp.
                        r['ref_reconstructed']=True
                        if r['status'] in ('TP','SL','timeout') and r['last'] is not None:r['closed']=r['last']
                    if r.get('closed') is not None:r['closed_at']=r['closed']+(0 if source in ('v11','smc_ml') else r['tf']*60000)
                    r['id']=':'.join(map(str,(source,r['s'],r['tf'],r['side'],r.get('strategy',''),r.get('mode',''))))
                    if source=='multi':self.live1212.project(r)
                    r['plan1212']=plan1212(r['side'],r['entry'] if r['entry'] is not None else r.get('ref') if r['entry_kind']=='next_open' else r.get('lim'),r['tp'],r['sl'])
                    result[r['id']]=r
        return sorted(result.values(),key=lambda r:(r['signal_close'],r['id']),reverse=True)
    def state(self,tf=3):
        t=now();w,n,win=self.model();r=self.db.execute('SELECT * FROM trades ORDER BY s DESC LIMIT 40').fetchall();active=next((dict(x) for x in r if x['status'] in ('waiting','open')),None)
        rows=self.rows(tf,t,350); chart_rows=self.rows(tf,t,450); overlays=chart_structure(chart_rows,tf); first=rows[0]['s'] if rows else t; chart_signals=[dict(x) for x in self.db.execute('SELECT s,side,due,entry,closed,exit,status FROM trades WHERE s>=? OR closed>=? OR status IN (\'waiting\',\'open\') ORDER BY s',(first-STEP,first))]; price=self.live.get('price') if 0<=t-self.live.get('ts',0)<15000 and self.connected else None
        if active and active['status']=='open' and price:active['unrealized']=active['side']*(price/active['entry']-1)-COST
        connected=self.connected and self.ack and 0<=t-self.last<30000
        live_candle=self.live.get('forming',{}).get(tf)
        forming=live_candle[1] if (connected and live_candle and live_candle[1][0]==bucket(t,tf)
                                 and (not rows or live_candle[1][0]>rows[-1]['s'])) else None
        chart_signals += self.multi915.chart(first,tf)
        chart_signals += self.smc_ml.chart(tf,first,t)
        sr=sr_state132(self,tf,t,price)
        current_flow=market_flow42(self,t)
        decisions={str(frame):self.terminal20.direction_consensus42(frame,t,current_flow) for frame in (1,3,5)}
        fusion=self.fusion13.state(t)
        signals=final_signals42(self.db,t,decisions,self.connected and self.ack and fusion['quality']['ready'])
        cutoff=bucket(t-16000,tf)
        trend=trend_cloud_state(self.db,tf,[r for r in chart_rows if r['s']<cutoff],first,
                                expected=cutoff-tf*60000,decision=decisions.get(str(tf)))
        rf=self.rf_plus and dict(status=self.rf_plus.status(),signals=self.rf_plus.chart(self.db,first,t) if tf==1 else [])
        return dict(rf_plus=rf,trend_cloud=trend,external_consensus=self.terminal20.ensemble.snapshot(tf,first,t,rows[-1]['s']+STEP if rows else t),chart_studies=chart_studies(self.db,tf,chart_rows,first,t-16000),xgb_burst=self.terminal20.burst.state(tf,first,t),xgb_reversal=self.terminal20.xgb.state(tf,first,t,live=True),research_alerts=dict(self.research_alerts),reversal_ai=self.terminal20.reversal_marks(tf,first,t),reversal_ai_status=self.terminal20.reversal_status(tf),version=VERSION,symbol=self.symbol,direction42=decisions,final_signals42=signals,flow_trace42=flow_trace42(self.db,t),signal_trace42=dict(candidates=self.db.execute('SELECT count(*) FROM signal1100 WHERE created>=?',(t-86400000,)).fetchone()[0],checked=self.db.execute("SELECT count(*) FROM trade1100 WHERE policy='reference' AND available>=? AND net IS NOT NULL AND entry IS NOT NULL",(t-86400000,)).fetchone()[0],sent=self.db.execute("SELECT count(*) FROM outbox WHERE status='sent' AND at>=? AND msg LIKE 'V13 통합 AI | 검증 후보 | %'",(t-86400000,)).fetchone()[0]),quick_direction42=quick_direction42(current_flow,self.connected and self.ack and 0<=t-self.last<30000),horizon_research42=self.terminal20.horizon_research42(t,current_flow),market_flow42=current_flow,terminal20=self.terminal20.state(t,tf,sr),sr132=sr,instant1312=self.instant_context1312(t),macro131=self.macro131.state(t),fusion1300=fusion,performance1220=performance1220(self,t),tape1213=self.execution11.tape_state1213(),signals1211=self.signals1211(),live1212=dict(error=self.live1212.error,counts=dict(self.db.execute("SELECT vstatus,count(*) FROM live1212 GROUP BY vstatus")),verified_n=self.db.execute("SELECT count(*) FROM live1212 WHERE vnet IS NOT NULL").fetchone()[0]),flow1200=self.flow12.state(t),stability111=self.stability111.state(t),v1100=self.execution11.state(t),v1000=self.research10.state(t),lab940=self.lab940.state(t),diagnostics931=diagnostics931(self,t),gaps922=self.gap_state922(t),market916=dict(funding=self.ticker['fundingRate'][0] if self.connected and 'fundingRate' in self.ticker and 0<=t-self.ticker['fundingRate'][1]<300000 else None),market930=self.multi915.market930.state(t),multi915=self.multi915.state(),smc_ml=self.smc_ml.state(t),competition920=self.multi915.competition.state(t),research904=self.state904(t),research903=self.research_state(t),tf=tf,overlays=overlays,chart_signals=chart_signals,connected=connected,price=price,error=self.error,rest_error=self.rest_error,imported_prices=self.imported_prices,import_error=self.import_error,reason=self.reason,detail=self.detail,metrics=self.metrics(),train=n,active=active,history=[dict(x) for x in r],candles=rows,forming=forming,frames={str(f):dict(n=len(self.contiguous(f,t-16000,350)),structure=structure(self.contiguous(f,t-16000,120))) for f in TFS},flow_count=self.db.execute('SELECT count(*) FROM candles WHERE tf=3 AND flow_ok=1').fetchone()[0],book_count=self.db.execute('SELECT count(*) FROM candles WHERE tf=3 AND imb IS NOT NULL').fetchone()[0],blocks=[list(x) for x in self.db.execute('SELECT reason,n FROM diagnostic ORDER BY n DESC LIMIT 15')],telegram=self.telegram,notifications=dict(self.db.execute('SELECT status,count(*) FROM outbox GROUP BY status')),storage=bool(os.path.ismount(Path(os.environ.get('DATA_DIR','/data')))))

def archive_read904(day, targets, opener=urllib.request.urlopen):
    # Official completed UTC daily trade export, not a substitute exchange or fabricated flow.
    url=f'https://public.bybit.com/trading/{SYMBOL}/{SYMBOL}{day}.csv.gz'
    start=int(datetime.datetime.fromisoformat(day).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)
    until=start+86400000;deadline=time.monotonic()+120;seen=set();data={}
    with tempfile.TemporaryFile() as f:
        with opener(url,timeout=15) as src:
            size=0
            while True:
                chunk=src.read(1024*1024)
                if not chunk:break
                size+=len(chunk)
                if size>128*1024*1024 or time.monotonic()>deadline:raise ValueError('archive download limit')
                f.write(chunk)
        f.seek(0)
        with gzip.open(f,'rt',encoding='utf-8-sig',newline='') as stream:
            reader=csv.DictReader(stream)
            if not {'timestamp','symbol','side','size','price','trdMatchID'}<=set(reader.fieldnames or []):raise ValueError('archive schema')
            for i,r in enumerate(reader):
                if i%4096==0 and (i>8000000 or time.monotonic()>deadline):raise ValueError('archive parse limit')
                ts=float(r['timestamp'])
                if not math.isfinite(ts):raise ValueError('archive timestamp')
                ts=math.floor(ts*1000);a=bucket(ts)
                if not start<=ts<until:raise ValueError('archive day mismatch')
                if a not in targets:continue
                px=float(r['price']);q=float(r['size']);side=r['side'];ident=r['trdMatchID']
                if r['symbol']!=SYMBOL or side not in ('Buy','Sell') or not ident or len(ident)>128 or not all(math.isfinite(v) and v>0 for v in (px,q)):raise ValueError('archive trade invalid')
                if ident in seen:raise ValueError('archive duplicate trade id')
                if len(seen)>=300000:raise ValueError('archive selected trade limit')
                seen.add(ident);b=data.setdefault(a,[0.,0.,0.,0.,px,px]);j=0 if side=='Buy' else 1;b[j]+=q
                if px*q>=100000:b[j+2]+=q
                b[4]=min(b[4],px);b[5]=max(b[5],px)
    return {a:b[:4] for a,b in data.items() if abs(b[0]+b[1]-targets[a][2])<=max(1e-5,targets[a][2]*.001) and abs(b[4]-targets[a][0])<=1e-6 and abs(b[5]-targets[a][1])<=1e-6}

def archive_replay904(rows):
    # Offline chronological replay only. Fresh weights, no live data/models or alerts.
    w=[0.]*10;n=win=0;net_sum=brier=base_brier=0.;active={};last_pick={};window=[];candidates=0
    for b in rows:
        a=b['s']
        if window and a!=window[-1]['s']+STEP:window=[];active={}
        window=(window+[b])[-180:]
        for side,r in list(active.items()):
            if a<r['due']:continue
            if 'entry' not in r:
                if a!=r['due']:del active[side];continue
                e=b['o'];risk=side*(e-r['sl'])/e;reward=side*(r['tp']-e)/e
                if not (.0005<=risk<=.012 and reward>COST and (reward-COST)/(risk+COST)>=.5):del active[side];continue
                r['entry']=e
            e=r['entry'];sl=r['sl'];tp=r['tp'];px=None;y=0
            if (b['l']<=sl if side==1 else b['h']>=sl):px=min(b['o'],sl) if side==1 else max(b['o'],sl)
            elif (b['h']>=tp if side==1 else b['l']<=tp):px=tp;y=1
            elif a>=r['due']+(HOLD-1)*STEP:px=b['c']
            if px is not None:
                net_sum+=side*(px/e-1)-COST;brier+=(r['p']-y)**2;base_brier+=(r['base']-y)**2;n+=1;win+=y
                pred=sigmoid(sum(v*z for v,z in zip(w,r['x'])));w=[max(-8,min(8,v+.035*(y-pred)*z)) for v,z in zip(w,r['x'])];del active[side]
        if len(window)<40:continue
        for side in (1,-1):
            if side in active or a-last_pick.get(side,-10*STEP)<5*STEP:continue
            d=smc_observation(window,side,'full');x=d.get('x')
            if x is None:continue
            active[side]=dict(x=x,p=sigmoid(sum(v*z for v,z in zip(w,x))),base=(win+1)/(n+2),due=a+2*STEP,tp=d['tp'],sl=d['sl']);last_pick[side]=a;candidates+=1
    return dict(candidates=candidates,settled=n,tp=win/n if n else None,net=net_sum/n if n else None,brier=brier/n if n else None,baseline=base_brier/n if n else None,first=rows[0]['s'] if rows else None,last=rows[-1]['s'] if rows else None)

async def archive904(e):
    # Bounded background recovery of missing flow for previously confirmed candles only.
    while True:
        if not e.execution11.writable(now()) or e.execution11.disk_mode!='normal':await asyncio.sleep(60);continue
        try:
            if os.getenv('SMC_ARCHIVE','1')!='1':e.archive_status='비활성';await asyncio.sleep(600);continue
            t=now();day_end=t//86400000*86400000
            rows=e.db.execute("SELECT s,l,h,v FROM candles WHERE tf=3 AND flow_ok=0 AND v>0 AND s>=? AND s<? ORDER BY s DESC",(day_end-7*86400000,day_end)).fetchall()
            groups=defaultdict(dict)
            for a,l,h,v in rows:groups[datetime.datetime.fromtimestamp(a/1000,datetime.timezone.utc).date().isoformat()][a]=(l,h,v)
            eligible=[]
            for day,targets in groups.items():
                key='archive:'+day;old=e.db.execute('SELECT v FROM meta904 WHERE k=?',(key,)).fetchone()
                if not old or t-int(old[0])>=86400000:eligible.append((day,targets,key))
            if not eligible:e.archive_status='완료된 UTC 날짜의 복구 대상 대기' if not groups else '과거 CSV 일일 요청 대기'
            else:
                day,targets,key=eligible[0];e.db.execute('INSERT OR REPLACE INTO meta904 VALUES(?,?)',(key,str(t)));e.db.commit();e.archive_status=day+' CSV 검증 중'
                # Limit selected bars per day to 64 to bound memory. No writes from worker thread.
                targets=dict(list(targets.items())[:64]);result=await asyncio.to_thread(archive_read904,day,targets);n=0
                for a,b in result.items():
                    l,h,v=targets[a];n+=e.db.execute("UPDATE candles SET buy=?,sell=?,lb=?,ls=?,flow_ok=1,source='archive_flow' WHERE tf=3 AND s=? AND flow_ok=0 AND l=? AND h=? AND v=?",(*b,a,l,h,v)).rowcount
                e.db.commit();e.archive_status=f'{day} · 검증 복구 {n}/{len(targets)}봉'
                if n:
                    history=e.rows(3,day_end,2000);report=await asyncio.to_thread(archive_replay904,history);e.db.execute("INSERT OR REPLACE INTO meta904 VALUES('archive_report',?)",(json.dumps(report,allow_nan=False),));e.db.commit()
        except asyncio.CancelledError:raise
        except Exception as ex:e.archive_status='공식 CSV 복구 실패 · '+type(ex).__name__+(': '+str(ex)[:120] if isinstance(ex,ValueError) else '')+(' HTTP '+str(ex.code) if hasattr(ex,'code') else '')
        await asyncio.sleep(3600)

class BoundedArchive922:
    def __init__(self, stream, deadline):
        self.stream=stream
        self.deadline=deadline
        self.size=0

    def read(self, size):
        if time.monotonic()>self.deadline:
            raise ValueError('archive download timeout')
        data=self.stream.read(size)
        self.size+=len(data)
        if self.size>384*1024*1024:
            raise ValueError('archive download limit')
        return data


def archive_minutes922(day, targets, opener=urllib.request.urlopen, *, symbol=SYMBOL):
    if symbol not in (SYMBOL,ETH_SYMBOL):
        raise ValueError('archive market mismatch')
    day=datetime.date.fromisoformat(day).isoformat()
    url=f'https://public.bybit.com/trading/{symbol}/{symbol}{day}.csv.gz'
    start=int(datetime.datetime.fromisoformat(day).replace(tzinfo=datetime.timezone.utc).timestamp()*1000);until=start+86400000
    deadline=time.monotonic()+240;data={};seen=set()
    # The compressed BTC daily archive can exceed 128 MiB. Stream without writing
    # the download into temporary storage shared with the trading service.
    with opener(url,timeout=15) as src:
        with gzip.open(BoundedArchive922(src,deadline),'rt',encoding='utf-8-sig',newline='') as stream:
            reader=csv.DictReader(stream)
            if not {'timestamp','symbol','side','size','price','trdMatchID'}<=set(reader.fieldnames or []):raise ValueError('archive schema')
            for i,r in enumerate(reader):
                if i%4096==0 and (i>16000000 or time.monotonic()>deadline):raise ValueError('archive parse limit')
                ts=float(r['timestamp'])
                if not math.isfinite(ts) or not start<=ts*1000<until:raise ValueError('archive day mismatch')
                a=bucket(int(ts*1000),1)
                if a not in targets:continue
                px=float(r['price']);q=float(r['size']);ident=r['trdMatchID']
                if r['symbol']!=symbol or r['side'] not in ('Buy','Sell') or not ident or len(ident)>128 or not all(math.isfinite(x) and x>0 for x in (px,q)):raise ValueError('archive invalid trade')
                if ident in seen or len(seen)>=300000:raise ValueError('archive duplicate/limit')
                seen.add(ident)
                if a not in data:data[a]=[px,px,px,px,q,ts,ts,False,False];continue
                b=data[a];b[1]=max(b[1],px);b[2]=min(b[2],px);b[4]+=q
                if ts<b[5]:b[0]=px;b[5]=ts;b[7]=False
                elif ts==b[5] and px!=b[0]:b[7]=True
                if ts>b[6]:b[3]=px;b[6]=ts;b[8]=False
                elif ts==b[6] and px!=b[3]:b[8]=True
    return {a:tuple(b[:5]) for a,b in data.items() if not b[7] and not b[8] and valid(*b[:5])}

def apply_archive922(e, anchors, result):
    # Require exact OHLC, volume to exchange precision, and agreement with every existing minute.
    n=0
    def match(a,b):return all(abs(x-y)<=1e-6 for x,y in zip(a[:4],b[:4])) and abs(a[4]-b[4])<=.00001
    for key,anchor in anchors.items():
        tf,a=key if isinstance(key,tuple) else (5,key)
        if tf not in (3,5):continue
        mins=[a+i*60000 for i in range(tf)]
        if any(x not in result for x in mins):continue
        g=[result[x] for x in mins];v=(g[0][0],max(x[1] for x in g),min(x[2] for x in g),g[-1][3],sum(x[4] for x in g))
        if not match(v,anchor):continue
        old={r[0]:tuple(r[1:]) for r in e.db.execute('SELECT s,o,h,l,c,v FROM candles WHERE tf=1 AND s>=? AND s<?',(a,a+tf*60000))}
        if any(not match(result[x],y) for x,y in old.items()):continue
        for x in mins:
            if x not in old:n+=int(e.insert(1,x,result[x],'archive_price'))
    e.db.commit();return n

def next_archive_gap922(db,t):
    end=t//86400000*86400000
    for day_end in (end,end-86400000):
        day_start=day_end-86400000
        day=datetime.datetime.fromtimestamp(day_start/1000,datetime.timezone.utc).date().isoformat()
        key='price_archive:'+day
        last=db.execute('SELECT v FROM meta922 WHERE k=?',(key,)).fetchone()
        if last and t-int(last[0])<21600000:
            continue
        cursor_key='price_archive_cursor:'+day
        old_cursor=db.execute('SELECT v FROM meta922 WHERE k=?',(cursor_key,)).fetchone()
        cursor=tuple(json.loads(old_cursor[0])) if old_cursor else (day_start-1,0)
        def anchors_after(position):
            return db.execute("""SELECT c.tf,c.s,c.o,c.h,c.l,c.c,c.v FROM candles c
                WHERE c.tf IN (3,5) AND c.s>=? AND c.s<? AND (c.s,c.tf)>(?,?)
                  AND c.source IN ('ws','ws_price','rest','ws_backup','legacy_flow')
                  AND (SELECT count(*) FROM candles m WHERE m.tf=1
                       AND m.s>=c.s AND m.s<c.s+c.tf*60000)<c.tf
                ORDER BY c.s,c.tf LIMIT 48""",(day_start,day_end,*position)).fetchall()
        rows=anchors_after(cursor)
        if not rows and old_cursor:
            rows=anchors_after((day_start-1,0))
        if rows:
            return day,key,cursor_key,(rows[-1][1],rows[-1][0]),{(r[0],r[1]):tuple(r[2:]) for r in rows}
    return None


async def archive_gap922(e):
    while True:
        if not e.execution11.writable(now()) or e.execution11.disk_mode!='normal':await asyncio.sleep(60);continue
        try:
            if os.getenv('SMC_ARCHIVE','1')!='1':e.archive_price922='비활성';await asyncio.sleep(600);continue
            t=now()
            window=next_archive_gap922(e.db,t)
            if window:
                day,key,cursor_key,cursor,anchors=window
                with e.db:
                    e.db.execute('INSERT OR REPLACE INTO meta922 VALUES(?,?)',(key,str(t)))
                e.archive_price922=day+' 공식 CSV 검증 중'
                targets={a+i*60000 for tf,a in anchors for i in range(tf)}
                data=await asyncio.to_thread(archive_minutes922,day,targets,symbol=e.symbol)
                if e.execution11.writable(now()) and e.execution11.disk_mode=='normal':
                    n=apply_archive922(e,anchors,data)
                    with e.db:
                        e.db.execute('INSERT OR REPLACE INTO meta922 VALUES(?,?)',(cursor_key,json.dumps(cursor)))
                    e.recovered922+=n
                    if n:
                        e.fast_repair922(now(),force=True)
                        if e.rf_plus:e.rf_plus.wake.set()
                    e.archive_price922=f'{day} 검증 복구 {n}개'
            else:
                e.archive_price922='완료 UTC 날짜의 복구 대상/재시도 대기'
        except asyncio.CancelledError:raise
        except Exception as ex:e.archive_price922='가격 CSV 복구 실패 · '+type(ex).__name__+(': '+str(ex)[:120] if isinstance(ex,ValueError) else '')
        await asyncio.sleep(1800)

async def backup922(e):
    args=[f'publicTrade.{e.symbol}',f'tickers.{e.symbol}'];delay=1
    while True:
        if not e.execution11.writable(now()):await asyncio.sleep(10);continue
        receiver=Receiver111(args);ack=False;ack_since=None;started_connect=time.monotonic()
        try:
            receiver.thread.start()
            while True:
                if not e.execution11.writable(now()):raise ConnectionError('저장 공간 보호 중지')
                if receiver.overflow or receiver.done.is_set():raise ConnectionError(receiver.error or '보조 수신 종료')
                started=time.monotonic()
                while time.monotonic()-started<.012:
                    item=receiver.pop()
                    if item is None:break
                    t,raw=item
                    if now()-t>10000:raise ConnectionError('보조 수신 처리 지연')
                    p=json.loads(raw)
                    if p.get('op')=='subscribe':
                        if not p.get('success'):raise ValueError('보조 구독 실패')
                        ack=True;e.backup922=True;ack_since=time.monotonic();e.execution11.tape_link('backup',t,True)
                    topic=p.get('topic','')
                    if ack and topic==f'publicTrade.{e.symbol}':e.execution11.tape_feed(p,t,'backup')
                    elif ack and topic==f'tickers.{e.symbol}':e.execution11.funding_feed(p,t,'backup')
                    if ack:e.backup_last922=t;e.backup_error922=''
                if ack and time.monotonic()-ack_since>=60:delay=1
                if not ack and time.monotonic()-started_connect>30:raise ConnectionError('보조 구독 응답 지연')
                await asyncio.sleep(.01 if not receiver.q.empty() else .025)
        except asyncio.CancelledError:raise
        except Exception as ex:e.backup_error922=type(ex).__name__+' · '+str(ex)[:90]
        finally:
            receiver.stop.set();e.backup922=False;e.execution11.tape_link('backup',now(),False)
            if receiver.thread.is_alive():await asyncio.to_thread(receiver.thread.join,17)
        e.stability111.backup_reconnects+=1;e.stability111.backup_backoff=delay
        await asyncio.sleep(delay+random.uniform(0,delay*.15));delay=min(60,delay*2)

class Receiver111:
    """Socket owns its own event loop. The engine remains the sole live SQLite writer."""
    def __init__(self,args,*,confirmed_only=False):
        self.args=args;self.q=queue.Queue(maxsize=512);self.stop=threading.Event();self.done=threading.Event();self.lock=threading.Lock();self.bytes=0;self.error='';self.overflow=False
        self.confirmed_only=confirmed_only
        self.thread=threading.Thread(target=self.run,daemon=True,name='smc-ws-receiver')
    def run(self):
        try:asyncio.run(self.receive())
        except Exception as ex:self.error=type(ex).__name__+' · '+str(ex)[:100]
        finally:self.done.set()
    async def receive(self):
        async with ClientSession(timeout=ClientTimeout(total=None,sock_connect=15)) as sess:
            async with sess.ws_connect(WS,heartbeat=20,max_msg_size=4*1024*1024) as ws:
                await ws.send_json({'op':'subscribe','args':self.args});ping=time.monotonic();last=ping
                while not self.stop.is_set():
                    try:m=await asyncio.wait_for(ws.receive(),timeout=1)
                    except asyncio.TimeoutError:m=None
                    t=now()
                    if m is not None:
                        if m.type!=WSMsgType.TEXT:raise ConnectionError('WebSocket 종료')
                        raw=m.data;last=time.monotonic()
                        if not self.confirmed_only or confirmed_frame922(raw):
                            n=len(raw.encode())
                            with self.lock:
                                if self.bytes+n>12*1024**2 or self.q.full():self.overflow=True;raise ConnectionError('수신 큐 초과 · 불완전 구간 제외')
                                self.q.put_nowait((t,raw,n));self.bytes+=n
                    if time.monotonic()-ping>=20:await ws.send_json({'op':'ping'});ping=time.monotonic()
                    if time.monotonic()-last>35:raise ConnectionError('실시간 수신 지연')
    def pop(self):
        with self.lock:
            try:t,raw,n=self.q.get_nowait()
            except queue.Empty:return None
            self.bytes-=n;return t,raw


def confirmed_frame922(raw):
    try:
        frame=json.loads(raw)
    except (ValueError, TypeError):
        return False
    if not isinstance(frame, dict):
        return False
    if frame.get('op')=='subscribe':
        return True
    data=frame.get('data')
    return isinstance(data,list) and any(isinstance(row,dict) and row.get('confirm') is True for row in data)


def save_confirmed_frame922(e, frame, received):
    topic=frame.get('topic','')
    allowed={f'kline.{tf}.{e.symbol}':tf for tf in TFS}
    tf=allowed.get(topic) if isinstance(topic,str) else None
    data=frame.get('data')
    if tf is None or not isinstance(data,list):
        return 0
    step=tf*60000
    count=0
    for row in data:
        if not isinstance(row,dict) or row.get('confirm') is not True:
            continue
        try:
            stamp=int(str(row['start']))
            values=tuple(float(row[key]) for key in ('open','high','low','close','volume'))
            boundary=stamp+step
            # Bybit's end timestamp is inclusive.
            if 'end' in row and int(str(row['end']))!=boundary-1:
                continue
        except (KeyError,TypeError,ValueError,OverflowError):
            continue
        if stamp>=0 and stamp%step==0 and boundary<=received and valid(*values):
            count+=int(e.price922(tf,stamp,values,'ws_backup'))
    return count


def start_confirmed_feed922(symbol):
    receiver=Receiver111([f'kline.{tf}.{symbol}' for tf in TFS],confirmed_only=True)
    receiver.thread.start()
    return receiver


async def confirmed_feed922(e):
    """Persist closed-price frames even when the transport ends with frames queued."""
    receiver=getattr(e,'startup_confirmed_feed922',None)
    state=e.confirmed_stream922
    delay=1
    while True:
        if not e.execution11.writable(now()):
            if receiver:
                receiver.stop.set()
                if receiver.thread.is_alive():await asyncio.to_thread(receiver.thread.join,17)
                receiver=None
            await asyncio.sleep(10)
            continue
        receiver=receiver or start_confirmed_feed922(e.symbol)
        ack_since=None
        connect_started=time.monotonic()
        try:
            while e.execution11.writable(now()):
                item=receiver.pop()
                if item is None:
                    if receiver.done.is_set():
                        raise ConnectionError(receiver.error or '확정봉 수신 종료')
                    if ack_since is None and time.monotonic()-connect_started>30:
                        raise ConnectionError('확정봉 구독 응답 지연')
                    await asyncio.sleep(.05)
                    continue
                received,raw=item
                frame=json.loads(raw)
                if frame.get('op')=='subscribe':
                    if not frame.get('success'):
                        raise ConnectionError('확정봉 구독 거부')
                    ack_since=time.monotonic()
                    state.update(connected=True,error='')
                elif ack_since is not None:
                    state['last_at']=received
                    state['saved']+=save_confirmed_frame922(e,frame,received)
                    if time.monotonic()-ack_since>=60:
                        delay=1
            state['error']='저장 공간 보호 중지'
        except asyncio.CancelledError:
            raise
        except (ConnectionError,sqlite3.Error) as ex:
            if isinstance(ex,sqlite3.Error):e.db.rollback()
            state['error']=str(ex)[:100]
        finally:
            state['connected']=False
            receiver.stop.set()
            if receiver.thread.is_alive():await asyncio.to_thread(receiver.thread.join,17)
        receiver=None
        await asyncio.sleep(delay+random.uniform(0,delay*.15))
        delay=min(30,delay*2)

async def collect(e):
    args=[f'publicTrade.{e.symbol}',f'orderbook.50.{e.symbol}',f'tickers.{e.symbol}',f'allLiquidation.{e.symbol}']+[f'kline.{tf}.{e.symbol}' for tf in TFS]
    delay=1;z=e.stability111
    while True:
        if not e.execution11.writable(now()):await asyncio.sleep(10);continue
        receiver=Receiver111(args);ack_since=None;flush=0
        try:
            e.begin(now());receiver.thread.start()
            while True:
                if not e.execution11.writable(now()):raise ConnectionError('가격 저장 공간 최저 한계')
                if receiver.overflow:z.queue_overflow+=1;raise ConnectionError('수신 큐 초과 · 수급 제외')
                if receiver.done.is_set():raise ConnectionError(receiver.error or '수신 종료')
                z.queue_peak=max(z.queue_peak,receiver.q.qsize())
                # Bounded time slice; drain in exchange receive order with actual receive timestamps.
                started=time.monotonic()
                while time.monotonic()-started<.015:
                    item=receiver.pop()
                    if item is None:break
                    ts,raw=item;z.delay_ms=max(0,now()-ts)
                    if z.delay_ms>10000:raise ConnectionError('수신 처리 지연 · 불완전 구간 제외')
                    e.feed(json.loads(raw),ts)
                    if z.book_resync:raise ConnectionError('호가 스냅샷 재동기화')
                    if e.ack and ack_since is None:ack_since=time.monotonic()
                t=now()
                if e.ack:
                    e.error=''
                    if time.monotonic()-ack_since>=60:delay=1
                elif t-e.since>30000:raise ConnectionError('구독 응답 지연')
                if receiver.q.empty() and t-flush>=1000 and e.ack:e.live1212.drain(t);e.flush(t);flush=t
                await asyncio.sleep(.01 if not receiver.q.empty() else .025)
        except asyncio.CancelledError:raise
        except Exception as ex:e.error=type(ex).__name__+' · '+str(ex)[:100]
        finally:
            receiver.stop.set();e.connected=e.ack=False;e.flows={};e.live1212.reset(now());e.execution11.reset(now());z.reset(now());e.flow12.reset(now())
            # Await socket shutdown without blocking engine; thread has bounded receive/connect timeout.
            if receiver.thread.is_alive():await asyncio.to_thread(receiver.thread.join,17)
        z.reconnects+=1;z.backoff=delay
        await asyncio.sleep(delay+random.uniform(0,delay*.15));delay=min(60,delay*2)

async def lag111(e):
    while True:
        start=time.monotonic();await asyncio.sleep(.5);v=round(max(0,time.monotonic()-start-.5)*1000,1)
        e.stability111.loop_lag=v;e.stability111.loop_peak=max(e.stability111.loop_peak,v)

def rest_funding_message(payload):
    if not isinstance(payload, dict) or payload.get('retCode') != 0:
        raise ValueError('펀딩 티커 REST 응답 실패')
    result = payload.get('result')
    if not isinstance(result, dict) or result.get('category') != 'linear':
        raise ValueError('펀딩 티커 종류 불일치')
    rows = result.get('list')
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict) or rows[0].get('symbol') != SYMBOL:
        raise ValueError('펀딩 티커 종목 불일치')
    return {'type': 'snapshot', 'ts': payload.get('time'), 'data': rows[0]}


async def funding_ticker_once(session, execution):
    source = 'ticker_retry'
    topic = f'tickers.{SYMBOL}'
    execution.funding_sources[source] = {'fields': {}, 'ts': 0}
    async with asyncio.timeout(20):
        async with session.ws_connect(WS, max_msg_size=128 * 1024) as socket:
            await socket.send_json({'op': 'subscribe', 'args': [topic]})
            async for message in socket:
                if message.type != WSMsgType.TEXT:
                    continue
                payload = message.json()
                if payload.get('op') == 'subscribe' and not payload.get('success'):
                    raise ConnectionError('펀딩 티커 구독 거부')
                if payload.get('topic') != topic:
                    continue
                if execution.funding_feed(payload, now(), source):
                    return True
                if now() - execution.last_funding_write < 75000:
                    return False
    return False


async def funding_reconnect42(e):
    execution = e.execution11
    counts = execution.funding_diag['ticker_retry']['counts']
    async with ClientSession(timeout=ClientTimeout(total=None, sock_connect=8)) as session:
        while True:
            stamp = now()
            if stamp - execution.last_funding_write >= 75000 and execution.writable(stamp):
                counts['attempts'] += 1
                try:
                    if await funding_ticker_once(session, execution):
                        e.db.commit()
                except asyncio.CancelledError:
                    raise
                except TimeoutError:
                    counts['timeout'] += 1
                except sqlite3.Error:
                    counts['write_error'] += 1
                except (ValueError, TypeError, AttributeError, ConnectionError, OSError):
                    counts['connection_or_message_error'] += 1
                except ClientError:
                    counts['connection_or_message_error'] += 1
            await asyncio.sleep(30)


async def funding_recover42(e):
    execution = e.execution11
    counts = execution.funding_diag['rest']['counts']
    async with ClientSession(timeout=ClientTimeout(total=8)) as session:
        while True:
            stamp = now()
            delay = 30
            if stamp - execution.last_funding_write >= 75000 and execution.writable(stamp):
                try:
                    counts['requests'] += 1
                    async with session.get('https://api.bybit.com/v5/market/tickers',
                                           params={'category': 'linear', 'symbol': SYMBOL}) as response:
                        response.raise_for_status()
                        payload = await response.json()
                    if execution.funding_feed(rest_funding_message(payload), now(), 'rest'):
                        e.db.commit()
                except asyncio.CancelledError:
                    raise
                except sqlite3.Error:
                    counts['write_error'] += 1
                    delay = 120
                except (ValueError, TypeError):
                    counts['invalid_response'] += 1
                    delay = 120
                except Exception as ex:
                    status = getattr(ex, 'status', 0)
                    counts[f'http_{status}' if status else 'request_error'] += 1
                    delay = 3600 if status == 403 else 300 if status == 429 else 120
            await asyncio.sleep(delay)


async def collect_coinbase42(e):
    flow = e.coinbase42
    delay = 1
    async with ClientSession(timeout=ClientTimeout(total=None,sock_connect=8)) as session:
        while True:
            try:
                async with session.ws_connect('wss://ws-feed.exchange.coinbase.com',
                                              heartbeat=20,max_msg_size=128*1024) as socket:
                    start = now()
                    await socket.send_json({'type':'subscribe','product_ids':[flow.product],
                                            'channels':['matches','heartbeat']})
                    while True:
                        message = await socket.receive(timeout=10)
                        if message.type != WSMsgType.TEXT:
                            raise ConnectionError('현물 연결 종료')
                        received = now()
                        payload = message.json()
                        if payload.get('type') == 'error':
                            raise ConnectionError('현물 구독 거부')
                        flow.feed(payload,received)
                        if received - (flow.last_heartbeat or start) >= 10000:
                            raise ConnectionError('현물 연결 확인 지연')
                        if flow.checked and received-flow.checked<10000:
                            delay=1
                            flow.error=''
            except asyncio.CancelledError:
                raise
            except (ClientError, OSError, ValueError, KeyError, TypeError, AttributeError) as ex:
                flow.error=type(ex).__name__
            finally:
                flow.reset()
            await asyncio.sleep(delay + random.uniform(0, delay*.15))
            delay=min(60,delay*2)


def rest_denial(status, body):
    message = body.lower()
    if status == 429 or any(s in message for s in ('too frequent', 'rate limit', 'too many requests')):
        return '요청량 제한', 660000
    if status == 451 or any(s in message for s in ('restricted location', 'country', 'region', 'jurisdiction', 'geographic')):
        return '접속 지역 제한', 3600000
    return '접근 거부 · 사유 미확인', 660000


async def read_recovery_candles(e, sess, tf, begin, end):
    step = tf * 60000
    params = dict(category='linear', symbol=e.symbol, interval=str(tf), start=begin,
                  end=end-1, limit=(end-begin)//step)
    errors = []
    for url in (e.rest_host, REST_BACKUP if e.rest_host == REST else REST):
        name = 'Bybit 기본' if url == REST else 'Bybit 공식 보조'
        try:
            async with sess.get(url, params=params) as resp:
                status = getattr(resp,'status',200)
                if status in (401,403,429,451):
                    try:
                        body = (await resp.content.read(2048)).decode('utf-8','replace')
                    except (ClientError, asyncio.TimeoutError, OSError):
                        body = ''
                    reason, cooldown = rest_denial(status,body)
                    error = f'HTTP {status} · {reason}'
                    e.rest_host_status[name] = error
                    errors.append(f'{name} {error}')
                    return {}, ' / '.join(errors), cooldown
                resp.raise_for_status()
                payload = await resp.json()
            if isinstance(payload,dict) and payload.get('retCode') in (10006,10429):
                e.rest_host_status[name] = '요청량 제한'
                return {}, name+' · 요청량 제한', 660000
            if isinstance(payload,dict) and payload.get('retCode') in (10009,10024):
                e.rest_host_status[name] = 'API 접속 제한'
                return {}, name+' · API 접속 제한', 3600000
            rows = parse_rest_candles(payload,step,begin,end,symbol=e.symbol)
            if not rows:
                e.rest_host_status[name] = '요청한 확정봉 미수신'
                errors.append(f'{name} 요청한 확정봉 미수신')
                continue
            e.rest_host = url
            e.rest_host_status[name] = '확정봉 검증 성공'
            return rows, '', 0
        except (ClientError, asyncio.TimeoutError, ValueError, OSError) as ex:
            code = getattr(ex,'status',0)
            error = f'HTTP {code}' if code else '응답 검증 실패' if isinstance(ex,ValueError) else '연결 실패'
            e.rest_host_status[name] = error
            errors.append(f'{name} {error}')
            if isinstance(ex,ValueError) or (code and code not in (408,425) and not 500<=code<=599):
                break
    return {}, ' / '.join(errors), 0


def rest_repair_range(db,tf,end):
    """Fetch a bounded contiguous run of missing candles, prioritizing the recent window."""
    step=tf*60000
    first=end-350*step
    saved={r[0] for r in db.execute('SELECT s FROM candles WHERE tf=? AND s>=? AND s<?',(tf,first,end))}
    latest_missing=next((s for s in range(end-step,first-step,-step) if s not in saved),None)
    if latest_missing is None:
        return None
    begin=latest_missing
    while begin>max(first,latest_missing-29*step) and begin-step not in saved:
        begin-=step
    return begin,latest_missing+step


async def recover(e):
    async with ClientSession(timeout=ClientTimeout(total=15)) as sess:
        while True:
            if not e.execution11.writable(now()):await asyncio.sleep(60);continue
            e.fast_repair922(now())
            for tf in TFS:
                if now()<e.rest_due.get(tf,0):continue
                end = bucket(now() - 20000, tf)
                gap = rest_repair_range(e.db,tf,end)
                if gap is None:
                    e.rest_errors.pop(tf,None)
                    e.rest_due.pop(tf,None)
                    continue
                begin,stop=gap
                rows, error, cooldown = await read_recovery_candles(e,sess,tf,begin,stop)
                inserted=0
                if rows and e.execution11.writable(now()):
                    repaired_at=now()
                    inserted=recovery_audit.record_official_candles(e,tf,rows,repaired_at)
                    e.rest_recovered+=inserted
                    if inserted:
                        e.fast_repair922(repaired_at,force=tf in (1,3))
                        if e.rf_plus:e.rf_plus.wake.set()
                    remaining = rest_repair_range(e.db,tf,end)
                    if remaining:
                        still_requested=begin<=remaining[0]<stop
                        if still_requested:
                            error='공식 REST 일부 복구 · 요청 구간 미수신' if inserted else '공식 REST 진전 없음 · 요청 구간 미수신'
                if error:
                    e.rest_errors[tf] = error
                else:
                    e.rest_errors.pop(tf,None)
                if error or cooldown:
                    e.rest_due[tf]=now()+max(cooldown,30000 if inserted else 120000)
                else:
                    e.rest_due.pop(tf,None)
                if cooldown:
                    with e.db:
                        e.db.executemany("INSERT OR REPLACE INTO meta922 VALUES(?,?)",
                                         (('rest_shared_until',str(e.rest_due[tf])),('rest_shared_issue',error)))
                    for other in TFS:
                        e.rest_due[other]=max(e.rest_due.get(other,0),e.rest_due[tf])
                        if other!=tf:e.rest_errors[other]=error
                    break
                await asyncio.sleep(.15)
            e.rest_error=' / '.join(f'{tf}분: {err}' for tf,err in sorted(e.rest_errors.items()))
            if now()-e.last_aggregate>=60000:e.restore_local1311(now());e.aggregate_prices(now());e.last_aggregate=now()
            repair_recent_flow(e,now())
            e.settle(bucket(now())-2*STEP);e.research_settle(bucket(now())-2*STEP);e.settle904(bucket(now())-2*STEP);e.db.commit()
            # V11: do not prune persisted price/flow candles or training records.
            e.db.execute("DELETE FROM outbox WHERE status!='pending' AND at<?",(now()-7*86400000,));e.db.commit()
            await asyncio.sleep(30)


def repair_recent_flow(e,t):
    end = bucket(t - 16000,3)
    # Only recombine persisted one-minute observations from an already observed
    # interval. Flow12 still checks time continuity and same-venue OHLCV.
    rows = e.db.execute("""SELECT c.s FROM candles c
        LEFT JOIN flow1200 f ON f.tf=3 AND f.s=c.s
        WHERE c.tf=3 AND c.s>=? AND c.s<? AND (f.status IS NULL OR f.status='unverified')
        AND (SELECT count(*) FROM flow1200 m WHERE m.tf=1 AND m.s>=c.s AND m.s<c.s+?
             AND m.status IN ('ok','anchored_open') AND m.buy IS NOT NULL AND m.sell IS NOT NULL)=3
        ORDER BY c.s""",(end-20*STEP,end,STEP)).fetchall()
    if rows:
        e.flow12.aggregate(t, repair=[row[0] for row in rows])
    # The 3m OI is the final verified 1m observation already stored for it.
    e.db.execute("""UPDATE flow1200 AS f SET oi=(SELECT m.oi FROM flow1200 m
        WHERE m.tf=1 AND m.s=f.s+120000 AND m.status IN ('ok','anchored_open'))
        WHERE f.tf=3 AND f.s>=? AND f.s<? AND f.oi IS NULL AND f.status IN ('ok','anchored_open')
        AND EXISTS(SELECT 1 FROM flow1200 m WHERE m.tf=1 AND m.s=f.s+120000
                   AND m.status IN ('ok','anchored_open') AND m.oi IS NOT NULL)""",(end-20*STEP,end))

# V10.0.2: authenticated copy-button test, isolated from trading and learning.
TELEGRAM_COPY_TEST = ('🧪 테스트 알림 | 🟢 LONG\n'
                      'BTCUSDT · 복사 기능 테스트\n\n'
                      '📍 체결가 51,400.00\n🎯 TP 51,750.00\n🛑 SL 51,250.00\n\n'
                      '테스트용 가상 가격 · 실제 매매 신호 아님')
# V10.0.1: Telegram copy buttons, without changing persisted outbox messages.
# Recognize the old V10 verified format as well as standard alert_prices lines.
_ALERT_PRICE = r'(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.[0-9]+)?'
_COPY_PRICE = re.compile(rf'^(?P<icon>📍|🎯|🛑)[ \t]+(?:(?P<label>지정가|기준가|진입가|체결가|목표가|손절가|TP|SL)[ \t]+)?(?P<price>{_ALERT_PRICE})$')
_TIER_TARGET = re.compile(rf'[123]차 목표가[ \t]+(?P<price>{_ALERT_PRICE})')
_TELEGRAM_ROE_LEVERAGE=50

def telegram_payload(chat,msg):
    payload={'chat_id':chat,'text':msg};lines=[];buttons={};titled=False
    source=msg.split('\n')
    directions=re.findall(r'\b(?:LONG|SHORT)\b|(?<=\()[롱숏](?=\))',source[0])
    sides={1 if word in ('LONG','롱') else -1 for word in directions}
    side=next(iter(sides)) if len(sides)==1 else 0
    for kind,prefix in RESEARCH_ALERT_PREFIX.items():
        heading=source[0].removeprefix(prefix)
        if heading!=source[0] and heading.startswith(tuple(f'{label} · ' for label in ALERT_SIDE.values())):
            # The stored first line stays as it is; the cloud mark moves into the title.
            cloud=kind=='rf' and len(source)>1 and source[1]==rf_plus.CLOUD_MARK
            lines.extend((f'<b>{"⭐ 구름 필터 · " if cloud else ""}{html.escape(heading)}</b>',ALERT_TITLE[kind]))
            source=source[2 if cloud else 1:];titled=True
            break
    matches=[_COPY_PRICE.fullmatch(line) for line in source]
    entry_labels=('지정가','기준가','진입가','체결가')
    entry=next((float(m['price'].replace(',','')) for m in matches
                if m and m['icon']=='📍' and (m['label'] is None or m['label'] in entry_labels)),0)
    has_roe=False

    def roe_suffix(price):
        nonlocal has_roe
        price=float(price.replace(',',''))
        if side and entry>0 and price>0:
            roe=side*(price-entry)/entry*_TELEGRAM_ROE_LEVERAGE*100
            if math.isfinite(roe):
                has_roe=True
                return f' · {roe:+.2f}%'
        return ''

    for line,m in zip(source,matches):
        if not m:
            target=_TIER_TARGET.fullmatch(line)
            lines.append(html.escape(line)+(roe_suffix(target['price']) if target else ''));continue
        icon,label,price=m.group('icon','label','price')
        field={'📍':'entry','🎯':'tp','🛑':'sl'}[icon]
        allowed={'entry':entry_labels,'tp':('TP','목표가'),'sl':('SL','손절가')}[field]
        if label is not None and label not in allowed:
            lines.append(html.escape(line));continue
        label=label or {'entry':'지정가','tp':'TP','sl':'SL'}[field]
        # Copy precisely the shown price, stripping only thousands separators.
        plain=price.replace(',','')
        if len(plain)>256 or field in buttons:
            lines.append(html.escape(line));continue
        suffix=roe_suffix(plain) if field!='entry' else ''
        lines.append(f'{icon} {label}  <code>{plain}</code>{suffix}')
        buttons[field]={'text':label+' 복사','copy_text':{'text':plain}}
    if buttons:
        if has_roe:
            lines.append(f'\n{_TELEGRAM_ROE_LEVERAGE}배 예상 ROE · 수수료·펀딩 제외')
        payload.update(text='\n'.join(lines),parse_mode='HTML',reply_markup={'inline_keyboard':[[buttons[k] for k in ('entry','tp','sl') if k in buttons]]})
    elif titled:
        # No price to copy (a weak level, an outside-market note): the same bold side line and title, without buttons.
        payload.update(text='\n'.join(lines),parse_mode='HTML')
    return payload

async def telegram_send_copy(sess,url,chat,msg):
    payload=telegram_payload(chat,msg)
    async with sess.post(url,json=payload) as res:
        status=res.status;j=await res.json()
    # Only retry immediately when Telegram explicitly rejected the keyboard.
    # Network failures are left to the existing outbox retry policy.
    desc=str(j.get('description','')).lower()
    if msg!=TELEGRAM_COPY_TEST and status==400 and j.get('ok') is False and 'reply_markup' in payload and any(k in desc for k in ('keyboard','button','copy_text','reply markup','reply_markup')):
        payload.pop('reply_markup')
        async with sess.post(url,json=payload) as res:
            status=res.status;j=await res.json()
    return status,j

def pending_telegram(e,t):
    final='V13 통합 AI | 검증 후보 | %'
    rf=RESEARCH_ALERT_PREFIX['rf']+'%'
    enabled=[prefix+'%' for kind,prefix in RESEARCH_ALERT_PREFIX.items() if e.research_alerts[kind]]
    rule=' OR '.join(['msg LIKE ?','msg=?',*(['msg LIKE ?']*len(enabled))])
    return e.db.execute(f'''SELECT * FROM outbox WHERE status='pending' AND next<=? AND ({rule})
        ORDER BY CASE WHEN msg LIKE ? OR msg=? THEN 0 WHEN msg LIKE ? THEN 1 ELSE 2 END,id LIMIT 1''',
        (t,final,TELEGRAM_COPY_TEST,*enabled,final,TELEGRAM_COPY_TEST,rf)).fetchone()

async def notify(e):
    if not e.telegram:return
    async with ClientSession(timeout=ClientTimeout(total=12)) as sess:
        while True:
            e.telegram_ready.clear()
            t=now();e.db.execute("UPDATE outbox SET status='expired' WHERE status='pending' AND at<?",(t-300000,));e.db.commit()
            r=pending_telegram(e,t)
            if r:
                ok=False;wait=15
                started=now()
                try:
                    status,j=await telegram_send_copy(sess,'https://api.telegram.org/bot'+e.token+'/sendMessage',e.chat,r['msg'])
                    ok=status==200 and j.get('ok') is True;wait=max(15,min(120,int(j.get('parameters',{}).get('retry_after',15))))
                except asyncio.CancelledError:raise
                except Exception:pass
                finished=now()
                with e.db:
                    updated=e.db.execute("UPDATE outbox SET status=?,attempt=attempt+1,next=? WHERE id=? AND (status='pending' OR (? AND status='expired'))",
                                         ('sent' if ok else 'failed' if r['attempt']>=2 else 'pending',finished+wait*1000,r['id'],ok)).rowcount
                    if ok and r['msg'].startswith(RESEARCH_ALERT_PREFIX['smc']) and isinstance(j.get('result'),dict):
                        # The SMC alert is edited later with its live state (smc_live_loop).
                        e.db.execute('INSERT OR REPLACE INTO meta922(k,v) VALUES(?,?)',(f'tgmsg:{r["id"]}',json.dumps(dict(mid=j['result'].get('message_id'),at=finished))))
                    if updated and '\n신호 ID ' in r['msg']:
                        receipt=dict(started=started,finished=finished,ack=finished if ok else None)
                        e.db.execute('INSERT OR REPLACE INTO meta922(k,v) VALUES(?,?)',
                                     (f'ops_tg:{r["at"]}:{r["id"]}',json.dumps(receipt)))
                await asyncio.sleep(2)
            else:
                try:
                    await asyncio.wait_for(e.telegram_ready.wait(),timeout=2)
                except TimeoutError:
                    pass

PAGE=r'''<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><meta name="theme-color" content="#0b111b"><title>SmartMoney SMC</title><style>
:root{color-scheme:dark;--bg:#0b111b;--panel:#111a27;--fg:#edf3fb;--mut:#91a0b6;--green:#27d9b6;--red:#ff667c;--border:#263344}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.45 system-ui,-apple-system,sans-serif}main{max-width:1050px;margin:auto;padding:12px 14px calc(96px + env(safe-area-inset-bottom))}header{display:flex;align-items:center;gap:10px;padding:7px 0 13px}h1{font-size:21px;letter-spacing:-.7px;margin:0}h1 b{color:var(--green)}h2{font-size:16px;margin:0 0 12px}small,.muted{color:var(--mut)}.logo{font-size:26px;color:var(--green);line-height:1}.right{margin-left:auto}.pos{color:var(--green)}.neg{color:var(--red)}.bar{display:flex;align-items:center;gap:7px;flex-wrap:wrap}article{background:var(--panel);border:1px solid var(--border);border-radius:14px;padding:13px;margin:10px 0}button,select{background:#151f2e;border:1px solid var(--border);color:var(--fg);border-radius:9px;padding:8px 10px;font:inherit;cursor:pointer}button:active{background:#243448}button[aria-pressed=true],button[aria-selected=true]{color:var(--green);background:#10302f;border-color:#23736b}button:focus-visible,select:focus-visible{outline:2px solid var(--green)}.instrument{display:flex;align-items:center;gap:8px;padding:9px 0;border-top:1px solid var(--border);border-bottom:1px solid var(--border);font-size:13px}.coin{background:#f59b23;color:white;border-radius:50%;width:25px;height:25px;display:grid;place-items:center;font-size:18px;font-weight:700}.instrument .right{font-size:11px;text-align:right}.priceRow{display:flex;align-items:center;gap:9px;padding:12px 0 3px}.priceRow #price{font-size:clamp(29px,8.4vw,48px);font-weight:750;letter-spacing:-1.5px;font-variant-numeric:tabular-nums;white-space:nowrap}.change{font-size:12px;font-weight:700;white-space:nowrap}.change::after{content:attr(data-label);display:block;color:var(--mut);font-size:9px;font-weight:400}.spark{width:75px;height:35px;flex:0 0 75px;margin-left:auto}.ohlcs{display:flex;gap:8px;flex-wrap:wrap;font-size:11px;color:var(--mut);font-variant-numeric:tabular-nums;padding:3px 0 10px}.ohlcs b{font-weight:500;color:var(--fg)}#chart{background:transparent;border:0;padding:0;margin:0}.tfbar{display:flex;align-items:center;gap:4px;border:1px solid var(--border);border-radius:10px;padding:4px}.tfbar button{flex:1;min-width:0;padding:7px 2px;border:0;background:transparent;font-size:12px;white-space:nowrap}.tfbar button[aria-pressed=true]{background:#133733;color:var(--green)}.tfbar #full{flex:0 0 32px;border-left:1px solid var(--border);border-radius:0}.toolrow{display:flex;align-items:center;gap:5px;margin:8px 0;flex-wrap:wrap}.toolrow label{display:flex;align-items:center;gap:4px;font-size:11px;white-space:nowrap;color:var(--mut)}input[type=checkbox]{accent-color:var(--green);margin:0;width:14px;height:14px}.toolrow button{font-size:12px;padding:4px 9px}.toolrow .zoom{margin-left:auto;display:flex;gap:3px}canvas{width:100%;height:clamp(300px,40dvh,560px);display:block;touch-action:none}.charthelp{display:block;font-size:10px;margin:5px 0 0}.summary{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.metric{background:#0e1723;border:1px solid #213043;border-radius:10px;padding:10px;min-width:0}.metric small{display:block;font-size:11px}.metric strong{display:block;font-size:20px;margin-top:4px;font-variant-numeric:tabular-nums}.signal{border:1px solid var(--border);background:#101927;border-radius:12px;padding:12px;margin:8px 0}.sighead{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.sighead strong{font-size:16px}.tag{font-size:11px;color:var(--mut);border:1px solid var(--border);padding:3px 7px;border-radius:6px;white-space:nowrap}.sigprices{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:7px;margin-top:11px}.sigprices div{min-width:0}.sigprices small{display:block;font-size:10px}.sigprices b{font-size:12px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.sigfoot{font-size:11px;color:var(--mut);margin-top:8px}.empty{color:var(--mut);padding:15px 0;text-align:center}.nav{position:fixed;bottom:0;left:0;right:0;z-index:8;background:#0d1521f5;border-top:1px solid var(--border);padding:6px 8px calc(7px + env(safe-area-inset-bottom));display:flex;justify-content:center;gap:3px;backdrop-filter:blur(12px)}.nav button{flex:1;max-width:180px;border:0;background:transparent;font-size:11px;color:var(--mut);display:grid;justify-items:center;gap:3px;padding:6px 3px}.nav button span{font-size:21px;line-height:1.2}.nav button[aria-selected=true]{background:#14332f;color:var(--green)}[hidden]{display:none!important}.kv{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.6fr);gap:8px;padding:8px 0;border-bottom:1px solid #253244;font-size:12px}.kv span{overflow-wrap:anywhere}.kv span:first-child{color:var(--mut)}.kv span:last-child{text-align:right}details{border-top:1px solid var(--border);padding:12px 0}summary{cursor:pointer;font-weight:650}details>div{margin-top:8px}table{border-collapse:collapse;width:100%;font-size:12px}td,th{text-align:left;padding:7px 5px;border-bottom:1px solid #303b4a;white-space:nowrap}.scroll{overflow-x:auto}#chart.full{position:fixed;inset:0;z-index:20;background:var(--bg);padding:10px;overflow:auto}#chart.full canvas{height:calc(100dvh - 155px)}.readyrow{display:flex;align-items:center;gap:9px;margin:10px 0}.readyrow b{width:40px}.progress{height:5px;border-radius:8px;background:#273445;flex:1;overflow:hidden}.progress i{display:block;height:100%;background:var(--green)}.readyrow small{min-width:46px;text-align:right}.statusline{font-size:12px;color:var(--mut);margin:7px 0}.titlebar{display:flex;align-items:center;justify-content:space-between;gap:8px}.titlebar h2{margin:0}.linkbtn{font-size:12px;padding:5px 9px}.warning{color:#f4c575}.footnote{font-size:11px;display:block;margin:12px 0}.filters{display:flex;gap:6px;flex-wrap:wrap;margin:10px 0}.filters button{font-size:12px}.pill{border:1px solid #235c53;background:#102c29;color:var(--green);font-size:11px;padding:4px 7px;border-radius:20px;white-space:nowrap}@media(min-width:700px){.summary{grid-template-columns:repeat(4,minmax(0,1fr))}.sigprices b{font-size:15px}.spark{width:135px;flex-basis:135px}.toolrow label{font-size:13px}}@media(max-width:370px){main{padding-left:9px;padding-right:9px}.spark{display:none}.toolrow .zoom{margin-left:0}.sigprices{gap:3px}}
.compgrid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:6px}.compgrid div{min-width:0;background:#0e1723;padding:8px;border-radius:8px}.compgrid small{display:block;font-size:10px}.compgrid b{font-size:13px;overflow-wrap:anywhere}.compitem{border-top:1px solid var(--border);padding:10px 0}.compitem .sighead strong{font-size:13px}.compitem .sighead{gap:5px}.compitem .compgrid{margin-top:8px}.compfoot{font-size:11px;color:var(--mut);margin-top:7px}.compsel{display:flex;gap:8px;margin:10px 0}.compsel select{flex:1;min-width:0;font-size:13px}.comphead{font-size:14px;margin-top:9px}.compwinner{color:var(--green)}

.d931bar{height:7px;background:#253344;border-radius:8px;overflow:hidden;margin:5px 0}.d931bar i{display:block;height:100%;border-radius:8px}.d931card{border:1px solid #283546;border-radius:12px;padding:11px;margin:9px 0;background:#0e1723}.d931row{display:flex;align-items:center;justify-content:space-between;gap:9px;flex-wrap:wrap}.d931muted{color:#9caec1;font-size:12px}.d931checks{display:flex;flex-wrap:wrap;gap:5px;margin:7px 0}.d931chip{font-size:11px;padding:3px 6px;border:1px solid #283546;border-radius:5px}.d931warn{color:#efbf70}.d931num{font-size:25px;font-weight:750}.d931side{min-width:0}.d931strength{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:5px}.d931strength>div{border:1px solid #283546;border-radius:6px;padding:6px 3px;text-align:center;font-size:11px}.d931head{margin:12px 0 5px;font-weight:700}.d931card details{margin:5px 0}.d931card summary{font-size:13px}
#tv112{width:100%;height:clamp(340px,49dvh,640px);position:relative;overflow:hidden;background:#0b111b}#tv112 canvas{height:auto;touch-action:auto}#chart.full #tv112{height:calc(100dvh - 155px)}#tvStatus112{display:flex;justify-content:space-between;gap:8px;font-size:10px;color:var(--mut);padding-top:4px}.tv-credit{font-size:10px;color:#91a0b6;text-decoration:none}

.perfcontrols1220{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin:12px 0}.perfcontrols1220 select{width:100%;min-width:0}.perfcard1220{border:1px solid var(--border);background:#0e1723;border-radius:12px;margin:9px 0;padding:12px}.perfcard1220 h3{font-size:14px;margin:0;line-height:1.4}.perfgrid1220{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:5px;margin:10px 0}.perfgrid1220>div{background:#152131;border-radius:8px;padding:9px 6px;min-width:0}.perfgrid1220 small{display:block;font-size:11px;white-space:normal}.perfgrid1220 b{display:block;font-size:clamp(16px,4.7vw,22px);font-variant-numeric:tabular-nums;margin:3px 0;color:var(--fg)}.perfgrid1220 .low1220{color:var(--mut)}.perfsub1220{font-size:11px;color:var(--mut);line-height:1.7}.perfcard1220 details{margin-top:7px}.perfcard1220 details .perfgrid1220 b{font-size:16px}.perfpanel1220 #perfAt1220{font-size:11px}#perfDiagnostics1220>article{margin:9px 0;padding:10px}#perfDiagnostics1220>summary{font-weight:600}.perfgroup1220{font-size:12px;color:var(--mut);margin:16px 0 6px}.perfSig1220{margin-top:8px;border-top:1px solid var(--border);padding-top:7px;font-size:11px;color:var(--mut)}
#fusionCard13{background:#101d2a;border:1px solid #2c655f;padding:15px;border-radius:15px}#fusionCard13 h2{font-size:19px}.fusiongrid13>div{padding:10px 6px}.fusionbar13{display:grid;grid-template-columns:88px 1fr 42px;align-items:center;gap:9px;margin:10px 0;font-size:12px}.fusionbar13>div{height:7px;background:#263545;border-radius:20px;overflow:hidden}.fusionbar13 i{display:block;height:100%;background:#37b9a4;border-radius:20px}.fusionbar13 b{text-align:right;font-variant-numeric:tabular-nums}.fusioncaption13{font-size:11px;color:var(--mut);padding-top:6px;border-top:1px solid var(--border)}.fusionplan13{font-size:11px;color:var(--mut);line-height:1.6;margin:8px 0}.fusioncoverage13{font-size:15px!important}.fusiongrid13 .pos{color:#39cbb2}.fusiongrid13 .neg{color:#f37887}#quality13 h2{font-size:15px}#duel13 .kv{display:flex;justify-content:space-between;gap:8px;font-size:12px;margin-top:8px}
#chart{position:relative}.srtools132{display:flex;gap:12px;align-items:center;margin:4px 0 8px}.srtools132 select{background:#151f2d;color:#dce5f4;border:1px solid #2a3748;border-radius:8px;padding:5px 9px;font-size:12px}.sr132row{display:grid;grid-template-columns:1fr auto;gap:6px 14px;padding:11px 0;border-bottom:1px solid #263344}.sr132row:last-child{border-bottom:0}.sr132row b{font-size:16px;font-variant-numeric:tabular-nums}.sr132meta{font-size:12px;color:#91a0b6}.sr132tag{font-size:12px;font-weight:700}.sr132prob{text-align:right}.sr132prob strong{display:block;font-size:17px}.sr132desc{line-height:1.6;font-size:12px;color:#91a0b6;margin-top:8px}.sr132head{display:flex;justify-content:space-between;gap:10px;align-items:center;margin:8px 0 3px} .v20grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.v20tile{border:1px solid #283548;border-radius:12px;padding:12px;background:#101a28;min-width:0}.v20tile strong{display:block;font-size:22px;margin:5px 0}.v20tile small{display:block;color:#94a3b8}.v20section{margin-top:14px}.v20section h3{font-size:15px;margin:8px 0}.v20table{width:100%;border-collapse:collapse;font-size:12px}.v20table td,.v20table th{padding:8px 3px;text-align:right;border-bottom:1px solid #283548;white-space:nowrap}.v20table td:first-child,.v20table th:first-child{text-align:left}.v20note{font-size:12px;color:#94a3b8;line-height:1.6}.v20scroll{overflow-x:auto}.v20bar{height:5px;background:#283548;border-radius:9px;overflow:hidden;margin-top:7px}.v20bar i{display:block;height:100%;background:#27d9b6}.v20title{display:flex;justify-content:space-between;align-items:center;gap:8px}.v20title h2{margin:0;font-size:19px}.v20sub{font-size:12px;color:#94a3b8;margin:8px 0 10px}.v20badge{font-size:11px;color:#94a3b8}.v20section details{margin-top:8px}.v20section summary{font-weight:600}.v201bar{height:4px;border-radius:4px;background:#263344;overflow:hidden;margin:4px 0}.v201bar i{display:block;height:100%;background:#24d1b4}.v20tile small{overflow-wrap:anywhere}

/* V40.3 mobile chart workspace */
#chart{--tvbg:#101827;--tvgrid:#202b3d;--tvtext:#b2bfd0;--tvup:#20ad96;--tvdown:#ef657b;--tvline:#2b374b;background:var(--tvbg);border:1px solid var(--tvline);border-radius:8px;overflow:visible;margin-top:8px}
#tvProfileStatus44{padding:4px 8px 0;color:#bfb3e8;font-size:11px;font-variant-numeric:tabular-nums}
#chart .tfbar{border:0;border-bottom:1px solid var(--tvline);border-radius:0;padding:3px 4px;gap:1px}#chart .tfbar button{font-size:13px;min-height:36px;color:var(--tvtext)}#chart .tfbar button[aria-pressed=true]{color:#90b4ff;background:#202d48}#chart #full{flex:0 0 40px;font-size:19px;border-left:1px solid var(--tvline);border-radius:0}
#tvLegend403{padding:7px 9px 4px;font-variant-numeric:tabular-nums;font-size:12px;line-height:1.35;color:var(--tvtext);min-height:50px}#tvLegend403 b{font-size:14px;color:var(--fg)}#tvLegend403 .right{float:right;font-size:11px}#tvOH403{font-size:11px;display:flex;flex-wrap:wrap;gap:3px 8px;padding-top:4px}#tvOH403 span{white-space:nowrap}#tvOH403 b{font-size:11px;font-weight:500}#tvOH403 .pos{color:var(--tvup)}#tvOH403 .neg{color:var(--tvdown)}
#tvStage403{display:flex;min-width:0;position:relative;border-top:1px solid var(--tvline);border-bottom:1px solid var(--tvline);height:clamp(340px,57dvh,740px);background:var(--tvbg)}#tvRail403{width:35px;flex:0 0 35px;display:flex;flex-direction:column;align-items:center;gap:3px;padding:4px 2px;border-right:1px solid var(--tvline);background:var(--tvbg)}#tvRail403 button{width:30px;height:36px;padding:3px;border:0;background:transparent;color:var(--tvtext);border-radius:4px;display:grid;place-items:center}#tvRail403 button[aria-pressed=true]{color:#8aafff;background:#253454}#tvRail403 button:disabled{opacity:.35}#tvRail403 svg{width:21px;height:21px;stroke:currentColor;stroke-width:1.5;fill:none;stroke-linecap:round;stroke-linejoin:round}#tvPlot403{flex:1;min-width:0;position:relative;overflow:hidden}#tv112,#tvPlot403 #cv{width:100%;height:100%;background:var(--tvbg)}#tv112[hidden],#tvPlot403 #cv[hidden]{display:none!important}#tvHint403{position:absolute;left:6px;top:6px;max-width:80%;pointer-events:none;background:#1d2535ed;border:1px solid #3a465a;border-radius:4px;padding:4px 7px;font-size:11px;color:#d7e3fa;z-index:3}#tvHint403[hidden]{display:none}
#tvFooter403{display:flex;align-items:center;gap:3px;min-height:39px;padding:3px 5px;border-bottom:1px solid var(--tvline);overflow-x:auto;scrollbar-width:none}#tvFooter403 button{border:0;background:transparent;border-radius:4px;color:var(--tvtext);font-size:12px;min-height:32px;white-space:nowrap;padding:4px 7px}#tvFooter403 button[aria-pressed=true]{color:#8aafff;background:#253454}#tvFooter403 .right{margin-left:auto}#tvFooter403 button:disabled{opacity:.35}#tvStatus112{padding:4px 8px 0;font-size:10px}#chart .tv-credit{display:inline-block;padding:0 8px 5px}#chart .charthelp{padding:0 8px 5px}#tvOptions403{border-bottom:1px solid var(--tvline);padding:3px 8px;font-size:12px;color:var(--tvtext)}#tvOptions403 summary{cursor:pointer;padding:5px 0;min-height:30px}#tvOptions403 .toolrow{margin:3px 0;gap:9px;flex-wrap:wrap}#tvOptions403 label{white-space:nowrap}#tvOptions403 select{max-width:100%;font-size:12px}#chart.full{display:flex;flex-direction:column;position:fixed;inset:0;z-index:20;margin:0;border:0;border-radius:0;padding:env(safe-area-inset-top) env(safe-area-inset-right) env(safe-area-inset-bottom) env(safe-area-inset-left);background:var(--tvbg);overflow:hidden;height:100dvh}#chart.full #tvStage403{flex:1;min-height:140px;height:auto}#chart.full #tv112,#chart.full #tvPlot403 #cv{height:100%}#chart.full .charthelp{display:none}body.tvFull403{overflow:hidden}#chart.tvNoGrid403{--tvgrid:var(--tvbg)}
@media(max-width:480px){#page-chart #chart:not(.full){margin-left:-10px;margin-right:-10px}#tvStage403{height:clamp(340px,55dvh,640px)}#tvLegend403 .right{font-size:10px}#chart .tfbar button{font-size:12px}#tvFooter403 button{padding:4px 5px;font-size:11px}#chart .tv-credit{font-size:10px}}@media(orientation:landscape) and (max-height:500px){#chart.full #tvLegend403{min-height:30px;padding:2px 7px}#chart.full #tvOH403{padding-top:0}#chart.full #tvOptions403{display:none}#chart.full #tvFooter403{min-height:30px}#chart.full #tvRail403{overflow-y:auto}#chart.full #tvStage403{min-height:80px}}
.researchAlertChoice{display:flex;align-items:center;justify-content:space-between;gap:12px;min-height:44px;margin-bottom:8px;border-bottom:1px solid var(--border);cursor:pointer}.researchAlertChoice input[type=checkbox]{width:18px;height:18px}
/* SmartMoney terminal */
:root {
  --bg:#101114; --panel:#181a1e; --fg:#f0f2f4; --mut:#a2a8b3;
  --border:#30333a; --green:#55d9bc; --red:#ff7886; --accent:#f3c884;
  --surface:#202228; --header-height:58px;
}
body { font-variant-numeric:tabular-nums; }
main { width:min(100%,1760px); max-width:none; padding:14px 18px 28px; }
article { border-radius:10px; }
button,select { border-radius:6px; background:var(--surface); }
button:focus-visible,select:focus-visible,summary:focus-visible { outline:2px solid var(--accent); outline-offset:2px; }
button[aria-pressed=true],button[aria-selected=true] { background:#342b20; border-color:#675239; color:var(--accent); }
.terminal-header {
  position:sticky; top:0; z-index:9; min-height:var(--header-height);
  display:grid; grid-template-columns:minmax(0,1fr) auto minmax(min-content,1fr); align-items:center; gap:16px;
  padding:0 max(18px,env(safe-area-inset-right)) 0 max(18px,env(safe-area-inset-left));
  background:#16171b; border-bottom:1px solid var(--border);
}
.terminal-brand { display:flex; align-items:center; gap:9px; min-width:0; white-space:nowrap; }
.terminal-brand h1 { font-size:clamp(15px,2vw,19px); letter-spacing:-.035em; overflow:hidden; text-overflow:ellipsis; }
.terminal-brand .logo { display:grid; place-items:center; flex:none; width:31px; height:31px; border-radius:8px; background:#332a20; color:var(--accent); font-size:20px; }
.terminal-brand b { color:var(--accent); font-size:.73em; letter-spacing:.05em; }
#conn { justify-self:end; display:flex; align-items:center; gap:6px; min-width:0; padding:4px 8px; background:#24262b; border-color:var(--border); color:var(--mut); }
#conn.pos { color:var(--green); }
#conn.neg { color:var(--red); }
#conn::before { content:""; width:6px; height:6px; flex:none; border-radius:50%; background:currentColor; }
.terminal-header .nav {
  position:static; display:flex; align-self:stretch; gap:2px; padding:0;
  border:0; background:none; backdrop-filter:none;
}
.terminal-header .nav button {
  position:relative; display:flex; flex:none; align-items:center; justify-content:center; gap:6px;
  min-width:78px; padding:0 12px; border-radius:0; font-size:13px; font-weight:650; white-space:nowrap;
}
.terminal-header .nav a {
  position:relative; display:flex; flex:none; align-items:center; justify-content:center; gap:6px;
  min-width:78px; padding:0 12px; font-size:13px; font-weight:650; white-space:nowrap; text-decoration:none; color:var(--mut);
}
.terminal-header .nav button[aria-selected=true] { color:var(--accent); background:#24211e; }
.terminal-header .nav button[aria-selected=true]::after { content:""; position:absolute; inset:auto 12px 0; height:2px; background:var(--accent); }
.terminal-header .nav svg { width:17px; height:17px; stroke:currentColor; stroke-width:1.55; fill:none; stroke-linecap:round; stroke-linejoin:round; }
.page:not(#page-chart) { max-width:1120px; margin:auto; }
#page-chart { display:grid; grid-template-columns:minmax(0,1fr) minmax(290px,326px); align-items:start; gap:12px; }
.terminal-main,.terminal-aside { min-width:0; }
.terminal-aside { display:grid; gap:10px; }
.terminal-aside > article { min-width:0; margin:0; overflow-wrap:anywhere; }
.terminal-aside .summary { grid-template-columns:repeat(2,minmax(0,1fr)); }
.market-strip {
  display:grid; grid-template-columns:auto minmax(0,1fr); align-items:center; gap:14px;
  min-height:60px; padding:9px 12px; background:var(--panel); border:1px solid var(--border); border-radius:10px;
}
.market-strip .instrument { border:0; padding:0; gap:9px; }
.market-strip .coin { width:30px; height:30px; background:#372b1d; color:var(--accent); }
.asset-name { display:grid; gap:1px; line-height:1.25; white-space:nowrap; }
.asset-name b { letter-spacing:.02em; }
.asset-name small { font-size:10px; }
.market-strip .priceRow { gap:10px; padding:0; min-width:0; }
.quote-price { display:grid; gap:1px; }
.quote-price small { font-size:9px; white-space:nowrap; }
.market-strip .priceRow #price { font-size:clamp(22px,2.7vw,36px); line-height:1.13; letter-spacing:-.055em; }
.market-strip .change { font-size:11px; line-height:1.2; }
.market-strip .change::after { margin-top:2px; }
.market-strip .spark { width:clamp(50px,8vw,100px); flex-basis:clamp(50px,8vw,100px); height:28px; }
.quote-detail { grid-column:1 / -1; border:0; padding:0; margin-top:-8px; color:var(--mut); font-size:11px; }
.quote-detail > summary { font-weight:550; width:fit-content; min-height:24px; align-content:center; }
.quote-detail .ohlcs { padding:0; margin:3px 0 0; }
.quote-detail #funding { display:block; margin:5px 0 2px; }

#chart {
  --tvbg:#15171b; --tvgrid:#26292f; --tvtext:#b1b7c1; --tvline:#30333a;
  border-radius:10px; margin:7px 0 0; background:var(--tvbg);
}
#chart .tfbar { gap:3px; padding:4px 6px; }
#chart .tfbar button { flex:0 0 auto; padding-inline:12px; min-height:36px; border-radius:5px; }
#chart .tfbar #full { flex:0 0 40px; margin-left:auto; border-radius:0; }
#chart .tfbar button[aria-pressed=true], #tvFooter403 button[aria-pressed=true], #tvRail403 button[aria-pressed=true] {
  color:var(--accent); background:#332a20;
}
#tvLegend403 { min-height:43px; padding:6px 9px; }
#tvStage403 { height:clamp(345px,calc(100dvh - 350px),780px); }
#tvOptions403 > summary { min-height:32px; align-content:center; }
#tvFooter403 { scrollbar-width:thin; }
#tvStatus112,#tvProfileStatus44,#chart .tv-credit,#chart .charthelp { color:var(--mut); }
.terminal-aside .kv { border-color:var(--border); }
.terminal-aside .metric,.terminal-aside .signal { background:#1c1e23; border-color:var(--border); }
.researchAlertChoice input[type=checkbox] {
  appearance:none; display:flex; align-items:center; flex:none; width:37px; height:22px;
  padding:3px; border:1px solid #535864; border-radius:16px; background:#262930; cursor:pointer;
}
.researchAlertChoice input::before { content:""; width:14px; height:14px; border-radius:50%; background:#a2a8b3; }
.researchAlertChoice input:checked { justify-content:flex-end; border-color:#906d41; background:#3e3122; }
.researchAlertChoice input:checked::before { background:var(--accent); }
.researchAlertChoice input:focus-visible { outline:2px solid var(--accent); outline-offset:2px; }
.researchAlertChoice input:disabled { opacity:.5; cursor:default; }
@media(min-width:900px) {
  #page-signals,#page-alerts,#page-menu { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); align-items:start; gap:12px; }
  #page-signals > article,#page-alerts > article,#page-menu > article { min-width:0; margin:0; }
  #page-alerts > h2,#page-menu > h2,#page-menu > .footnote,#page-alerts > article:last-child { grid-column:1 / -1; }
  #page-signals .signal-focus { grid-area:1 / 1; }
  #page-signals .signal-horizon { grid-area:1 / 2; }
  #page-signals .signal-log { grid-column:1 / -1; }
}
@media(max-width:1050px) {
  #page-chart { grid-template-columns:minmax(0,1fr); }
  .terminal-aside { grid-template-columns:repeat(2,minmax(0,1fr)); align-items:start; }
  #tvStage403 { height:clamp(340px,54dvh,680px); }
}
@media(max-width:700px) {
  :root { --header-height:calc(49px + env(safe-area-inset-top)); }
  .terminal-header { grid-template-columns:minmax(0,1fr) auto; padding-top:env(safe-area-inset-top); gap:9px; }
  .terminal-header,.market-strip { padding-inline:10px; }
  .terminal-header .nav {
    position:fixed; top:auto; bottom:0; left:0; right:0; z-index:1;
    justify-content:stretch; padding:4px 7px calc(5px + env(safe-area-inset-bottom));
    background:#16171b; border-top:1px solid var(--border);
  }
  .terminal-header .nav button {
    flex:1; gap:3px; flex-direction:column; min-width:0; min-height:46px; padding:4px 1px;
    border-radius:6px; font-size:10px;
  }
  .terminal-header .nav a {
    flex:1; gap:3px; flex-direction:column; min-width:0; min-height:46px; padding:4px 1px;
    border-radius:6px; font-size:10px;
  }
  .terminal-header .nav button[aria-selected=true]::after { content:none; }
  main { padding:8px 8px calc(70px + env(safe-area-inset-bottom)); }
  #page-chart { gap:10px; }
  .terminal-aside { grid-template-columns:minmax(0,1fr); }
  .market-strip { gap:8px; grid-template-columns:minmax(0,1fr) auto; }
  .market-strip .priceRow { gap:6px; justify-content:flex-end; }
  .market-strip .spark { display:none; }
  .quote-detail { margin-top:-3px; }
  #page-chart #chart:not(.full) { margin-inline:0; }
  #chart .tfbar button { flex:1; padding-inline:0; min-height:40px; }
  #chart .tfbar #full { flex:0 0 34px; }
  #tvStage403 { height:clamp(305px,49dvh,580px); }
  #tvRail403 { width:34px; flex-basis:34px; }
  #tvRail403 button { width:28px; min-height:38px; }
}
@media(orientation:landscape) and (max-height:500px) {
  #chart.full #tvStage403 { min-height:80px; }
}
.indicator-bar { display:flex; align-items:center; padding:5px 8px; border-bottom:1px solid var(--border); gap:8px; }
.indicator-bar button { min-height:40px; color:var(--accent); }
.indicator-bar small { min-width:0; overflow-wrap:anywhere; }
#indicatorPanel { width:min(456px,100%); max-width:100%; max-height:min(87dvh,800px); margin:auto 0 0 auto; padding:0; border:1px solid var(--border); border-radius:16px 0 0 0; color:var(--fg); background:var(--panel); overflow:hidden; }
#indicatorPanel[open] { display:flex; flex-direction:column; }
#indicatorPanel::backdrop { background:#090a0dbb; }
.indicator-head { flex-shrink:0; display:grid; gap:8px; padding:8px 14px 11px; border-bottom:1px solid var(--border); }
.indicator-title { display:flex; align-items:center; justify-content:space-between; }
.indicator-title h2 { margin:0; font-size:18px; }
#indicatorPanel #closeIndicators { display:grid; place-items:center; width:44px; min-height:44px; padding:0; border:0; color:var(--mut); background:transparent; }
#indicatorPanel svg { width:18px; height:18px; fill:none; stroke:currentColor; stroke-width:1.6; stroke-linecap:round; stroke-linejoin:round; }
.indicator-tools { display:grid; grid-template-columns:minmax(0,1fr) auto; gap:8px; }
.indicator-search-box { display:flex; align-items:center; gap:8px; min-width:0; padding:0 10px; border:1px solid var(--border); border-radius:8px; background:var(--bg); color:var(--mut); }
.indicator-search-box:focus-within { border-color:var(--accent); }
.indicator-search-box svg { flex:none; }
#indicatorSearch { width:100%; min-width:0; min-height:42px; padding:0; border:0; outline:0; background:transparent; color:var(--fg); font:inherit; font-size:16px; }
#indicatorPanel select { min-height:44px; padding:0 8px; font-size:13px; }
.indicator-filters { display:grid; grid-template-columns:repeat(3,minmax(0,1fr)); gap:3px; padding:3px; border:1px solid var(--border); border-radius:9px; background:var(--bg); }
#indicatorPanel .indicator-filters button { display:flex; align-items:center; justify-content:center; gap:5px; min-height:38px; padding:5px 2px; border:0; border-radius:6px; background:transparent; color:var(--mut); font-size:12px; white-space:nowrap; }
#indicatorPanel .indicator-filters button[aria-pressed=true] { background:var(--surface); color:var(--fg); }
.indicator-filters span { color:var(--mut); font-size:11px; font-variant-numeric:tabular-nums; }
#indicatorList { overflow-y:auto; min-height:0; padding:0 12px; overscroll-behavior:contain; }
.indicator-row { display:grid; grid-template-columns:minmax(0,1fr) 44px; align-items:center; border-bottom:1px solid var(--border); }
.indicator-row:last-child { border-bottom:0; }
#indicatorPanel .indicator-pick { display:grid; grid-template-columns:minmax(0,1fr) 30px; gap:10px; align-items:center; min-height:54px; padding:7px 8px 7px 4px; text-align:left; border:0; background:transparent; color:var(--fg); }
.indicator-pick b { display:block; font-size:13px; font-weight:650; }
.indicator-pick small { display:block; margin-top:2px; font-size:11px; }
.indicator-switch { display:flex; align-items:center; width:30px; height:17px; padding:2px; border:1px solid var(--border); border-radius:12px; background:var(--bg); }
.indicator-switch::after { content:''; width:11px; height:11px; border-radius:50%; background:var(--mut); }
.indicator-pick[aria-pressed=true] .indicator-switch { justify-content:flex-end; border-color:var(--accent); background:var(--accent); }
.indicator-pick[aria-pressed=true] .indicator-switch::after { background:var(--bg); }
#indicatorPanel .indicator-star { display:grid; place-items:center; min-height:44px; padding:0; border:0; background:transparent; color:var(--mut); }
#indicatorPanel .indicator-star[aria-pressed=true] { color:var(--accent); }
.indicator-star[aria-pressed=true] svg { fill:currentColor; }
.indicator-settings { flex-shrink:0; display:flex; justify-content:space-between; align-items:center; gap:8px; padding:5px 14px max(5px,env(safe-area-inset-bottom)); border-top:1px solid var(--border); font-size:12px; color:var(--mut); }
@media(max-width:700px) { #indicatorPanel { margin:auto 0 0; width:100%; border-radius:18px 18px 0 0; } }
.indicator-bar #openIndicators { flex:0 0 auto; white-space:nowrap; }
.indicator-bar { flex-wrap:wrap; }
#externalHeatLegend { display:inline-flex; align-items:center; gap:7px; padding-inline:8px; font-size:11px; }
#externalHeatLegend [data-side="bid"] { color:#53e9ac; }
#externalHeatLegend [data-side="ask"] { color:#ff94b7; }
#chartStudyStatus { font-size:11px; }
#trendCloudStatus { display:flex; gap:8px; align-items:center; padding:6px 12px; border-bottom:1px solid var(--border); font-size:11px; }
#trendCloudStatus[hidden] { display:none; }
#trendCloudStatus strong { flex:none; color:var(--muted); }
#trendCloudStatus span { min-width:0; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
#chartSignalReadout { margin:0; padding:7px 9px; color:var(--fg); border-bottom:1px solid var(--border); font-size:11px; overflow-wrap:anywhere; }
#xgbPanel { padding:5px 8px; border-bottom:1px solid var(--border); }
#xgbSummary { font-size:12px; color:var(--fg); }
#xgbSummary .rf-strip { display:flex; flex-wrap:wrap; gap:4px 12px; align-items:center; padding:5px 2px; }
#xgbSummary .rf-metrics { display:grid; grid-template-columns:repeat(auto-fit,minmax(102px,1fr)); gap:5px 10px; margin:3px 0; }
#xgbSummary .rf-metrics span { white-space:nowrap; font-size:11px; }
#xgbSettings summary { min-height:38px; align-content:center; }
#chartMeta { margin:0; padding:0 8px; }
#chartMeta summary { min-height:37px; align-content:center; color:var(--mut); font-size:11px; }
#chartMeta .charthelp { margin-top:3px; }
.ops-pipeline { display:flex; flex-wrap:wrap; gap:6px 10px; align-items:center; padding:8px 0 3px; }
.ops-pipeline span,.ops-pipeline strong { padding:3px 6px; border:1px solid var(--border); border-radius:5px; font-size:11px; }
.ops-reason { display:block; padding:0 0 7px; border-bottom:1px solid var(--border); }
#opsSearch { box-sizing:border-box; width:100%; padding:9px; color:var(--fg); background:var(--bg); border:1px solid var(--border); border-radius:7px; }
#opsBoard .scroll { margin-block:7px; }
#opsTrace h3 { font-size:13px; }
.verdict424 { display:grid; grid-template-columns:auto auto minmax(0,1fr); align-items:center; gap:9px; width:100%; margin-bottom:7px; padding:8px 12px; text-align:left; border:1px solid var(--border); border-radius:9px; }
.verdict424 strong {font-size:14px}
.verdict424 small {overflow:hidden; text-overflow:ellipsis; white-space:nowrap}
.ops-switch {display:flex; gap:6px; margin:10px 0}
.ops-switch button[aria-pressed="true"] {color:var(--gold,#eac992); border-color:currentColor}
.terminal-market {display:flex;align-items:center;justify-content:flex-end;gap:7px;white-space:nowrap}
.market-picker {display:flex;gap:2px;padding:2px;border:1px solid var(--border);border-radius:8px;background:var(--panel)}
.market-picker a {display:grid;place-items:center;min-width:42px;min-height:36px;border-radius:5px;color:var(--mut);font-size:12px;font-weight:700;text-decoration:none}
.market-picker a:focus-visible {outline:2px solid var(--accent);outline-offset:1px}
.market-picker a[aria-current="page"] {background:#332a21;color:var(--accent)}
body[data-symbol="ETHUSDT"] [data-btc-only] {display:none!important}
body:not([data-symbol="ETHUSDT"]) [data-eth-only] {display:none!important}
.rfplus{width:100%;table-layout:fixed;margin:8px 0 4px}.rfplus th,.rfplus td{padding:6px 2px;white-space:nowrap;font-size:12px;text-align:right}.rfplus th:first-child{width:30%;text-align:left}
#aiFollowPanel {padding:10px 12px;border-bottom:1px solid var(--border);background:var(--panel)}
#aiFollowPanel[hidden], #chart.full #aiFollowPanel {display:none}
#aiFollowPanel div {display:flex;align-items:baseline;justify-content:space-between;gap:8px}
#aiFollowPanel h2 {margin:0;font-size:13px}
/* 정리: 지금 보는 것(SMC·하모닉)을 위에, 나머지 연구 기록은 접어 둔다. 기록은 그대로 있고 펼치면 전과 같다 */
details.archive { margin-top:14px; border:1px solid var(--border); border-radius:12px; background:var(--panel); }
details.archive > summary { cursor:pointer; padding:14px; font-weight:650; display:flex; justify-content:space-between; gap:10px; align-items:center; list-style:none; }
details.archive > summary::-webkit-details-marker { display:none; }
details.archive > summary small { color:var(--mut); font-weight:400; }
details.archive > summary::after { content:"펼치기 ▾"; color:var(--mut); font-size:12px; font-weight:400; white-space:nowrap; }
details.archive[open] > summary::after { content:"접기 ▴"; }
details.archive[open] > summary { border-bottom:1px solid var(--border); }
details.archive > .archive-body { padding:10px; display:grid; gap:12px; }
</style>
<link rel="preconnect" href="https://cdn.jsdelivr.net" crossorigin>
<script id="tvLibrary112" async src="https://cdn.jsdelivr.net/npm/lightweight-charts@5.0.9/dist/lightweight-charts.standalone.production.js"></script>
<script defer src="/assets/trend-detector-ui.js?v=50128"></script>
<script defer src="/assets/cvd-ui.js?v=50135"></script>
<script defer src="/assets/harmonic-detector-ui.js?v=50132"></script>
<script defer src="/assets/knn-navigator-ui.js?v=50131"></script>
<script defer src="/assets/ai-follow-ui.js?v=50132"></script>
<script defer src="/assets/smc-lux-ui.js?v=50138"></script>
</head><body data-symbol="__MARKET_SYMBOL__">
<header class="terminal-header">
  <div class="terminal-brand"><span class="logo" aria-hidden="true">◈</span><h1>SmartMoney <b>SMC</b></h1></div>
  <nav class="nav" aria-label="메인 메뉴">
    <button type="button" data-go="chart" aria-selected="true" aria-current="page"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 19h16M7 15V7m5 8V4m5 11v-5"/></svg>차트</button>
    <button type="button" data-go="scan" aria-selected="false"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 5v14h16M7 15l4-4 4 2 5-6"/></svg>성과</button>
    <a href="__HEATMAP_HREF__"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 4h5v5H4zM10 4h5v5h-5zM16 4h4v5h-4zM4 10h5v5H4zM10 10h5v5h-5zM16 10h4v5h-4zM4 16h5v4H4zM10 16h5v4h-5zM16 16h4v4h-4z"/></svg>히트맵</a>
    <a href="/iv-wall"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 6h16M4 18h16M12 9v6M9 12h6"/></svg>IV Wall</a>
    <button type="button" data-go="alerts" aria-selected="false"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 17h16l-2-3V9a6 6 0 1 0-12 0v5zM10 20h4"/></svg>알림</button>
    <button type="button" data-go="menu" data-btc-only aria-selected="false"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 6h16M4 12h16M4 18h16"/></svg>설정</button>
  </nav>
  <div class="terminal-market">
    <nav class="market-picker" aria-label="거래 종목"><a href="/"__BTC_CURRENT__>BTC</a><a href="/eth/"__ETH_CURRENT__>ETH</a></nav>
    <span class="pill muted" id="conn" role="status">연결 중</span>
    <button type="button" id="reloadPage" aria-label="새로고침" title="새로고침" onclick="this.disabled=true;location.reload()" style="padding:4px 9px;font-size:16px;line-height:1.1">↻</button>
  </div>
</header>
<main>
<section id="page-chart" class="page" aria-label="__MARKET_SYMBOL__ 차트 워크스페이스"><div class="terminal-main"><button type="button" id="verdict424" class="verdict424" hidden><span>__MARKET_VERDICT__</span><strong>대기</strong><small>실시간 판정 수신 중</small></button><small id="chartJumpStatus50" hidden role="status"></small><div class="market-strip"><div class="instrument"><span class="coin" aria-hidden="true">__MARKET_ICON__</span><span class="asset-name"><b>__MARKET_SYMBOL__</b><small>Bybit 무기한</small></span></div><div class="priceRow"><div class="quote-price"><span id="price">—</span><small id="quotePriceStatus" hidden></small></div><span id="change" class="change"></span><svg class="spark" id="spark" viewBox="0 0 100 36" aria-label="최근 확정봉 가격 흐름"></svg></div><details class="quote-detail"><summary>시세 상세</summary><div class="ohlcs" id="ohlcs"></div><small id="funding">펀딩 —</small></details></div><article id="chart"><div class="tfbar" id="tfbar"><select id="tf" hidden aria-label="시간봉"><option value="1">1분</option><option value="3" selected>3분</option><option value="5">5분</option><option value="15">15분</option><option value="60">1시간</option><option value="240">4시간</option></select><button data-tf="1">1분</button><button data-tf="3" aria-pressed="true">3분</button><button data-tf="5">5분</button><button data-tf="15">15분</button><button data-tf="60">1시간</button><button data-tf="240">4시간</button><button id="full" aria-label="전체화면">⛶</button></div><div id="tvLegend403"><b>__MARKET_SYMBOL__.P · <span id="tvTf403">3</span> · Bybit</b><span class="right" id="tvTimer403">—</span><div id="tvOH403">O — H — L — C —</div></div><div id="trendCloudStatus" hidden aria-live="polite"><strong>AI 수급 구름</strong><span>확정봉 수신 대기</span></div><div id="tvStage403"><aside id="tvRail403" aria-label="차트 그리기 도구"><button id="tvCursor403" type="button" title="십자선" aria-label="십자선" aria-pressed="true"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 2v7m0 6v7M2 12h7m6 0h7"/><circle cx="12" cy="12" r="2"/></svg></button><button id="tvTrend403" type="button" title="추세선" aria-label="추세선" aria-pressed="false"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="m5 19 14-14"/><circle cx="5" cy="19" r="2"/><circle cx="19" cy="5" r="2"/></svg></button><button id="tvHline403" type="button" title="수평선" aria-label="수평선" aria-pressed="false"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M3 12h18"/><circle cx="12" cy="12" r="2"/></svg></button><button id="tvMeasure403" type="button" title="가격 거리 측정" aria-label="가격 거리 측정" aria-pressed="false"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="m3 16 13-13 5 5L8 21zM8 11l3 3m1-7 3 3m1-7 3 3"/></svg></button><button id="tvUndo403" type="button" title="마지막 그림 삭제" aria-label="마지막 그림 삭제" aria-pressed="false"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M9 5 4 10l5 5M4 10h10a5 5 0 0 1 0 10"/></svg></button><button id="tvClear403" type="button" title="모든 그림 삭제" aria-label="모든 그림 삭제" aria-pressed="false"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M4 7h16M9 7V4h6v3M6 7l1 14h10l1-14M10 11v6m4-6v6"/></svg></button></aside><div id="tvPlot403"><div id="tv112" hidden aria-label="TradingView 캔들 차트"></div><canvas id="cv"></canvas><div id="tvHint403" hidden></div></div></div><div id="tvFooter403"><button id="minus" aria-label="축소">−</button><button id="plus" aria-label="확대">+</button><button id="latest">최신 ›</button><button id="tvFit403">초기화</button><button id="tvVol403" aria-pressed="true">거래량</button><button id="tvProfile44" type="button" aria-label="가격대별 거래량 프로필" aria-pressed="true">프로필</button><button id="tvGrid403" aria-pressed="true">격자</button><button id="tvAuto403" aria-pressed="true" class="right">자동</button><button id="tvLog403" aria-pressed="false">로그</button></div><div class="indicator-bar"><button id="openIndicators" type="button" aria-haspopup="dialog">지표</button><small id="chartStudyStatus" hidden></small><small id="externalHeatLegend" hidden><span data-side="bid">■ 매수</span><span data-side="ask">■ 매도</span><span id="externalHeatCount"></span></small></div><p id="chartSignalReadout" hidden></p>
<section id="trendDetectorPanel" data-endpoint="/api/trend-detector" hidden></section>
<section id="smcLuxPanel" data-endpoint="/api/smc-lux" hidden></section>
<section id="harmonicDetectorPanel" data-endpoint="/api/harmonic-detector" hidden></section>
<section id="knnNavigatorPanel" data-endpoint="/api/knn-navigator" hidden></section>
<section id="aiFollowPanel" data-endpoint="/api/ai-follow" aria-labelledby="aiFollowTitle" hidden>
<div><h2 id="aiFollowTitle">AI 추세추종 롱·숏</h2><strong role="status">대기</strong></div>
<small>확정봉 확인 중</small></section>
<section id="xgbPanel" hidden aria-label="XGBoost 반전 연구">
<div id="xgbSummary"></div>
<details id="xgbSettings"><summary>XGBoost 설정</summary>
<label><input type="checkbox" id="xgbShowStats" checked> 모의 성과 표시</label>
<label><input type="checkbox" id="xgbShowLevels" checked> 진입가·익절·손절선 표시</label>
<small class="charthelp">모의 평가 · 신호봉 종가 진입 · 3차 목표 또는 손절에 전량 종료 · 1차 목표 이후 본절 이동 · 같은 봉에서 목표와 손절을 모두 터치하면 손절 우선 · 누락봉 제외 · 수수료 0</small>
</details></section>
<div hidden><input id="trendCloud" type="checkbox" checked aria-describedby="trendCloudStatus"><input id="trendDetector" type="checkbox" aria-controls="trendDetectorPanel"><input id="cvdPane" type="checkbox" checked><input id="harmonicDetector" type="checkbox" aria-controls="harmonicDetectorPanel"><input id="structure" type="checkbox" checked><input id="signals" type="checkbox" checked><input id="reversalAI112" type="checkbox" checked><input id="xgbReversal112" type="checkbox"><input id="xgbSelection112" type="checkbox" aria-describedby="xgbSelectionStatus112"><input id="xgbBurst112" type="checkbox" aria-describedby="xgbBurstStatus112"><input id="history" type="checkbox"><input id="whales" type="checkbox"><input id="walls12" type="checkbox"><input id="sr132" type="checkbox" checked><input id="breakoutStudy" type="checkbox"><input id="absorptionStudy" type="checkbox"><input id="confluenceStudy" type="checkbox"><input id="externalStudy" type="checkbox"><input id="externalHeatmap" type="checkbox"></div>
<input id="knnNavigator" type="checkbox" hidden aria-controls="knnNavigatorPanel">
<input id="aiFollow" type="checkbox" hidden aria-controls="aiFollowPanel">
<input id="smcLux" type="checkbox" hidden checked aria-controls="smcLuxPanel">
<dialog id="indicatorPanel" aria-labelledby="indicatorTitle">
  <div class="indicator-head">
    <div class="indicator-title"><h2 id="indicatorTitle">차트 지표</h2><button type="button" id="closeIndicators" aria-label="지표창 닫기"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="m6 6 12 12M18 6 6 18"/></svg></button></div>
    <div class="indicator-tools">
      <label class="indicator-search-box"><svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="10.5" cy="10.5" r="5.5"/><path d="m15 15 4 4"/></svg><input id="indicatorSearch" type="search" placeholder="지표 검색" aria-label="지표 검색"></label>
      <select id="indicatorCategories" aria-label="지표 분류"><option value="all">모든 분류</option><option value="signal">신호</option><option value="trend">추세</option><option value="levels">구조·지지저항</option><option value="flow">수급</option><option value="chart">차트</option></select>
    </div>
    <div id="indicatorViews" class="indicator-filters" role="group" aria-label="지표 목록">
      <button type="button" data-view="all">전체</button><button type="button" data-view="on">켜짐 <span></span></button><button type="button" data-view="favorites">즐겨찾기 <span></span></button>
    </div>
  </div>
  <div id="indicatorList"></div>
  <div class="indicator-settings"><label for="smcMode132">SMC 표시 범위</label><select id="smcMode132" aria-label="SMC 표시 방식"><option value="clean">핵심 구조</option><option value="detail">상세 구조</option></select></div>
</dialog><details id="chartMeta"><summary>차트 데이터 · 판정 상세</summary><small id="chartStudyDetail" class="charthelp" hidden></small><small id="trendCloudDetail" class="charthelp" hidden></small><small id="rfPlusDetail" class="charthelp" hidden></small><div id="tvProfileStatus44" hidden></div><div id="tvStatus112">차트 로딩 중</div><small id="reversalStatus112" class="charthelp" hidden></small><small id="xgbStatus112" class="charthelp" aria-live="polite" hidden></small><small id="xgbSelectionStatus112" class="charthelp" aria-live="polite" hidden></small><small id="xgbBurstStatus112" class="charthelp" aria-live="polite" hidden></small><small class="charthelp" id="ohlc">십자선 · 핀치 확대 · 과거봉 조회</small><small class="charthelp">🐋 검증된 대량 체결 합계(__MARKET_COIN__) · 주체 식별 불가</small></details><a class="tv-credit" href="https://www.tradingview.com/" target="_blank" rel="noopener noreferrer">Charting by TradingView</a></article></div><aside class="terminal-aside" aria-label="시장 분석"><article><h2>현물·선물 수급</h2><div id="marketFlow42">관측 대기</div></article><article id="srPanel132"><h2>핵심 지지 · 저항</h2><div id="terminal20Home" class="v20section"></div><details><summary>기존 10봉 도달 통계 · 상세</summary><div id="srBody132">분석 대기</div></details></article><article><div class="titlebar"><h2>최근 전략 후보</h2></div><div id="latestSignal"></div></article><article><div class="titlebar"><h2>실시간 상태</h2><span id="modebadge" class="pill">—</span></div><div id="summary" class="summary" style="margin-top:12px"></div><div id="homeReady"></div><div id="compHome" class="statusline"></div><div id="marketHome930" class="statusline"></div><button class="linkbtn" data-go="scan">상세 진단 ›</button></article></aside></section>
<section id="page-signals" class="page" hidden><article class="signal-focus"><h2>현재 AI 진입 판정</h2><div id="signalPipeline42"></div><div id="finalSignals42">판정 대기</div></article><article class="signal-horizon"><h2>15·60분 방향 연구</h2><div id="horizonResearch42">자료 수신 중</div></article><article class="signal-log"><h2>다중 SMC 기계학습</h2><div id="smcMLSignals">학습 자료 확인 중</div></article><details class="signal-log"><summary>연구 후보와 종료 기록</summary><small>KST 봉 마감 기준</small><div class="compsel" style="margin:10px 0"><select id="signalSource1211" aria-label="신호 엔진"><option value="all">모든 연구 엔진</option><option value="smc_ml">다중 SMC 기계학습</option><option value="multi">기존 다중 SMC 기록</option><option value="full">전체 수급 연구</option><option value="aux">보조 연구</option><option value="v10">V10 독립 검증</option><option value="v11">V11 독립 검증</option></select></div><div class="filters" id="filters"><button data-filter="all" aria-pressed="true">전체</button><button data-filter="open">진행</button><button data-filter="waiting">대기</button><button data-filter="closed">종료</button></div><small id="signalCount1211"></small><div id="signalList"></div></details></section>
<section id="page-scan" class="page" hidden><div class="titlebar"><h2>연구 성과</h2><span class="tag">최근 30일</span></div>
<article id="operationsBoard"><h2>통합 성과 · 24시간</h2>
<small>최근 7일 · 관측 뒤 첫 완전한 1분봉 시가 · 15분간 ±0.30% · 수수료 0</small>
<div id="opsModes" class="ops-switch" aria-label="성과 종류"><button data-ops-mode="live" aria-pressed="true">실시간</button><button data-ops-mode="history" aria-pressed="false">과거 재생</button></div>
<section id="bybitScoreBoard" data-btc-only aria-label="Bybit 성과 선별 자동매매">성과 자료 수신 대기</section><div id="opsBoard">자료 수신 대기</div></article>
__RF_PLUS_PANEL__<article hidden><details><summary>다중 SMC 기계학습 성과</summary><div id="smcMLPerformance">검증 자료 확인 중</div></details></article>
<article><details open><summary>지지·저항 사전 예측 검증</summary><div id="levelAudit424">자료 수신 대기</div></details></article>
<article><details><summary>Bybit 검증 풋프린트 · 3분</summary><div id="footprint424">자료 수신 대기</div></details></article>
<article><details><summary>진입가·목표가·손절가 모의 비교</summary><div id="routeAudit424">자료 수신 대기</div></details></article>
<article hidden><h2>SMC 구역·대량 체결 흡수 비교</h2>
<div id="xgbBonusBoard">자료 수신 대기</div></article>
<article><h2>데이터 복구 상태</h2><div id="opsRecovery">자료 수신 대기</div></article>
<article><h2>신호·체결·텔레그램 대조</h2>
<input id="opsSearch" type="search" aria-label="신호 ID 검색" placeholder="텔레그램 신호 ID 검색">
<div id="opsTrace">자료 수신 대기</div></article><article data-btc-only><a href="/auto40" style="display:block;padding:10px;color:#49d8b1;font-weight:700">V40 독립 모의 자동매매 관리 →</a><a href="/auto40#accuracy4021" style="display:block;padding:10px;color:#a8c9ff;font-weight:700">적중률 검증 바로가기 →</a></article><article id="terminal20Card"><div class="v20title"><h2>V20.1 통합 연구</h2><span class="v20badge">모의 전용</span></div><div id="terminal20Body">데이터 수집 대기</div></article><article id="fusionCard13" aria-label="통합 AI">통합 AI 수집 대기</article><article id="quality13">데이터 품질 대기</article><article><details><summary>AI 전략 경쟁 · 검증 현황</summary><div id="duel13"></div></details></article><article class="perfpanel1220"><div class="titlebar"><h2>엔진별 성적표</h2><span class="muted" id="perfAt1220">대기</span></div><div class="perfcontrols1220"><select id="perfTf1220" aria-label="성과 시간봉"><option value="all">전체 시간봉</option><option value="1">1분봉</option><option value="3">3분봉</option><option value="5">5분봉</option></select><select id="perfGroup1220" aria-label="연구 엔진"><option value="main">주요 연구</option><option value="all">모든 엔진</option><option value="lab">전략 실험</option><option value="validation">독립 검증</option><option value="ai">AI 비교</option></select></div><a href="/accuracy-v42">3분봉 적중률 비교</a><div id="perfBoard1220"></div><details><summary>성과 계산 기준</summary><p class="muted">승률은 비용 반영 순수익 양수 / 유효 종료 체결. TP율과 다릅니다. 방향은 신호 마감 뒤 한 봉을 건너뛴 다음 전체 봉 시가(실제 등록 시각이 더 늦으면 그 이후 첫 전체 봉) 대비 1봉·3봉 종가의 방향 일치율입니다. 보합은 미적중, 미체결도 방향 평가 가능, 공백·미완료 봉 제외. 등록 시각 없는 기존 기록은 봉 기준 근사. 같은 시간·방향의 방향 표본 및 동일 매매 계획은 중복 제거. 엔진끼리 표본이 겹치므로 합산하지 않습니다. 최근 30일, 엔진당 최신 최대 2,000후보. 20건 미만은 잠정 표본입니다.</p></details></article><article><h2>시장 방향 AI</h2><div id="perfForecast1220"></div><small>기존 5·15·30분 상승·중립·하락 분류의 과거 사전 예측 적중률. 매매 승률과 별개.</small></article><article><details id="perfDiagnostics1220"><summary>상세 분석 · 데이터 상태 · 기존 성적표</summary><article><div class="titlebar"><h2>🧠 AI 시장 판단</h2><span class="tag">독립 연구</span></div><div class="compsel"><select id="marketTf930" aria-label="분석 시간봉"><option value="1">1분</option><option value="3" selected>3분</option><option value="5">5분</option></select><select id="marketTier930" aria-label="국면 경쟁 유형"><option value="price">가격 연구</option><option value="flow">수급 연구</option></select></div><div id="diag931"></div><details><summary>🐋 V12 실제 수급 · AI 비교</summary><div id="flow1200"></div></details><details><summary>👑 V11 체결 순서 · 독립 검증</summary><div id="v1100"></div></details><details><summary>🧠 V10 장기 학습 · 검증 센터</summary><div id="v1000"></div></details><details><summary>🧪 V9.4.0 전략 개선 실험실</summary><div id="lab940"></div></details><details><summary>📋 기존 시장·수급 상세</summary><div id="market930"></div></details><details><summary>국면별 전략 경쟁</summary><div id="rank930"></div></details><details><summary>신호 등급 성적</summary><div id="grades930"></div></details></article><article><h2>🔮 5·15·30분 방향 연구</h2><div id="forecast930"></div><details><summary>💧 유동성 첫 도달 연구 (30분)</summary><div id="route930"></div></details><small>1분 확정봉 기반 · ±0.05% 중립 · 수익 확률 아님 · 유사 사례 20개 이상에서만 표시 · 실제 예측 검증 전 연구용</small></article><article><div class="titlebar"><h2>🏆 AI 전략 경쟁</h2><span class="tag">모의 검증</span></div><div class="compsel"><select id="compTf" aria-label="경쟁 시간봉"><option value="1">1분</option><option value="3" selected>3분</option><option value="5">5분</option></select><select id="compTier" aria-label="연구 유형"><option value="price">가격 연구</option><option value="flow">수급 연구</option></select></div><div id="compBoard"></div><details><summary>신규 신호 우선순위 검증</summary><div id="compCohorts"></div></details><small>신호는 차단하지 않음 · 선두는 최근 30일, 종료 40건 및 5일 이상, 평균 순수익과 일별 보수 점수가 모두 양수일 때만 선정 · 모의 결과</small></article><article><h2>시간봉 준비 상태</h2><div id="scanReady"></div><div id="scanStatus"></div></article><article><details><summary>실시간 SMC 진단</summary><div id="research903"></div></details><details><summary>보조 AI · 수집 품질</summary><div id="research904"></div></details><details><summary>기존 다중 전략 성적표</summary><div id="multi915"></div></details><details><summary>데이터 수집</summary><div id="data"></div></details><details><summary>신호 차단 통계</summary><div id="blocks"></div></details><small>스마트머니 의도는 공개 데이터로 확인할 수 없음 · 관측 기반 후보</small></article></details></article></section>
<section id="page-alerts" class="page" hidden><h2>알림</h2><article><h2>텔레그램 전송 상태</h2><div id="alertStatus"></div><small>서버 전송 기록이며 실제 기기 수신 확인은 아님</small></article><article><h2>텔레그램 연구 알림</h2><form id="researchAlertForm"><label class="researchAlertChoice" data-eth-only><span>RF 강화 (ETH 1분)</span><input id="researchAlertRf" type="checkbox" disabled></label><label class="researchAlertChoice"><span>반전 AI 후보</span><input id="researchAlertReversal" type="checkbox" disabled></label><label class="researchAlertChoice"><span>다중 SMC 기계학습 후보</span><input id="researchAlertMulti" type="checkbox" disabled></label><label class="researchAlertChoice" hidden><span>반전 연구 후보</span><input id="researchAlertXgb" type="checkbox" disabled></label><label class="researchAlertChoice"><span>VWAP·수급 종합 LONG/SHORT</span><input id="researchAlertConfluence" type="checkbox" disabled></label><label class="researchAlertChoice" data-btc-only><span>외부시장 종합 LONG/SHORT</span><input id="researchAlertExternal" type="checkbox" disabled></label><label class="researchAlertChoice"><span>AI 하모닉 패턴 · 전 분봉 (1·3·5·15·60·240분)</span><input id="researchAlertHarmonic" type="checkbox" disabled></label><label class="researchAlertChoice"><span>SMC 구역 진입 · 지정가에 닿았을 때만 · 전 분봉</span><input id="researchAlertSmc" type="checkbox" disabled></label><label class="researchAlertChoice"><span>히트맵 흡수 · 델타 확인된 진입만</span><input id="researchAlertAbsorb" type="checkbox" disabled></label><label class="researchAlertChoice"><span>IV Wall 도달 · 4시간 예상 범위 끝</span><input id="researchAlertIvwall" type="checkbox" disabled></label><label class="researchAlertChoice" data-eth-only><span>히트맵 AI 롱·숏 · 1분</span><input id="researchAlertHeatAi" type="checkbox" disabled></label><label class="researchAlertChoice" data-eth-only><span>급등락 변곡점 · 1분</span><input id="researchAlertTurn" type="checkbox" disabled></label><div class="bar"><button id="saveResearchAlerts" type="submit" disabled>연구 알림 저장</button><small>관리자 비밀번호 필요</small></div><div id="researchAlertStatus" class="statusline" role="status" aria-live="polite"></div></form></article><article data-btc-only><h2>텔레그램 테스트</h2><p class="muted">가상 체결가·TP·SL 복사 버튼을 텔레그램으로 전송해요. 매매 신호나 학습 데이터에 반영되지 않아요.</p><button id="telegramCopyTest" type="button" style="width:100%;color:var(--green);border-color:#23736b;background:#10302f;font-weight:700;padding:12px">✈ 테스트 알림 전송</button><div id="telegramCopyStatus" class="statusline" role="status" aria-live="polite" style="margin:9px 0">관리자 비밀번호 필요 · 1분에 1회</div></article><article><h2>최근 연구 후보</h2><div id="alertSignals"></div></article></section>
<section id="page-menu" class="page" hidden><article><h2>운영·데모 주문</h2><div id="terminalStatus50">연결 상태 확인 중</div>
<details id="demoPanel50" hidden><summary>Bybit 데모 관리자</summary>
<form id="demoForm50"><label for="demoRef50">성과 통과 신호 ID 또는 데모 주문 번호</label>
<input id="demoRef50" autocomplete="off" maxlength="120">
<label for="demoQty50">BTC 수량</label><input id="demoQty50" inputmode="decimal" placeholder="0.001">
<div class="ops-switch"><button type="submit" value="place">데모 지정가 제출</button><button type="submit" value="reconcile">체결 대조</button><button type="submit" value="cancel">미체결 취소</button><button type="submit" value="list">후보·최근 주문</button></div></form>
<div id="demoResult50" role="status"></div></details></article><article><h2>Bybit 실전 자동매매</h2><div id="bybitLiveStatus">실전 연결 상태 확인 중</div><div class="ops-switch"><button id="bybitLiveReview" type="button">승인 조건 확인</button><button id="bybitLiveStop" type="button">실전 신규 주문 중지</button></div></article><article><h2>Bybit 성과 선별 모의 자동매매</h2><div id="bybitScoreStatus">운영 상태 수신 대기</div><button id="bybitScoreToggle" type="button" disabled>신규 모의 진입</button></article><article><h2>Toobit 모의 자동매매</h2><div id="toobitPaperStatus">Toobit 확정봉 수신 대기</div><div class="ops-switch"><button type="button" id="toobitPaperToggle" disabled>모의 설정</button></div></article><h2>설정</h2><article><h2>다중전략 알림 등급</h2><div class="bar"><select id="grade930"><option value="C">C 이상 · 모두</option><option value="B">B 이상</option><option value="A">A 이상</option><option value="S">S만</option></select><button id="saveGrade930">서버 설정 저장</button></div><div id="gradeInfo930" class="statusline"></div><small>신규 분류된 다중전략 알림에만 적용 · 연구 기록과 신호 생성은 유지 · 관리자 비밀번호 필요</small></article><article><h2>신호 민감도</h2><div class="bar"><select id="mode915"><option value="safe">보수적</option><option value="normal">균형</option><option value="active">공격적</option><option value="scalp">초단타</option></select><button id="save915">서버 설정 저장</button></div><div id="modeinfo" class="statusline"></div><small>관리자 비밀번호 필요 · 저장 전까지 기존 모드 적용</small></article><article><h2>시스템 정보</h2><div id="systeminfo"></div><small id="version"></small></article><small class="footnote">연구별 비용 가정은 성과 화면에서 확인할 수 있습니다.</small></section>
</main><script>
const $=id=>document.getElementById(id),num=(v,n=2)=>v==null?'—':Number(v).toLocaleString('en-US',{minimumFractionDigits:n,maximumFractionDigits:n}),pct=v=>v==null?'—':num(v*100,2)+'%',esc=v=>String(v??'—').replace(/[&<>"']/g,x=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[x])),kv=(a,b)=>'<div class="kv"><span>'+esc(a)+'</span><span>'+esc(b)+'</span></div>',date=v=>new Date(v).toLocaleString('ko-KR',{timeZone:'Asia/Seoul',month:'numeric',day:'numeric',hour:'2-digit',minute:'2-digit'});
let state=null,n=60,offset=0,stateRequest=null,points=new Map(),lastX=null,lastDist=null;
const reversalToggle112=$('reversalAI112');
try{reversalToggle112.checked=localStorage.getItem('smc.chart.reversal112')!=='off'}catch(_){}
reversalToggle112.addEventListener('change',()=>{
 try{localStorage.setItem('smc.chart.reversal112',reversalToggle112.checked?'on':'off')}catch(_){}
 draw();
});
function reversalStatus112(){
 const note=$('reversalStatus112');
 note.hidden=!reversalToggle112.checked||state?.tf!==Number($('tf').value);
 if(note.hidden)return;
 const status=state?.reversal_ai_status;
 const legend='🟢 바닥 후보 · 🔴 고점 후보';
 note.textContent=status?.ready?legend:status===null?legend+' · 1·3·5분':
  '반전 AI · '+(status?.reason||'모델 준비 중')+(Number.isFinite(status?.n)?' · 표본 '+status.n+'건':'');
}
function reversalMarks112(sources,tf){
 if(!reversalToggle112.checked)return [];
 const marks=new Map();
 for(const source of sources)for(const {s,tf:interval,side} of source.reversal_ai||[]){
  if(interval!==tf||!Number.isSafeInteger(s)||s<=0||s%(tf*60000)!==0||(side!==1&&side!==-1))continue;
  marks.set(s+':'+side,{s,side,emoji:side===1?'🟢':'🔴'});
 }
 return [...marks.values()];
}
const xgbToggle112=$('xgbReversal112');
xgbToggle112.checked=false;
xgbToggle112.addEventListener('change',()=>{
 try{localStorage.setItem('smc.chart.xgbReversal112',xgbToggle112.checked?'on':'off')}catch(_){}
 draw();
});
const xgbSelectionToggle112=$('xgbSelection112');
xgbSelectionToggle112.checked=false;
xgbSelectionToggle112.addEventListener('change',()=>{
 try{localStorage.setItem('smc.chart.xgbSelection112',xgbSelectionToggle112.checked?'on':'off')}catch(_){}
 draw();
});
function xgbSelectionStatus112(){
 const note=$('xgbSelectionStatus112');
 note.hidden=!xgbSelectionToggle112.checked;
 if(note.hidden)return;
 const view=state?.tf===3?state.xgb_reversal?.selection:null;
 const label='XGBoost 선별 연구 · '+(Number($('tf').value)!==3?'3분봉에서 표시':
  !xgbToggle112.checked?'XGBoost 반전 표시 대기':
  (view?.ready?'◆ 선별 후보':'모델 준비 중')+(Number.isInteger(view?.n)&&view.n>=0?' · 학습 '+view.n+'건':''));
 if(note.textContent!==label)note.textContent=label;
}
let xgbSummaryHtml='';
for(const id of ['xgbShowStats','xgbShowLevels']){
 const checkbox=$(id), key='smc.chart.'+id;
 try{checkbox.checked=localStorage.getItem(key)!=='off'}catch(_){}
 checkbox.onchange=()=>{try{localStorage.setItem(key,checkbox.checked?'on':'off')}catch(_){}draw()};
}
function xgbSummary112(){
 const panel=$('xgbPanel');
 panel.hidden=!xgbToggle112.checked||![1,3,5].includes(Number($('tf').value));
 if(panel.hidden)return;
 const view=state?.tf===Number($('tf').value)?state.xgb_reversal:null;
 const signal=view?.signal, summary=view?.paper;
 const side=signal?.side===1?'롱':'숏';
 const status=view?.latest?(view.latest.side===1?'롱 모의 진행':'숏 모의 진행'):
  view?.status==='확정봉 반전 감시 중'?'다음 신호 대기':view?.status||'확정봉 데이터 대기';
 let html='<div class="rf-strip"><b>XGBoost 반전</b><span>'+esc(status)+'</span>'+
  (Number.isFinite(signal?.p)?'<small>최근 '+side+' 점수 '+num(signal.p*100,1)+'%</small>':'')+'</div>';
 if($('xgbShowStats').checked){
  const count=summary?.evaluated??0, win=count?num(100*summary.wins/count,1)+'%':'—';
  const average=Number.isFinite(summary?.average)?num(summary.average*100,3)+'%':'—';
  html+='<div class="rf-metrics"><span>평가 <b>'+count+'건</b></span><span>승률 <b>'+win+
   '</b></span><span>평균 손익 <b>'+average+'</b></span></div>';
  html+='<small>'+(summary?.bars?'확정 '+summary.bars+'봉 · ':'')+'모의 · 수수료 0'+
   (summary?.open?' · 진행 '+summary.open+'건':'')+(summary?.gaps?' · 누락 제외 '+summary.gaps+'건':'')+'</small>';
 }
 if(html!==xgbSummaryHtml){xgbSummaryHtml=html;$('xgbSummary').innerHTML=html}
}
function xgbStatus112(){
 const note=$('xgbStatus112');
 note.hidden=!xgbToggle112.checked||state?.tf!==Number($('tf').value);
 if(note.hidden)return;
 const view=state?.xgb_reversal,status=view?.status;
 const gain=view?.latest?.importance||view?.importance;
 const importance=view?.latest&&view.latest.active!==false&&Array.isArray(gain)&&gain.length===4&&gain.every(Number.isFinite)?
  ' · 기여도 '+['RSI','상대 거래량','표준화 가격','ADX'].map((name,i)=>name+' '+num(gain[i],0)+'%').join(', '):'';
 const label='XGBoost 반전 · ▲ 바닥 후보 / ▼ 고점 후보'+(status?' · '+status:'')+importance;
 if(note.textContent!==label)note.textContent=label;
}
function xgbSignal112(signal,tf){
 return signal?.tf===tf&&Number.isSafeInteger(signal.s)&&signal.s>0&&signal.s%(tf*60000)===0&&
  (signal.side===1||signal.side===-1)&&Number.isFinite(signal.p)&&signal.p>=0&&signal.p<=1;
}
function xgbMarks112(sources,tf){
 if(!xgbToggle112.checked)return [];
 const marks=new Map();
 for(const source of sources)for(const signal of source.xgb_reversal?.signals||[]){
  if(xgbSignal112(signal,tf))marks.set(signal.s+':'+signal.side,signal);
 }
 return [...marks.values()];
}
function xgbSelectedMark112(signal){
 return xgbSelectionToggle112.checked&&signal.tf===3&&signal.selected===true;
}
function xgbMarkLabel112(signal){
 return (xgbSelectedMark112(signal)?'◆ ':'')+(signal.side===1?'▲ ':'▼ ')+num(signal.p*100,1)+'%';
}
function xgbMarkColor112(signal){
 if(xgbSelectedMark112(signal))return signal.side===1?'#ffe3a3':'#b3daff';
 return signal.side===1?'#ffcf70':'#79b7ff';
}
const xgbBurstToggle112=$('xgbBurst112');
xgbBurstToggle112.checked=false;
xgbBurstToggle112.addEventListener('change',()=>{
 try{localStorage.setItem('smc.chart.xgbBurst112',xgbBurstToggle112.checked?'on':'off')}catch(_){}
 draw();
});
function xgbBurstStatus112(){
 const note=$('xgbBurstStatus112'),onThreeMinutes=Number($('tf').value)===3;
 xgbBurstToggle112.disabled=!onThreeMinutes;
 note.hidden=!xgbBurstToggle112.checked;
 if(note.hidden)return;
 const status=state?.tf===3?state.xgb_burst?.status:null;
 const label=onThreeMinutes?'XGBoost 급등·급락 · 확정봉 이후 15분 연구 · '+(status||'모델 준비 중'):
  'XGBoost 급등·급락 · 3분봉에서 표시';
 if(note.textContent!==label)note.textContent=label;
}
function xgbBurstMarks112(sources,tf){
 if(tf!==3||!xgbBurstToggle112.checked)return [];
 const marks=new Map();
 for(const source of sources)for(const signal of source.xgb_burst?.signals||[]){
  if(!Number.isSafeInteger(signal.s)||signal.s<=0||signal.s%180000!==0||
     (signal.side!==1&&signal.side!==-1)||!Number.isFinite(signal.p)||signal.p<0||signal.p>1)continue;
  marks.set(signal.s,signal);
 }
 return [...marks.values()];
}
function xgbBurstLabel112(side){return side===1?'⚡ LONG':'⚡ SHORT'}
function xgbBurstColor112(side){return side===1?'#b7f67f':'#ff8ac4'}
const marketSymbol=document.body.dataset.symbol, marketCoin=marketSymbol.replace('USDT','');
const marketDrawKey=marketCoin==='BTC'?'smc.chart.draw403':'smc.chart.draw403.'+marketCoin;
const indicatorCatalog=[
 ['signals','다중 SMC 기계학습','signal','1·3·5분 · 검증된 롱·숏 신호와 가격선'],
 ['trendCloud','AI 수급 구름','trend','26봉 선행 · CVD · 대량 체결 · 외부시장 · OI · 호가'],
 ['trendDetector','AI 추세 감지기','trend','확정봉으로 상승·중립·하락 점수 계산'],
 ['knnNavigator','KNN 추세 내비게이터','trend','유사 가격 추세선 · 평균선 · 방향 배경 · 설정 가능'],
 ['aiFollow','AI 추세추종 롱·숏','trend','EMA 추세와 AI 방향이 일치한 확정봉에 표시'],
 ['smcLux','SMC 구조 (LuxAlgo 한글판)','levels','Swing·Internal BOS/CHoCH · OB · FVG · EQH/EQL · 매매 가이드'],
 ['harmonicDetector','AI 하모닉 패턴','levels','가틀리·배트·버터플라이·크랩 · 학습 점수로 자동 그림'],
 ['cvdPane','실제 체결 CVD','flow','아래 창 · Bybit 실제 체결 매수−매도 누적 · 다이버전스'],
 ['externalHeatmap','호가 유동성 히트맵','flow','3분 · 관측된 매수·매도 호가벽'],
 ['externalStudy','외부시장 종합 LONG/SHORT','signal','3분 · 24시간 연구 수집 · 알림 KST 09–21시'],
 ['confluenceStudy','VWAP·수급 종합 LONG/SHORT','signal','3분 · VWAP, OI·CVD, 추세·횡보 합의'],
 ['breakoutStudy','돌파 안착·실패','signal','3분 · 첫 리테스트와 돌파 실패 표시'],
 ['absorptionStudy','청산 후 흡수','flow','3분 · 청산 집중 후 가격 회복'],
 ['reversalAI112','반전 AI','signal','기존 바닥·고점 연구'],
 ['history','종료 기록','signal','종료된 전략 신호'],
 ['structure','SMC 구조','levels','OB · FVG · BOS · CHoCH'],
 ['sr132','지지·저항','levels','핵심 가격 레벨'],
 ['whales','대량 체결','flow','검증된 대량 체결 표시'],
 ['walls12','호가벽','flow','관측된 호가벽'],
 ['tvVol403','거래량','chart','캔들별 거래량'],
 ['tvProfile44','거래량 프로필','chart','가격대별 거래량과 POC'],
 ['tvGrid403','차트 격자','chart','차트 배경 눈금']
].filter(([id])=>marketCoin==='BTC'||!['externalStudy','externalHeatmap'].includes(id));
const indicatorPanel=$('indicatorPanel'),indicatorList=$('indicatorList'),indicatorSearch=$('indicatorSearch');
const indicatorThree=new Set(['externalHeatmap','externalStudy','confluenceStudy','breakoutStudy','absorptionStudy']);
let indicatorView='all',indicatorFavorites=new Set(),indicatorPrefs={};
try{
 const fav=JSON.parse(localStorage.getItem('smc.indicators.favorites')||'[]');
 if(Array.isArray(fav))indicatorFavorites=new Set(fav);
 const prefs=JSON.parse(localStorage.getItem('smc.indicators.visibility')||'{}');
 if(prefs&&typeof prefs==='object')indicatorPrefs=prefs;
}catch(_){}
for(const [id] of indicatorCatalog){
 const control=$(id);
 if(control.type==='checkbox'&&typeof indicatorPrefs[id]==='boolean')control.checked=indicatorPrefs[id];
}
function syncExternalHeat(){
 if(typeof indicatorPrefs.externalHeatmap!=='boolean')
  $('externalHeatmap').checked=$('externalStudy').checked;
}
if(marketCoin==='BTC')syncExternalHeat();else $('externalStudy').checked=$('externalHeatmap').checked=false;
$('externalStudy').addEventListener('change',syncExternalHeat);
for(const id of ['externalHeatmap','externalStudy','confluenceStudy','breakoutStudy','absorptionStudy'])$(id).addEventListener('change',draw);
$('trendCloud').addEventListener('change',draw);
$('trendDetector').addEventListener('change',draw);
$('cvdPane').addEventListener('change',draw);
$('harmonicDetector').addEventListener('change',draw);
$('knnNavigator').addEventListener('change',draw);
$('knnNavigatorPanel').addEventListener('smartmoney-knn-settings',draw);
$('aiFollow').addEventListener('change',draw);
$('smcLux').addEventListener('change',draw);
document.addEventListener('smartmoney-trend-detector-ready',requestChartStudies);
document.addEventListener('smartmoney-harmonic-ready',requestChartStudies);
document.addEventListener('smartmoney-knn-navigator-ready',requestChartStudies);
document.addEventListener('smartmoney-ai-follow-ready',requestChartStudies);
document.addEventListener('smartmoney-smc-lux-ready',requestChartStudies);
function indicatorEnabled(id){
 const control=$(id);
 return control.type==='checkbox'?control.checked:control.getAttribute('aria-pressed')==='true';
}
function renderIndicators(){
 const allOn=indicatorCatalog.filter(([id])=>indicatorEnabled(id)).length;
 $('openIndicators').textContent='지표 · '+allOn;
 if(!indicatorPanel.open)return;
 $('indicatorViews').querySelectorAll('button').forEach(button=>{
  button.setAttribute('aria-pressed',String(button.dataset.view===indicatorView));
  if(button.dataset.view==='on')button.firstElementChild.textContent=allOn;
  if(button.dataset.view==='favorites')button.firstElementChild.textContent=indicatorCatalog.filter(([id])=>indicatorFavorites.has(id)).length;
 });
 const indicatorCategory=$('indicatorCategories').value;
 const query=indicatorSearch.value.trim().toLocaleLowerCase();
 const visible=indicatorCatalog.filter(([id,name,category,summary])=>
  (indicatorCategory==='all'||indicatorCategory===category)
  &&(indicatorView==='all'||(indicatorView==='on'?indicatorEnabled(id):indicatorFavorites.has(id)))
  && (!query||(name+' '+summary).toLocaleLowerCase().includes(query)));
 indicatorList.innerHTML=visible.map(([id,name,,summary])=>{
  const checked=indicatorEnabled(id),starred=indicatorFavorites.has(id);
  const tf=Number($('tf').value);
  const disabled=$(id).disabled||(indicatorThree.has(id)&&tf!==3)||(id==='signals'&&![1,3,5].includes(tf));
  return '<div class="indicator-row"><button type="button" class="indicator-pick" data-indicator="'+id+
   '" aria-pressed="'+checked+'"'+(disabled?' disabled':'')+'><span><b>'+esc(name)+'</b><small>'+esc(summary+(disabled?' · 시간봉 확인':''))+
   '</small></span><span class="indicator-switch" aria-hidden="true"></span></button><button type="button" class="indicator-star" data-star="'+id+
   '" aria-label="'+esc(name+' 즐겨찾기')+'" aria-pressed="'+starred+'"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="m12 3 2.7 5.6 6.2.9-4.5 4.4 1.1 6.2-5.5-2.9-5.5 2.9 1.1-6.2-4.5-4.4 6.2-.9z"/></svg></button></div>';
 }).join('')||'<p class="empty">표시할 지표가 없습니다.</p>';
}
$('openIndicators').onclick=()=>{
 if(indicatorPanel.open)return;
 indicatorSearch.value='';
 indicatorPanel.showModal();
 renderIndicators();
 // Leave search available without opening the phone keyboard on every visit.
 $('closeIndicators').focus();
};
$('closeIndicators').onclick=()=>indicatorPanel.close();
indicatorPanel.addEventListener('click',event=>{
 if(event.target!==indicatorPanel)return;
 const rect=indicatorPanel.getBoundingClientRect();
 if(event.clientX<rect.left||event.clientX>rect.right||event.clientY<rect.top||event.clientY>rect.bottom)indicatorPanel.close();
});
function filterIndicators(){indicatorList.scrollTop=0;renderIndicators()}
indicatorSearch.oninput=filterIndicators;
$('indicatorViews').onclick=event=>{const button=event.target.closest('[data-view]');if(button){indicatorView=button.dataset.view;filterIndicators()}};
$('indicatorCategories').onchange=filterIndicators;
indicatorList.onclick=event=>{
 const pick=event.target.closest('[data-indicator]'),star=event.target.closest('[data-star]');
 if(pick){
  const id=pick.dataset.indicator,source=$(id);
  source.click();
  showCandleSignals(null,[]);
  if(source.type==='checkbox'){
   indicatorPrefs[id]=source.checked;
   try{localStorage.setItem('smc.indicators.visibility',JSON.stringify(indicatorPrefs))}catch(_){}
  }
  renderIndicators();
  (indicatorList.querySelector('[data-indicator="'+id+'"]')||$('indicatorViews').querySelector('[aria-pressed=true]')).focus({preventScroll:true});
 }else if(star){
  const id=star.dataset.star;
  if(indicatorFavorites.has(id))indicatorFavorites.delete(id);else indicatorFavorites.add(id);
  try{localStorage.setItem('smc.indicators.favorites',JSON.stringify([...indicatorFavorites]))}catch(_){}
  renderIndicators();
  (indicatorList.querySelector('[data-star="'+id+'"]')||$('indicatorViews').querySelector('[aria-pressed=true]')).focus({preventScroll:true});
 }
};
function chartStudyMarks(sources,tf){
 if(tf!==3)return [];
 const signals=new Map();
 for(const source of sources)for(const mark of source.chart_studies?.signals||[]){
  if((mark.kind==='breakout'&&$('breakoutStudy').checked)||(mark.kind==='absorption'&&$('absorptionStudy').checked)||(mark.kind==='confluence'&&$('confluenceStudy').checked))
   signals.set(mark.kind+':'+mark.s,mark);
 }
 if($('externalStudy').checked)for(const source of sources)for(const mark of source.external_consensus?.signals||[])
  signals.set('external:'+mark.s,mark);
 return [...signals.values()];
}
function chartStudyLabel(mark){
 if(mark.result==='failed')return mark.side===1?'상승 돌파 실패':'하락 돌파 실패';
 const side=mark.side===1?'LONG':'SHORT';
 if(mark.kind==='external')return '외부 종합 '+side;
 if(mark.kind==='confluence')return '◆ 종합 '+side;
 return (mark.kind==='breakout'?'안착 ':'흡수 ')+side+(mark.flow===true?'':' · 후보');
}
function chartStudyColor(mark){if(mark.kind==='external')return mark.side===1?'#b5f986':'#ffadcf';if(mark.kind==='confluence')return mark.side===1?'#7befd6':'#ff9d8a';return mark.result==='failed'?'#eac27e':mark.kind==='absorption'?'#cba4f2':'#8ad8e6'}
function chartStudyStatus(){
 const el=$('chartStudyStatus'),detail=$('chartStudyDetail');
 const breakout=$('breakoutStudy').checked,absorption=$('absorptionStudy').checked,combined=$('confluenceStudy').checked,external=$('externalStudy').checked,heat=$('externalHeatmap').checked;
 const onThree=$('tf').value==='3',legend=$('externalHeatLegend'),liveHeat=heat&&onThree;
 legend.hidden=!liveHeat;
 if(liveHeat){
  const count=state?.tf===3?(state.external_consensus?.heat?.length||0):0;
  $('externalHeatCount').textContent=count?'관측 호가 '+count+'개':'호가 수신 대기';
 }
 el.hidden=detail.hidden=!onThree||!(breakout||absorption||combined||external||heat);
 if(el.hidden)return;
 const data=state?.tf===3?state.chart_studies:null, read=data?.confluence;
 const trend=read?.regime===1?'상승 추세':read?.regime===-1?'하락 추세':read?.regime===0?'횡보':'장세 대기';
 const direction=read?.side===1?'LONG':read?.side===-1?'SHORT':'합의 대기';
 const intake=read?.oi==null||read?.cvd==null?'OI·CVD 자료 대기':'OI '+pct(read.oi)+' · CVD '+num(read.cvd,1)+' '+marketCoin;
 const assessment=combined?trend+' · '+direction+' · '+(read?.vwap?'봉 기반 VWAP '+num(read.vwap,1)+' · ':'')+intake:'';
 const x=state?.tf===3?state.external_consensus:null;
 const names={coinbase:'Coinbase',binance:'Binance 현물',okx:'OKX',kraken:'Kraken'};
 const status=Object.entries(x?.sources||{}).map(([name,value])=>{
  const vote=x.votes?.[name];
  return names[name]+' '+value+(vote===1?' LONG':vote===-1?' SHORT':vote===0?' 중립':'');
 }).join(' · ');
 const mic=x?.micro;
 const flowLabel=value=>value===1?'매수 우세':value===-1?'매도 우세':value===0?'중립':'관측 대기';
 const liquidity=external?'대량 체결 '+flowLabel(mic?.large)+' · 근접 호가벽 '+flowLabel(mic?.wall):'';
 const summary=x?.side===1?'외부 종합 LONG':x?.side===-1?'외부 종합 SHORT':x?.reason||'외부 자료 대기';
 el.textContent=external?summary:combined?trend+' · '+direction:(breakout?'돌파':'')+(breakout&&absorption?' · ':'')+(absorption?'청산 흡수':'')||(heat?'호가 유동성':'');
 detail.textContent=[external?status:'',liquidity,heat?'실제 관측 호가 · 초록 매수 / 분홍 매도':'',assessment,breakout?'검증 수급 '+(data?.flow??'—')+'/20봉':'',
  absorption?'청산 관측 '+(data?.liquidation??'—')+'/20봉':''].filter(Boolean).join(' · ');
}
function paintExternalHeat(c,sources,tf,coordinate,price){
 if(tf!==3||!$('externalHeatmap').checked)return;
 const cells=new Map();
 for(const source of sources)for(const cell of source.external_consensus?.heat||[])
  cells.set(cell.s+':'+cell.side,cell);
 c.save();
 for(const cell of cells.values()){
  const x=coordinate(cell.s),y=price(cell.price);
  if(!Number.isFinite(x)||!Number.isFinite(y))continue;
  const next=coordinate(cell.s+180000);
  const width=Number.isFinite(next)?Math.max(2,Math.abs(next-x)) : 6;
  c.globalAlpha=Math.min(.72,.30+.10*Math.log1p(cell.usd/100000));
  c.fillStyle=cell.side===1?'#42e2a5':'#ff82ad';
  c.fillRect(x-width/2,y-3,width,6);
 }
 c.restore();
}
function paintStudyVwap(c,sources,tf,coordinate,price){
 if(tf!==3||!$('confluenceStudy').checked)return;
 const points=new Map();
 for(const source of sources)for(const point of source.chart_studies?.vwap||[])points.set(point.s,point);
 c.save();c.strokeStyle='#ffd39a';c.lineWidth=1.5;c.beginPath();
 let previous=null;
 for(const point of [...points.values()].sort((a,b)=>a.s-b.s)){
  const x=coordinate(point.s),y=price(point.price);
  if(!Number.isFinite(x)||!Number.isFinite(y)){previous=null;continue}
  if(previous&&point.anchor===previous.anchor&&point.s-previous.s===180000)c.lineTo(x,y);
  else c.moveTo(x,y);
  previous=point;
 }
 c.stroke();c.restore();
}
function renderTrendCloud(){
 const element=$('trendCloudStatus');
 const detail=$('trendCloudDetail');
 element.hidden=detail.hidden=!$('trendCloud').checked;
 if(element.hidden)return;
 const cloud=state?.tf===Number($('tf').value)?state.trend_cloud:null;
 const side=cloud?.side||0;
 const reason=cloud?.reason||'확정봉 수신 대기';
 const lead=cloud?.lead_bars;
 const text=(lead?lead+'봉 선행 · ':'')+(side?(side===1?'LONG':'SHORT')+' · 확인 AI '+cloud.confirmed+'개':
  (cloud?.structure===1?'수급 LONG · ':cloud?.structure===-1?'수급 SHORT · ':'')+reason);
 const label=element.querySelector('span');
 if(label.textContent!==text)label.textContent=text;
 label.className=side===1?'pos':side===-1?'neg':'muted';
 element.title=cloud?.asof?'확정 '+date(cloud.asof)+' KST · '+reason:reason;
 const direction=v=>v==null?'자료 대기':v>.05?'매수 우세':v<-.05?'매도 우세':'중립';
 const source=cloud?.sources||{};
 const external=source.external==null?'':(' ('+(cloud.venues||[]).join('·')+' '+date(cloud.external_at)+' 기준)');
 detail.textContent='수급 구름'+(lead?' · 확인된 수급을 '+lead+'봉 앞으로 표시':'')+' · '+[
  'CVD '+direction(source.cvd),'대량 체결 '+direction(source.large),
  '외부시장 '+direction(source.external)+external,'OI '+direction(source.oi),'호가 '+direction(source.book)
 ].join(' · ');
}
function trendCloudLead(){
 if(!$('trendCloud').checked||state?.tf!==Number($('tf').value))return 0;
 const cloud=state.trend_cloud;
 const last=state.forming?.[0]??state.candles?.at(-1)?.s;
 return cloud?.points?.length>1&&cloud.points.at(-1)[0]+cloud.lead_bars*state.tf*60000>last?cloud.lead_bars:0;
}
function paintTrendCloud(c,sources,tf,coordinate,price,width,lastCandle){
 if(!$('trendCloud').checked)return;
 const unique=new Map(), step=tf*60000;
 for(const source of sources){
  const cloud=source.trend_cloud;
  if(!cloud?.lead_bars)continue;
  for(const [origin,a,b,side] of cloud.points) {
   const stamp=origin+cloud.lead_bars*step;
   unique.set(stamp,[stamp,a,b,side]);
  }
 }
 const plot=(left,right,direction)=>{
  const future=right.stamp>lastCandle;
  c.fillStyle=direction===1?(future?'#38baa75c':'#38baa736'):
    direction===-1?(future?'#e76d8555':'#e76d8533'):(future?'#8392a448':'#8392a426');
  c.beginPath();c.moveTo(left.x,left.a);c.lineTo(right.x,right.a);
  c.lineTo(right.x,right.b);c.lineTo(left.x,left.b);c.closePath();c.fill();
  if(future){
   c.strokeStyle=direction===1?'#54cbb68c':direction===-1?'#fc8ea48c':'#a7b4c27d';
   c.lineWidth=1;
   c.beginPath();c.moveTo(left.x,left.a);c.lineTo(right.x,right.a);
   c.moveTo(left.x,left.b);c.lineTo(right.x,right.b);c.stroke();
  }
 };
 c.save();
 let previous;
 for(const [stamp,a,b,flowSide] of [...unique.values()].sort((x,y)=>x[0]-y[0])){
  const current={stamp,x:coordinate(stamp),a:price(a),b:price(b),dir:flowSide||0};
  if(![current.x,current.a,current.b].every(Number.isFinite)){previous=null;continue}
  if(previous&&stamp-previous.stamp===step&&current.x>=0&&previous.x<=width){
   const da=previous.a-previous.b,db=current.a-current.b;
   if(da*db<0){
    const fraction=da/(da-db);
    const y=previous.a+(current.a-previous.a)*fraction;
    const cross={stamp:stamp-step+step*fraction,x:previous.x+(current.x-previous.x)*fraction,a:y,b:y};
    plot(previous,cross,previous.dir);plot(cross,current,current.dir);
   }else{
    plot(previous,current,current.dir);
   }
  }
  previous=current;
 }
 c.restore();
}
function xgbPlan112(visible){
 const latest=state?.xgb_reversal?.latest;
 if(!visible||!xgbToggle112.checked||!$('xgbShowLevels').checked||!xgbSignal112(latest,state.tf)||latest.active===false)return [];
 const targets=[latest.tp1,latest.tp2,latest.tp3].map((price,i)=>[
  price,'XG '+(i+1)+'차 목표가'+(latest.hits?.[i]?' ✓':''),latest.hits?.[i]?'#68e6cf':['#73ceb3','#49ac96','#24a08c'][i]]);
 return [[latest.entry,'XG 진입가','#c4abff'],[latest.stop??latest.sl,'XG 손절가','#fb8f9a'],
  ...targets].filter(([v])=>Number.isFinite(v)&&v>0);
}
function drawLegacy112(){
 if(!state||state.tf!==Number($('tf').value))return;tvLegend403();
 const cv=$('cv'),w=cv.clientWidth,h=cv.clientHeight,d=devicePixelRatio||1;if(!w||!h)return;cv.width=w*d;cv.height=h*d;const c=cv.getContext('2d');c.scale(d,d);
 let all=state.candles.slice();if(state.forming){let [s,o,hi,l,cl,v]=state.forming;if(!all.some(a=>a.s===s))all.push({s,o,h:hi,l,c:cl,v,forming:true})}
 offset=Math.max(0,Math.min(offset,Math.max(0,all.length-10)));let end=all.length-offset,r=all.slice(Math.max(0,end-n),end);if(!r.length){c.fillStyle='#a3afc0';c.fillText('캔들 수집 중',20,30);return}
 let left=5,right=w-73,top=24,bottom=h-63,low=Math.min(...r.map(a=>a.l)),high=Math.max(...r.map(a=>a.h)),ms=state.tf*60000;
 const p=tvCfg403.profile&&!offset?state.terminal20?.profile:null;
 const profileWidth=p?.chart_levels?.length?profileWidth44(right-left):0;
 const plotRight=right-profileWidth,labels=[];
 const sr=!offset&&$('sr132').checked?(state.sr132?.levels||[]):[];
 const xgbPlan=xgbPlan112(!offset);
 let a=mlPlanOnChart(state),showSignals=$('signals').checked,showStructure=$('structure').checked;
 if(!offset&&showSignals&&a){for(let v of [a.lim,a.tp,a.sl])if(v!=null){low=Math.min(low,v);high=Math.max(high,v)}}
 if(!offset&&Number.isFinite(state.price)){low=Math.min(low,state.price);high=Math.max(high,state.price)}
 const cloudLead=offset?0:trendCloudLead();
 let span=Math.max(high-low,1);low-=span*.12;high+=span*.12;
 const y=v=>top+(high-v)/(high-low)*(bottom-top),dx=(plotRight-left)/Math.max(15,r.length+cloudLead);
 const candleRight=plotRight-cloudLead*dx,x=i=>candleRight-(r.length-i-.5)*dx;
 const index=t=>r.findIndex(v=>v.s<=t&&t<v.s+ms),first=r[0].s,last=r[r.length-1].s+ms;
 function xp(t){if(t<=first)return Math.max(left,x(0)-dx/2);if(t>=last)return candleRight;let i=index(t);if(i>=0)return x(i)-dx/2+(t-r[i].s)/ms*dx;let j=r.findIndex(v=>v.s>t);return j<0?candleRight:x(j)-dx/2}
 const visibleIndex=new Map(r.map((bar,i)=>[bar.s,i]));
 const chartX=stamp=>visibleIndex.has(stamp)?x(visibleIndex.get(stamp)):null;
 const navBounds={x:chartX,y,left,right:plotRight,top,bottom};
 paintKnnNavigator(c,navBounds,true);
 c.font='11px system-ui';for(let i=0;i<=5;i++){let v=high-(high-low)*i/5,yy=y(v);c.strokeStyle='#202b3a';c.beginPath();c.moveTo(left,yy);c.lineTo(right,yy);c.stroke();c.fillStyle='#a3afc0';c.fillText(num(v,1),right+3,yy+3)}
 if(r.length<15){c.fillStyle='#a3afc0';c.fillText('캔들 부족 · '+r.length+'개',left+4,top+13)}
 const ov=state.overlays||{};const color=side=>side===1?'#20ad96':'#ef657b';
 c.save();c.beginPath();c.rect(left,top,right-left,bottom-top);c.clip();
 const lastCandle=all.at(-1).s;
 const cloudX=stamp=>visibleIndex.has(stamp)?chartX(stamp):
  !offset&&stamp>lastCandle?x(r.length-1)+(stamp-lastCandle)/ms*dx:null;
 paintTrendCloud(c,[state],state.tf,cloudX,y,plotRight,lastCandle);
 paintExternalHeat(c,[state],state.tf,chartX,y);
 if(profileWidth)paintProfileBars44(c,p,right,top,bottom,profileWidth,y);
 if(showStructure){
   paintZones44(c,ov.zones||[],first,last,low,high,xp,y,left,right,top,bottom,plotRight,labels);
   paintSwings44(c,ov.levels||[],first,last,xp,y,left,right,top,bottom,plotRight,labels,sr);
 }
 let mv=Math.max(...r.map(a=>a.v),1);r.forEach((a,i)=>{let col=color(a.c>=a.o?1:-1);c.strokeStyle=c.fillStyle=col;c.beginPath();c.moveTo(x(i),y(a.h));c.lineTo(x(i),y(a.l));c.stroke();c.fillRect(x(i)-Math.max(1,dx*.3),Math.min(y(a.o),y(a.c)),Math.max(2,dx*.6),Math.max(1,Math.abs(y(a.o)-y(a.c))))});
 if($('whales').checked){let big=[];r.forEach((q,i)=>{if(q.flow_ok===1){for(let [side,v] of [[1,q.lb],[-1,q.ls]])if(v>0)big.push({i,side,v})}});big.sort((a,b)=>b.v-a.v);for(let q of big.slice(0,6)){let xx=x(q.i),yy=Math.max(top+12,Math.min(bottom-12,y(q.side===1?r[q.i].l:r[q.i].h))),rad=Math.min(15,7+Math.log1p(q.v));c.strokeStyle=color(q.side);c.globalAlpha=.8;c.beginPath();c.arc(xx,yy,rad,0,Math.PI*2);c.stroke();c.globalAlpha=1;c.fillStyle=color(q.side);c.font='10px system-ui';let txt=num(q.v,1)+' '+marketCoin;c.fillText(txt,Math.max(left,Math.min(right-c.measureText(txt).width,xx-rad)),Math.max(top+10,yy-rad-3))}} if(showStructure){for(let e of (ov.events||[]).filter(e=>e.s>=first&&e.s<last).slice($('smcMode132').value==='detail'?-7:-2)){let i=index(e.s);if(i<0||e.price<low||e.price>high)continue;let col=e.kind==='SWEEP'?'#f1be75':color(e.side);c.strokeStyle=c.fillStyle=col;c.setLineDash([3,3]);c.beginPath();c.moveTo(xp(e.pivot),y(e.price));c.lineTo(x(i),y(e.price));c.stroke();c.setLineDash([]);c.font='10px system-ui';c.fillText(e.kind,Math.max(left,Math.min(right-42,x(i)-12)),Math.max(top+10,y(e.price)-4))}}
 function line(v,label,col){if(v==null||v<low||v>high)return;c.setLineDash([4,3]);c.strokeStyle=col;c.beginPath();c.moveTo(left,y(v));c.lineTo(right,y(v));c.stroke();c.setLineDash([]);c.fillStyle=col;c.font='11px system-ui';if(label)c.fillText(label+' '+num(v,1),left+4,Math.max(top+11,y(v)-3))}
 for(const z of sr)line(z.price,srLabel132(z),z.side===1?'#efb66d':'#64aaf4');if(!offset)line(state.price,'','#dce5f4');if(!offset&&showSignals&&a){line(a.lim,'ML 지정가','#86a9ff');line(a.tp,'ML 목표가','#27d9b6');line(a.sl,'ML 손절가','#ff667c')}
 for(const [value,label,color] of xgbPlan)line(value,label,color);
 if(profileWidth)paintProfilePoc44(c,p,left,right,top,bottom,profileWidth,y,labels);
 const byStamp=new Map(r.map(bar=>[bar.s,bar]));
 paintKnnNavigator(c,navBounds);
 paintSmcLux(c,{x:chartX,y,left,right:plotRight,top,bottom});
 paintHarmonics(c,{x:chartX,y,left,right:plotRight,top,bottom});
 paintAiFollow(c,navBounds);
 paintStudyVwap(c,[state],state.tf,chartX,y);
 const signalMarks=collectSignalMarks([state],state.tf,byStamp);
 cv.onclick=event=>{
  const px=event.clientX-cv.getBoundingClientRect().left;
  const nearest=r.find((bar,i)=>Math.abs(x(i)-px)<=dx/2);
  showCandleSignals(nearest?.s,signalMarks);
 };
 c.save();c.font='bold 10px system-ui';c.textAlign='center';c.textBaseline='middle';
 for(const mark of compactSignalMarks(signalMarks,chartX,plotRight)){
  const bar=byStamp.get(mark.s),below=mark.side===1;
  const yy=below?Math.min(bottom-6,y(bar.l)+10):Math.max(top+6,y(bar.h)-10);
  c.fillStyle=mark.color;c.beginPath();c.arc(mark.x,yy,2.8,0,Math.PI*2);c.fill();
  if(mark.label)c.fillText(mark.label,mark.x,yy+(below?12:-12));
 }
 c.restore();
 c.restore();if(!offset&&Number.isFinite(state.price)){let yy=y(state.price);c.fillStyle='#1c7669';c.fillRect(right,yy-10,w-right,20);c.fillStyle='#fff';c.font='bold 10px system-ui';c.fillText(num(state.price,1),right+3,yy+4)}let lastLabel=-100;r.forEach((a,i)=>{let col=color(a.c>=a.o?1:-1);c.fillStyle=col;c.globalAlpha=.35;c.fillRect(x(i)-dx*.3,h-23-a.v/mv*25,dx*.6,a.v/mv*25);c.globalAlpha=1;if(i%Math.max(1,Math.floor(r.length/4))===0){c.fillStyle='#a3afc0';c.font='10px system-ui';let label=clock(a.s);let lx=Math.max(left,Math.min(right-c.measureText(label).width,x(i)));if(lx>lastLabel+36){c.fillText(label,lx,h-5);lastLabel=lx}}});
}
function render904(s){let z=s.research904||{}, el=$('research904');if(!el)return;let out=kv('공식 과거 체결',z.archive||'대기');if(z.archive_replay)out+=kv('CSV 과거 독립 재생 후보 / 종료',z.archive_replay.candidates+' / '+z.archive_replay.settled+' · '+pct(z.archive_replay.net));for(let m of z.models||[]){out+=kv(m.mode==='partial'?'부분 수급 연구 (2/4)':'가격 구조 연구',m.train+'회 학습');for(let d of m.obs||[])out+=kv((d.side===1?'LONG':'SHORT')+' · '+d.reason,(d.p==null?'—':pct(d.p))+(m.mode==='partial'&&d.flow_coverage!=null?' · '+d.flow_coverage+'/4봉':''));for(let r of m.stats||[])out+=kv(r.cohort+' 후보 / 종료',r.candidates+' / '+r.settled+' · '+pct(r.net));}for(let q of z.reasons||[])out+=kv('체결 '+q[0],q[1]+'봉');for(let q of (z.quality||[]).slice(0,8))out+=kv(date(q.s)+' · '+q.reason,q.error_ratio==null?'—':(q.error_ratio*100).toFixed(3)+'% · '+q.observed.toFixed(3)+'/'+q.expected.toFixed(3)+' BTC · '+q.book_reason);for(let r of (z.recent||[]).slice(0,8))out+=kv(date(r.s)+' '+r.mode+' '+(r.side===1?'LONG':'SHORT'),r.status+' · '+pct(r.net));el.innerHTML=out;}
function render915(s){let z=s.multi915||{},el=$('multi915');if(!el)return;if(page916==='menu'){const mode=$('mode915');if(!mode.dataset.dirty)mode.value=z.mode||'active';return}el.innerHTML=kv('최근 24시간 연구 후보',z.day)+kv('수급 / 가격 기준 점수',z.threshold+' / '+z.price_threshold)+kv('모의 대기 / 진행',(z.active||[]).filter(q=>q.status==='waiting').length+' / '+(z.active||[]).filter(q=>q.status==='open').length)+kv('상태',z.error||Object.entries(z.detail||{}).map(([k,v])=>k+'분: '+v).join(' / '))+(z.stats||[]).map(r=>kv(r.tf+'분 '+z.strategies[r.strategy]+' · '+r.tier,r.settled+'/'+r.candidates+' · TP '+pct(r.tp_rate)+' · 순수익 '+pct(r.net)+' · Brier '+num(r.brier,4))).join('')+(z.recent||[]).slice(0,12).map(r=>kv(date(r.s)+' '+r.tf+'분 '+(r.side===1?'LONG':'SHORT')+' · '+z.strategies[r.strategy],r.status+' · '+r.score+'점 · '+num(r.lim)+' / '+num(r.tp)+' / '+num(r.sl)+' · '+pct(r.net))).join('');}
$('mode915').onchange=()=>{$('mode915').dataset.dirty='1'};$('save915').onclick=async()=>{let pw=prompt('관리자 비밀번호');if(pw===null)return;try{let r=await fetch('/api/mode915',{method:'POST',headers:{'Content-Type':'application/json',Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+pw)))},body:JSON.stringify({mode:$('mode915').value})});if(!r.ok)throw Error();delete $('mode915').dataset.dirty;refresh()}catch(e){alert('설정 저장 실패')}};
function renderMarketFlow42(z){
 if(!z)return;
 const val=(v,unit='',digits=2)=>Number.isFinite(v)?(v>0?'+':'')+v.toFixed(digits)+unit:'—';
 const rows=(z.frames||[]).map(r=>'<tr><th scope="row">'+r.minutes+'분</th><td>'+val(r.futures_delta,'%')+'</td><td>'+val(r.futures_cvd,' '+marketCoin)+'</td><td>'+val(r.spot_cvd,' '+marketCoin)+'</td><td>'+val(r.spot_delta,'%')+'</td><td>'+val(r.price,'%')+'</td><td>'+val(r.oi,'%')+'</td></tr>').join('');
 const l=z.liquidation||{}, qty=Number.isFinite(l.total)?l.total.toLocaleString(undefined,{maximumFractionDigits:0})+' USDT':'—';
 $('marketFlow42').innerHTML='<small>Bybit __MARKET_SYMBOL__ 선물 · Coinbase __MARKET_COIN__-USD 현물 · 확정 구간</small><div class="v20scroll"><table class="v20table"><thead><tr><th>구간</th><th>선물 델타</th><th>선물 CVD 변화</th><th>현물 CVD 변화</th><th>현물 델타</th><th>가격 변화</th><th>OI 변화</th></tr></thead><tbody>'+rows+'</tbody></table></div>'+kv('선물 프리미엄',val(z.premium,'%'))+kv('1분 청산 관측액 / 직전 20분 평균 대비',qty+' / '+(l.multiple==null?'—':num(l.multiple,2)+'배'))+kv('청산 구간 이후 1분 종가 변화',val(l.reaction,'%'))+'<small>— 자료 부족 또는 검증 대기'+(z.spot_error?' · 현물 연결 재시도 중':'')+'</small>';
}
function renderFinalSignals42(s){
 const signalDirection=x=>x===1?'LONG':x===-1?'SHORT':'대기';
 $('signalPipeline42').innerHTML=[1,3,5].map(tf=>{
  const decision=s.direction42?.[tf],final=s.final_signals42?.[tf];
  const hasFlow=decision?.market?.futures;
  const flow=hasFlow===1?'매수 우세':hasFlow===-1?'매도 우세':hasFlow===0?'중립':'자료 대기';
  return '<div class="ops-pipeline"><b>'+tf+'분</b><span>AI '+signalDirection(decision?.side)+
   '</span><span>수급 '+flow+'</span><strong>최종 '+signalDirection(final?.side)+'</strong></div>'+
   (!final?.side?'<small class="ops-reason">'+esc(final?.reason||'판정 자료 수신 중')+'</small>':'');
 }).join('');
 const rows=Object.entries(s.final_signals42||{}).map(([tf,p])=>{
  if(!p.side)return '';
  const side=p.side===1?'LONG':'SHORT';
  const strategy=s.multi915?.strategies?.[p.strategy]||p.strategy;
  return '<div class="signal"><div class="sighead"><strong class="'+(p.side===1?'pos':'neg')+'">'+side+'</strong><span class="tag">'+tf+'분 · 검증 모의 진입</span></div>'+kv('전략',strategy)+kv('지정가 / 목표가 / 손절가',[p.lim,p.tp,p.sl].map(v=>num(v,2)).join(' / '))+kv('신호 ID',p.id||'—')+candleJumpButton(p.s,tf)+'</div>';
 }).join('');
 const quick=s.quick_direction42;
 const validated=Object.values(s.final_signals42||{}).some(p=>p.side);
 const fallback=!validated&&quick?kv('빠른 방향 · '+(quick===1?'LONG':'SHORT'),'1·3·5분 확정봉 중 두 구간 이상 일치 · 진입 검증 대기'):'';
 const trace=s.signal_trace42||{}, counts=s.fusion1300?.quality?.coverage||{};
 const panel=$('finalSignals42');
 const detailOpen=panel.querySelector('details')?.open;
 const main=fallback+rows+kv('최근 24시간 후보 / 비용 검증 / 최종 알림',[trace.candidates,trace.checked,trace.sent].map(v=>v??'—').join(' / '))+kv('최근 4개 3분봉 검증 수급',(counts['3']??'—')+' / 4');
 const research=s.horizon_research42||{};
 const direction=v=>v===1?'LONG':v===-1?'SHORT':v===0?'중립':'자료 부족';
 const diagnostic=s.flow_trace42||{};
 const labels={verified:'검증 완료',missing_candle:'공식 3분봉 없음',minute_flow:'1분 수급 누락',aggregate_pending:'3분 검증 대기',aggregate_mismatch:'3분 OHLCV 불일치',gap:'체결 공백',funding_unknown:'펀딩 미확인',unfilled:'미체결',waiting:'진입 대기',open:'평가 진행',missing:'기록 없음',session_partial:'부분 연결',anchored_open:'시가 확인',ok:'정상'};
 panel.innerHTML=main+'<details'+(detailOpen?' open':'')+'><summary>3분 수급·후보 상세 진단</summary>'+(diagnostic.frames||[]).map(x=>kv(clock(x.s)+' · '+labels[x.cause],x.minutes.map(m=>labels[m]||m).join(' / '))).join('')+Object.entries(diagnostic.outcomes||{}).map(([k,v])=>kv(labels[k]||k,v+'건')).join('')+'</details>';
 $('horizonResearch42').innerHTML=kv(research.side?'연구 '+direction(research.side):'연구 대기',research.reason||'자료 수신 중')+kv('15분 / 60분 모델',[15,60].map(k=>direction(research.models?.[k])).join(' / '))+kv('1분 / 3분 체결',[1,3].map(k=>direction(research.flow?.[k])).join(' / '));
}
function render(s){
 state=s;
 const connection=$('conn');
 connection.textContent=s.connected?'연결':'연결 대기';
 connection.classList.toggle('pos',s.connected);
 connection.classList.toggle('neg',!s.connected);
 renderPage916(s);
 draw();
}
function mlPlanOnChart(s){
 const t=Date.now();
 return (s.smc_ml?.recent||[]).find(r=>r.tf===s.tf&&r.status==='waiting'&&t<r.s+(4*r.tf+1)*60000);
}
function renderSmcLearning(s){
 const engine=s.smc_ml||{}, labels=s.multi915?.strategies||{};
 const sideLabel=side=>side===1?'LONG':side===-1?'SHORT':'대기';
 if(page916==='signals'){
  const lines=[1,3,5].map(tf=>{
   const frame=engine.frames?.[tf], model=engine.models?.[tf];
   const fresh=s.connected&&Number.isFinite(frame?.s)&&Date.now()<frame.s+(2*tf)*60000;
   const recent=fresh&&frame.side?(engine.recent||[]).find(r=>r.tf===tf&&r.s===frame.s):null;
   const reason=!s.connected?'실시간 연결 대기':fresh?frame.reason:model?.price?.reason||'학습 자료 수집 중';
   const plan=recent?'<small class="ops-reason">'+esc(labels[recent.strategy]||recent.strategy)+' · TP 선도달 '+pct(recent.p)+' ('+recent.calibration_n+'건)</small>'+
    kv('지정가 / 목표가 / 손절가',[recent.lim,recent.tp,recent.sl].map(v=>num(v,2)).join(' / '))+candleJumpButton(recent.s,tf):'';
   return kv(tf+'분 · '+sideLabel(recent?.side),reason)+plan;
  });
  $('smcMLSignals').innerHTML=lines.join('')+(engine.error?'<small>'+esc(engine.error)+'</small>':'');
 }else if(page916==='scan'){
  const summarize=r=>r?r.signals+'건 신호 · '+r.filled+'건 체결 · 평균 '+pct(r.net)+(r.excluded?' · 제외 '+r.excluded+'건':''):'평가 대기';
  const models=[1,3,5].map(tf=>['price','flow'].map(tier=>{
   const model=engine.models?.[tf]?.[tier];
   return '<div class="v20section"><h3>'+tf+'분 · '+(tier==='flow'?'검증 수급':'가격 구조')+'</h3>'+
    kv('상태',model?.reason||'학습 자료 수집 중')+
    kv('학습 / 보정 / 검증 봉',[model?.train,model?.calibration,model?.test].map(n=>n??0).join(' / '))+
    (model?.ml?kv('기계학습',summarize(model.ml))+kv('기존 점수 비교군',summarize(model.baseline)):'')+'</div>';
  }).join('')).join('');
  const rows=(engine.stats||[]).map(r=>kv(r.tf+'분 '+sideLabel(r.side)+' · '+(labels[r.strategy]||r.strategy),
   summarize(r)+(r.filled?' · TP '+pct(r.hits/r.filled)+' · 승률 '+pct(r.wins/r.filled):''))).join('');
  $('smcMLPerformance').innerHTML='<small>동일 후보 · 시간순 검증 · 수수료 차감 후 신호당 평균 · 미체결 0</small>'+models+
   '<h3>실시간 연구 최근 30일</h3>'+(rows||'<small>등록된 연구 신호 없음</small>');
 }
}
function renderPage916(s){
 if(page916==='chart'){
  const active=Object.values(s.final_signals42||{}).filter(x=>x.side).sort((a,b)=>b.created-a.created)[0];
  const focus=s.final_signals42?.[s.tf]||s.final_signals42?.[3];
  const verdict=$('verdict424'), direction=verdict.querySelector('strong');
  const reason=active?active.tf+'분 · '+num(active.lim,1)+' 진입 · TP '+num(active.tp,1)+' · SL '+num(active.sl,1):
   (!s.connected?'Bybit 연결 대기':focus?.reason?.split(' · ')[0]||'판정 자료 대기');
  direction.textContent=active?(active.side===1?'LONG':'SHORT'):'대기';
  direction.className=active?(active.side===1?'pos':'neg'):'';
  verdict.querySelector('small').textContent=reason;
  verdict.title=reason;
  const lastClose=s.candles?.at(-1)?.c;
  const live=Number.isFinite(s.price)&&s.price>0;
  const hasClose=Number.isFinite(lastClose)&&lastClose>0;
  $('price').textContent=num(live?s.price:hasClose?lastClose:null);
  const quoteStatus=$('quotePriceStatus');
  quoteStatus.textContent=live?'최근 체결가':hasClose?'마지막 종가':'가격 수신 대기';
  quoteStatus.hidden=false;
  renderMarketFlow42(s.market_flow42);
  render20(s);
  renderSR132(s);
 }else if(page916==='signals'){
  renderFinalSignals42(s);
 }else if(page916==='scan'){
  renderScan916(s);
 }else if(page916==='menu'){
  $('version').textContent=s.version+' · 독립 SMC 연구';
  render915(s);
 }
 render916(s);
 if(page916==='signals'||page916==='scan')renderSmcLearning(s);
 if(page916==='chart'||page916==='scan')render920(s);
 if(page916==='chart'||page916==='scan'||page916==='menu')render930(s);
}
let opsData=null,opsLoaded=0,opsBusy=false;
const opsNames={matched_bybit:'비교군 · Bybit',matched_external:'비교군 · 외부 확인',matched_liquidity:'비교군 · 대량 체결·호가 추가',bybit_observed:'Bybit 관측',external_live:'외부시장 실시간',confluence:'VWAP·수급 재생',xgb:'XGBoost 반전',breakout:'돌파 안착 재생',absorption:'청산 흡수 재생',confluence_live:'VWAP·수급',breakout_live:'돌파 안착',baseline_study_live:'동시 기존 최종 판정'};
let opsMode='live';
for(const button of $('opsModes').querySelectorAll('button')){
 button.addEventListener('click',()=>{
  opsMode=button.dataset.opsMode;
  for(const b of $('opsModes').querySelectorAll('button'))b.setAttribute('aria-pressed',String(b===button));
  renderOps();
 });
}
for(const tf of [1,3,5]){
 opsNames['direction_reference_'+tf]=tf+'분 기존 방향';
 opsNames['direction_challenger_'+tf]=tf+'분 개선 연구';
}
Object.assign(opsNames,{xgb_path_population:'검증 가능한 반전 후보',xgb_path_reference:'기존 XGBoost',xgb_path_challenger:'TP 선도달 XGBoost'});
Object.assign(opsNames,{
 confluence_trend:'VWAP·수급 · 추세 지속',confluence_cross:'VWAP·수급 · 횡보 중 회복',
 breakout_flow_aligned:'돌파 안착 · 매도 우세',breakout_flow_opposite:'돌파 안착 · 매수 우세',
 breakout_flow_neutral:'돌파 안착 · 중립',breakout_flow_missing:'돌파 안착 · 검증 수급 없음',
 matched_external:'외부 확인 통과',matched_external_rejected:'외부 확인 탈락',
 matched_liquidity:'대량 체결·호가 통과',matched_liquidity_rejected:'대량 체결·호가 탈락'
});
const opsStatus={tp:'TP1 먼저',sl:'SL 먼저',timeout:'시간 종료',ambiguous:'동봉 순서 미확정',gap:'자료 누락',pending:'평가 대기',waiting:'진입 대기',open:'체결 진행',TP:'TP',SL:'SL',unfilled:'미체결'};
const opsAlert={pending:'전송 대기',sent:'서버 전송 성공',failed:'전송 실패',expired:'만료'};
function renderOps(){
 if(!opsData)return;
 const d=opsData;
 renderBybitScoreBoard(d.bybit_auto);renderRfPlus();renderHarmonicStats();renderSmcStats();
 const audit=d.level_audit||{}, metricLabels={reach:'도달',bounce:'도달 후 반등',breakout:'도달 후 돌파'};
 $('levelAudit424').innerHTML='<small>실제 기록 시점 이후 첫 완전한 3분봉부터 검증합니다.</small>'+
  Object.entries(audit.metrics||{}).map(([key,m])=>kv(metricLabels[key]+' · '+m.n+'건',
   '예측 평균 '+pct(m.average)+' · 관측 '+pct(m.observed)+' · Brier '+num(m.brier,3))).join('')+
  kv('평가 대기 / 자료 공백 / 순서 불명',[audit.pending,audit.missing,audit.ambiguous].map(n=>n??0).join(' / '));
 const fp=d.footprint||{};
 const fpRows=(fp.levels||[]).map(level=>'<tr><th scope="row">'+num(level.price,1)+'</th><td>'+num(level.buy,0)+
  '</td><td>'+num(level.sell,0)+'</td><td>'+num(level.buy-level.sell,0)+'</td></tr>').join('');
 $('footprint424').innerHTML=kv('검증 1분봉',(fp.verified??0)+' / '+(fp.minutes||3))+
  (fp.end?kv('구간 종료',date(fp.end)):'')+
  (fpRows?kv('전체 델타',num(fp.delta,0)+' USDT')+'<div class="scroll"><table><thead><tr><th>가격대</th><th>매수 USDT</th><th>매도 USDT</th><th>델타</th></tr></thead><tbody>'+fpRows+'</tbody></table></div>':
   '<small>연속 3분 실측 체결이 확인되면 표시합니다.</small>');
 const routes={base:'시가 · TP 0.30% / SL 0.30%',reward:'시가 · TP 0.40% / SL 0.20%',
  limit:'0.10% 되돌림 지정가 · TP/SL 0.30%'};
 $('routeAudit424').innerHTML='<small>동일 실시간 후보 · 수수료 0 · 지정가는 이후 첫 3분 동안 평가</small>'+
  (d.entry_trials||[]).map(r=>kv((opsNames[r.engine]||r.engine)+' · '+routes[r.route],
   '평가 '+r.evaluated+'/'+r.candidates+' · 미체결 '+r.unfilled+' · 평균 '+pct(r.mean)+' · 최대 낙폭 '+pct(r.drawdown))).join('');
 renderBonusTrial(d.bonus_trial);
 const groups=['confluence','breakout','absorption'];
 const rows=groups.map(name=>[1,-1].map(side=>{
  const row=d.board.find(r=>r.engine===name&&r.side===side);
  return '<tr><th scope="row">'+esc(opsNames[name])+'</th><td>'+(side===1?'LONG':'SHORT')+
   '</td><td>'+(row?row.evaluated+'/'+row.candidates:'0/0')+'</td><td>'+
   (row?.evaluated?pct(row.tp/row.evaluated):'—')+'</td><td>'+pct(row?.mean)+
   '</td><td>'+(row?.loss_streak??'—')+'</td></tr>';
 }).join('')).join('');
 const outcomeTable=items=>'<div class="scroll"><table><thead><tr><th>판정</th><th>평가/후보</th><th>TP1</th><th>손절률</th><th>평균 손익</th></tr></thead><tbody>'+items.map(([name,side])=>{
  const r=d.board.find(row=>row.engine===name&&row.side===side);
  return '<tr><th scope="row">'+opsNames[name]+' '+(side===1?'LONG':'SHORT')+'</th><td>'+
   (r?r.evaluated+'/'+r.candidates:'0/0')+'</td><td>'+(r?.evaluated?pct(r.tp/r.evaluated):'—')+
   '</td><td>'+(r?.evaluated?pct(r.sl/r.evaluated):'—')+'</td><td>'+pct(r?.mean)+'</td></tr>';
 }).join('')+'</tbody></table></div>';
 const live=[['confluence_live',1],['breakout_live',-1],['baseline_study_live',1],['baseline_study_live',-1],
  ['external_live',1],['external_live',-1]];
 const subtypes=[['confluence_trend',1],['confluence_cross',1],
  ...['aligned','opposite','neutral','missing'].map(k=>['breakout_flow_'+k,-1])];
 const filters=['matched_bybit','matched_external','matched_external_rejected','matched_liquidity','matched_liquidity_rejected'];
 const comparison=[1,-1].flatMap(side=>filters.map(name=>[name,side]));
 const vetoCount=name=>d.board.filter(r=>r.engine==='matched_veto_'+name).reduce((n,r)=>n+r.candidates,0);
 const detailOpen=[...$('opsBoard').querySelectorAll('details')].map(el=>el.open);
 const trials=[1,3,5].flatMap(tf=>[1,-1].flatMap(side=>['reference','challenger'].map(k=>['direction_'+k+'_'+tf,side])));
 const xgbTrials=[1,-1].flatMap(side=>['xgb_path_population','xgb_path_reference','xgb_path_challenger'].map(name=>[name,side]));
 const gateNames={connection:'연결',candles:'확정봉',models:'AI 판정',flow:'체결',entry:'진입 조건',final:'최종 확정'};
 const gates=(d.direction_gates||[]).map(row=>kv(row.tf+'분 · '+row.n+'회',
  Object.entries(row.counts).map(([k,v])=>(gateNames[k]||k)+' '+v+'회').join(' · ')||'관측 대기')).join('');
 const past='<div class="scroll"><table><thead><tr><th>지표</th><th>방향</th><th>평가/후보</th><th>TP1</th><th>평균 손익</th><th>연속 손실</th></tr></thead><tbody>'+rows+'</tbody></table></div>';
 $('opsBoard').innerHTML=opsMode==='history'?past:'<h3>실시간 모의 검증 · 3분</h3>'+outcomeTable(live)+
  '<small>후보가 관측된 시각부터 평가합니다. 동시 기존 최종 판정은 같은 시각에 활성 후보가 있었던 경우만 집계합니다.</small>'+
  '<details'+(detailOpen[0]?' open':'')+'><summary>VWAP·돌파 안착 유형별 성과</summary>'+outcomeTable(subtypes)+
  '<small>유형별 표본은 업데이트 이후 관측분부터 집계합니다.</small></details>'+
  '<details'+(detailOpen[1]===false?'':' open')+'><summary>외부시장 필터 통과·탈락 비교</summary>'+outcomeTable(comparison)+
  '<small>외부 체결이 관측된 Bybit 후보를 비교합니다. 대량 체결·호가는 외부 확인을 통과한 후보에 적용하고, 반대 압력이 확인되면 제외합니다.</small>'+
  kv('업데이트 후 차단 사유 · 중복 집계','대량 체결 '+vetoCount('large')+'건 · 호가벽 '+vetoCount('wall')+'건')+'</details>'+
  '<small>결측·동봉 순서 미확정은 성과 분모에서 제외합니다.</small>';
 const causeLabels={price_missing:'가격봉 누락',oi_missing:'OI 미수신',pending:'체결 검증 기록 없음',
  session_partial:'구독 구간 불완전',aggregate_unverified:'분봉 집계 검증 미완료',
  unverified:'체결 미검증',missing:'체결 또는 기준봉 누락',volume_mismatch:'거래량 불일치',
  overflow:'체결 저장 한도 초과'};
 const recovery=state?.gaps922?.price_recovery||{};
 const recoveryLabels={ready:'연속봉 확보',collecting:'저장봉 확보 중',pending:'누락 복구 대기',retry:'REST 재시도 대기'};
 $('opsRecovery').innerHTML=Object.entries(recovery).map(([tf,x])=>{
  const gaps=state?.gaps922?.frames?.[tf]?.missing_times||[];
  return kv(tf+'분 확정봉',[recoveryLabels[x.state],gaps.length?'누락 봉 '+gaps.slice(-2).map(date).join(' / '):'',
   x.last_repair?'최근 '+x.last_repair.count+'봉 복구 '+date(x.last_repair.at):'',
   x.retry_at?'다음 시도 '+date(x.retry_at):'',x.issue].filter(Boolean).join(' · '));
 }).join('')+
  d.coverage.map(r=>kv(r.tf+'분 · 최근 '+r.total+'봉',
  '가격 '+r.price+' · 검증 체결 '+r.trades+' · OI '+r.oi)+(r.gaps.length?kv('가격 공백',r.gaps.map(date).join(' / ')):'')+
  (Object.keys(r.causes||{}).length?kv('관측 원인 · 중복 집계',Object.entries(r.causes).map(([k,n])=>(causeLabels[k]||(k.startsWith('ohlc_')?'OHLC 불일치':k))+' '+n+'봉').join(' · ')):'')).join('')+
  kv('수집 상태',state?.rest_error||'가격은 거래소 확정봉, 체결·OI는 확인된 실측 자료로 복구')+
  Object.entries(state?.gaps922?.rest_hosts||{}).map(([host,status])=>kv(host,status)).join('')+
  kv('공식 REST 복구 · 이번 실행',(state?.gaps922?.rest_recovered??0)+'봉')+
  kv('실측 체결 대조 복구 · 이번 실행',(state?.tape1213?.counts?.price_recovered??0)+'봉');
 renderOpsTrace();
}
function renderBybitScoreBoard(p){
 if(!p)return;
 const box=$('bybitScoreBoard'),open=box.querySelector('details')?.open;
 const eligible=p.board.filter(r=>r.eligible).length;
 const rows=p.board.map(r=>'<tr><th scope="row">'+esc(r.label)+'</th><td>'+esc(r.tf+'분 '+(r.side===1?'LONG':'SHORT'))+
  '</td><td>'+r.evaluated+'/'+r.signals+'</td><td>'+pct(r.mean)+'</td><td>'+pct(r.recent)+'</td><td>'+
  esc(r.eligible?'통과':r.reason)+'</td></tr>').join('');
 box.innerHTML='<h3>Bybit 성과 선별 모의 자동매매</h3>'+kv('통과 조합',eligible+'개')+
  kv('현재 상태',p.reason)+'<small>최근 7일 실시간 후보 · 겹치는 평가 제외 · 최소 '+p.minimum+
  '건 · 수수료 차감 전체 및 최근 '+p.recent_count+'건 평균 양수</small>'+
  '<details'+(open?' open':'')+'><summary>전략·시간봉·방향별 진입 기준</summary>'+
  (rows?'<div class="scroll"><table><thead><tr><th>전략</th><th>시간봉·방향</th><th>평가/신호</th><th>평균</th><th>최근 평균</th><th>상태</th></tr></thead><tbody>'+rows+'</tbody></table></div>':'<small>실시간 후보 수집 대기</small>')+'</details>';
}
function renderBonusTrial(d){
 if(!d)return;
 const names={baseline:'기존 점수',boosted:'XGBoost 가점',bonus_only:'가점으로 추가'};
 const a=d.groups.baseline,b=d.groups.boosted;
 const groups=Object.entries(d.groups).map(([id,r])=>'<tr><th scope="row">'+names[id]+'</th><td>'+r.signals+
  '</td><td>'+r.last24h+'</td><td>'+r.trades+'</td><td>'+pct(r.mean)+'</td><td>'+
  [r.pending,r.unfilled,r.excluded].join(' / ')+'</td></tr>').join('');
 const frames=d.frames.map(r=>kv(r.tf+'분 '+(r.side===1?'LONG':'SHORT'),
  '신호 '+r.groups.baseline.signals+' → '+r.groups.boosted.signals+
  ' · 거래당 '+pct(r.groups.baseline.mean)+' → '+pct(r.groups.boosted.mean))).join('');
 const note='OB·FVG 재접촉과 검증 대량 체결 흡수 동시 충족 · 동일 봉 XGBoost 방향 일치 시 +'+d.bonus+'점';
 const cost='Bybit 검증 체결로 모의평가 · Toobit VIP0 메이커 0.02%, 테이커 0.08% · 수수료 페이백 60% 가정';
 $('xgbBonusBoard').innerHTML='<small>'+esc(note)+'</small>'+
  kv('최근 24시간 신호',a.last24h+' → '+b.last24h+'건')+
  kv('구역·흡수 후보 중 XGBoost 확인',d.available+' / '+d.candidates+'건')+
  kv('최근 7일 신호 증가 / 거래당 평균 차이','+'+d.extra+'건 / '+(d.mean_delta==null?'평가 표본 대기':pct(d.mean_delta)))+
  '<div class="scroll"><table><thead><tr><th>방식</th><th>7일 신호</th><th>24시간</th><th>평가 거래</th><th>수수료 차감 평균</th><th>대기 / 미체결 / 제외</th></tr></thead><tbody>'+groups+'</tbody></table></div>'+
  '<small>'+esc(cost)+' · 포지션 금액 기준 · 펀딩·슬리피지 별도</small>'+
  '<details><summary>시간봉·방향별 비교</summary>'+frames+'</details>';
}
function renderOpsTrace(){
 if(!opsData)return;
 const d=opsData, query=$('opsSearch').value.trim().toLowerCase();
 const matches=r=>!query||r.id.toLowerCase().includes(query);
 const second=t=>t==null?'—':new Date(t).toLocaleTimeString('ko-KR',{timeZone:'Asia/Seoul',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false});
 const tag=r=>{
  const delivery=d.delivery?.[r.id], close=r.s+(r.tf||3)*60000;
  return kv('텔레그램',opsAlert[d.alerts[r.id]]||'대조 기록 없음')+
   (delivery?kv('알림 등록 / 서버 전송 확인',second(delivery.queued)+' / '+second(delivery.ack))+
    (delivery.ack!=null?kv('봉 마감 → 텔레그램 API 성공',num((delivery.ack-close)/1000,2)+'초'):''):'');
 };
 const candle=r=>kv('신호 봉 시작',date(r.s))+
  (r.candle?kv('시가 / 고가 / 저가 / 종가',r.candle.map(v=>num(v)).join(' / ')):'');
 const research=d.trace.filter(matches).map(r=>{
  const o=r.outcome;
  return '<details><summary>'+esc(date(r.at)+' · '+(opsNames[r.subtype||r.groups[0]]||r.groups[0])+' · '+(r.side===1?'LONG':'SHORT'))+
  '</summary>'+candle(r)+kv('신호 ID',r.id)+tag(r)+kv('공통 모의평가',opsStatus[o.status]||o.status)+
  (r.external_reason?kv('외부 비교',r.venue_count+'개 거래소 · '+r.external_reason)+kv('대량 체결·호가 비교',r.liquidity_reason):'')+
  (r.micro?kv('대량 체결 / 호가벽',[r.micro.large,r.micro.wall].map(v=>v===1?'매수 우세':v===-1?'매도 우세':v===0?'중립':'자료 없음').join(' / ')):'')+
  (r.baseline_side!=null?kv('동시 기존 최종 판정',r.baseline_side===1?'LONG':r.baseline_side===-1?'SHORT':'대기'):'')+
  (r.score!=null?kv('선도달 모델 점수',num(r.score,3)+' · 보정 확률 '+(r.p==null?'검증 표본 부족':pct(r.p))):'')+
  kv('진입 / TP1 / SL',[o.entry,o.tp,o.sl].map(v=>num(v)).join(' / '))+
  (o.start?kv('진입 시각',date(o.start)):'')+(o.end?kv('확인 봉 마감 / 가격',date(o.end)+' · '+num(o.exit)):'')+
  kv('거래당 손익',pct(o.gross))+candleJumpButton(r.s,r.tf||3)+'</details>';
 }).join('');
 const paper=d.paper.filter(matches).map(r=>'<details><summary>'+esc(r.tf+'분 · '+date(r.s)+' · '+(r.side===1?'LONG':'SHORT')+' · '+(r.qualified?'검증 후보':'연구 후보'))+
  '</summary>'+candle(r)+kv('신호 ID',r.id)+tag(r)+kv('검증 체결 결과',opsStatus[r.vstatus]||r.vstatus)+kv('계획 / TP / SL',[r.lim,r.tp,r.sl].map(v=>num(v)).join(' / '))+
  kv('모의 체결',r.vfill?date(r.vfill)+' · '+num(r.ventry):'—')+kv('모의 종료',r.vclosed?date(r.vclosed)+' · '+num(r.vexit):'—')+
  candleJumpButton(r.s,r.tf)+'</details>').join('');
 $('opsTrace').innerHTML=(paper?'<h3>검증 모의 주문</h3>'+paper:'')+(research?'<h3>지표 공통 평가</h3>'+research:'')||'<p class="empty">조건에 맞는 신호 기록이 없습니다.</p>';
}
$('opsSearch').addEventListener('input',renderOpsTrace);
function candleJumpButton(stamp,tf){
 return Number.isSafeInteger(stamp)?'<button type="button" class="linkbtn" data-jump="'+stamp+'" data-jump-tf="'+Number(tf)+'">차트 봉 보기 ›</button>':'';
}
let requestedJump50=0;
async function openCandle50(stamp,tf,{start=stamp,label='신호 봉'}={}){
 const step=tf*60000,request=++requestedJump50;
 if(![1,3,5,15,60,240].includes(tf)||!Number.isSafeInteger(stamp)||stamp<=0||stamp%step||
    !Number.isSafeInteger(start)||start<=0||start%step||start>stamp)return;
 const status=$('chartJumpStatus50');
 status.hidden=false;status.textContent=label+' 불러오는 중';
 $('tf').value=String(tf);offset=0;
 for(const b of document.querySelectorAll('[data-tf]'))b.setAttribute('aria-pressed',String(Number(b.dataset.tf)===tf));
 go916('chart');
 try{
  if(state?.tf!==tf)await refresh();
  if(request!==requestedJump50||$('page-chart').hidden||Number($('tf').value)!==tf)return;
   if(state?.tf!==tf)throw Error('연결');
   if(!tv112.chart){
    if(start===stamp)throw Error('연결');
    const bars=state.candles,index=bars.findIndex(bar=>bar.s===stamp),first=bars.findIndex(bar=>bar.s===start);
    if(first<0||index<first)throw Error('미수신');
    const tail=bars.length+Number(Boolean(state.forming&&state.forming[0]>bars.at(-1)?.s));
    const end=Math.min(tail,index+7);
    offset=tail-end;
    n=Math.min(350,Math.max(20,end-first+5));
    drawLegacy112();
    status.textContent=tf+'분 '+label+' · '+date(stamp)+' KST';
    $('chart').scrollIntoView({block:'nearest'});
    return;
   }
  let index=tv112.current.findIndex(bar=>bar.time===stamp/1000);
   if(index<0||!tv112.rows.has(start)){
   const before=Math.min(stamp+25*step,Math.floor(Date.now()/step)*step);
   const response=await fetch('/api/chart-history?tf='+tf+'&before='+before,{cache:'no-store'});
   if(!response.ok)throw Error('과거봉');
   const chunk=await response.json();
   if(request!==requestedJump50||$('page-chart').hidden||tv112.tf!==tf)return;
   if(!(chunk.candles||[]).some(row=>row.s===stamp))throw Error('미수신');
   for(const row of chunk.candles)if(!tv112.rows.has(row.s))tv112.rows.set(row.s,row);
   tv112.history.push(chunk);
   tvDraw112();
   index=tv112.current.findIndex(bar=>bar.time===stamp/1000);
  }
  if(index<0)throw Error('미수신');
   const first=tv112.current.findIndex(bar=>bar.time===start/1000);
   if(first<0)throw Error('미수신');
   tv112.chart.timeScale().setVisibleLogicalRange(start===stamp
    ? {from:Math.max(0,index-18),to:index+18}
    : {from:Math.max(0,first-5),to:index+8});
   if(start===stamp)showCandleSignals(stamp,tv112.signalMarks||[]);
   status.textContent=tf+'분 '+label+' · '+date(stamp)+' KST';
  $('chart').scrollIntoView({block:'nearest'});
 }catch(_){if(request===requestedJump50)status.textContent=label+'을 확인할 수 없습니다.'}
}
for(const id of ['opsTrace','finalSignals42']){
 $(id).addEventListener('click',event=>{
  const button=event.target.closest('button[data-jump]');
  if(button)openCandle50(Number(button.dataset.jump),Number(button.dataset.jumpTf));
 });
}
$('harmonicDetectorPanel').addEventListener('smartmoney-harmonic-jump',event=>{
 const {start,end,tf}=event.detail;
 if($('harmonicDetector').checked&&tf===Number($('tf').value))
  openCandle50(end,tf,{start,label:'하모닉 패턴'});
});
async function refreshOperations(){
 if(opsBusy||Date.now()-opsLoaded<30000)return;
 opsBusy=true;
 try{
  const response=await fetch('/api/operations',{cache:'no-store'});
  if(!response.ok)throw Error();
  opsData=await response.json();opsLoaded=Date.now();
  const opened=new Set([...$('opsTrace').querySelectorAll('details[open] summary')].map(el=>el.textContent));
  renderOps();
  for(const row of $('opsTrace').querySelectorAll('details'))row.open=opened.has(row.querySelector('summary').textContent);
 }catch(_){if(!opsData)$('opsBoard').textContent='운영 자료 수신 지연 · 재시도 중'}
 finally{opsBusy=false}
}
function renderScan916(s){
 refreshOperations();
 render20(s);render13(s);render1220(s);render1200(s);render111(s);
 render1100(s);render1000(s);render940(s);render915(s);render904(s);
 const z=s.research903||{},obs=z.obs||[];
 $('research903').innerHTML=kv('확정 가격봉',z.price_n+' / 40 이상')+kv('최근 정상 체결봉',z.flow_n+' / 4')+kv('최근 정상 호가봉',z.book_n+' / 4')+kv('최근 분석',z.last_scan==null?'대기':date(z.last_scan))+kv('연구 AI 학습',z.train+'회')+kv('과거 검증 체결봉 보유',z.legacy_total)+kv('과거 검증 체결봉 복구 (이번 시작)',z.imported)+kv('확정봉 합성 (이번 시작)',z.aggregated)+kv('REST 다음 요청 가능',z.rest_retry>Date.now()?date(z.rest_retry):'가능')+kv('복구 오류',z.error||'없음')+obs.map(q=>kv(q.side===1?'LONG 점수':'SHORT 점수',q.score==null?q.reason:q.score+' / '+q.known+' 관측 ('+q.total+' 전체)')+kv('스윕 / 구조', (q.sweep?date(q.sweep):'없음')+' / '+(q.broken?'확인':'대기'))+kv('흡수 / 수급 동의', (q.absorption==null?'미측정':q.absorption?'확인':'미충족')+' / '+(q.aligned??'—')+'개')+kv('CVD / 대량 / 호가',pct(q.cvd)+' / '+pct(q.large)+' / '+pct(q.book))+kv('목표 / 무효화',num(q.tp)+' / '+num(q.sl))+kv('연구 AI TP 추정',pct(q.p))+kv('연구 상태',q.reason)).join('')+(z.stats||[]).map(q=>kv(q.cohort==='historical'?'과거 연구 (학습용)':'실시간 연구 (비교용)',q.settled+' / '+q.candidates+' 종료 · TP '+pct(q.tp)+' · 순수익 '+pct(q.net))+kv('Brier 연구 / 기준',num(q.brier,4)+' / '+num(q.baseline,4))).join('');
 $('data').innerHTML=Object.entries(s.frames).map(([k,v])=>kv(k+'분 연속봉',v.n+' / '+(v.structure?.trend===1?'상승':v.structure?.trend===-1?'하락':'혼조/대기'))).join('')+kv('이전 확정 가격봉 복구',s.imported_prices+'개'+(s.import_error?' · '+s.import_error:''))+kv('정상 실제 체결봉',s.flow_count)+kv('정상 호가봉',s.book_count)+kv('REST',s.rest_error||'오류 없음')+kv('WS',s.error||'오류 없음')+kv('텔레그램',s.telegram?'활성':'비활성')+kv('알림 전송',JSON.stringify(s.notifications))+kv('볼륨',s.storage?'마운트 확인':'확인 필요');
 $('blocks').innerHTML=s.blocks.map(x=>kv(x[0],x[1])).join('')||'대기';
}
// TradingView Lightweight Charts v5 adapter. Existing canvas remains an offline fallback.
const tv112={chart:null,series:null,volume:null,markers:null,primitive:null,tf:null,rows:new Map(),history:[],current:[],rangeLoading:false,done:false,lines:[],lineKey:'',xgbLines:[],xgbLineKey:'',dataKey:'',generation:0,restore:null,hover:false,disabled:false,markKey:'',prevVol:[]};
const tvColor=s=>s===1?'#27d9b6':'#ff667c';
const tvClockFmt=new Intl.DateTimeFormat('ko-KR',{timeZone:'Asia/Seoul',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});const tvClock=t=>tvClockFmt.format(new Date(t*1000));
const tvDateFmt=new Intl.DateTimeFormat('ko-KR',{timeZone:'Asia/Seoul',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});const tvDate=t=>tvDateFmt.format(new Date(t*1000));const tvDayFmt=new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Seoul',month:'2-digit',day:'2-digit'});const tvYearFmt=new Intl.DateTimeFormat('en',{timeZone:'Asia/Seoul',year:'numeric'});
function tvStatus(t){$('tvStatus112').textContent=t}

const tvCfg403={mode:'cursor',draft:null,volume:true,grid:true,log:false,auto:true,profile:true,drawings:{}};
try{tvCfg403.profile=localStorage.getItem('smc.chart.profile44')!=='off'}catch(_){}
$('tvProfile44').setAttribute('aria-pressed',String(tvCfg403.profile));
try{const saved=JSON.parse(localStorage.getItem(marketDrawKey)||'{}');for(const tf of [1,3,5,15,60,240])if(Array.isArray(saved[tf]))tvCfg403.drawings[tf]=saved[tf].filter(d=>['trend','hline','measure'].includes(d.kind)&&Number.isFinite(d.a?.t)&&Number.isFinite(d.a?.p)&&d.a.p>0&&(d.kind==='hline'||(Number.isFinite(d.b?.t)&&Number.isFinite(d.b?.p)&&d.b.p>0))).slice(-50)}catch(_){}
const tvButtons403={cursor:'tvCursor403',trend:'tvTrend403',hline:'tvHline403',measure:'tvMeasure403'};
function tvCount403(){return Math.max(22,Math.min(80,Math.floor(($('tvPlot403').clientWidth-68)/7)))}
function tvFitLatest403(scale,len){
 if(!len)return;
 const lead=trendCloudLead();
 scale.setVisibleLogicalRange({from:Math.max(0,len-tvCount403()),to:len+(lead||4)});
 if(!lead)scale.applyOptions({rightOffsetPixels:tvCfg403.profile?78:36});
}
function tvFollowLatest403(scale){
 const lead=trendCloudLead(), range=scale.getVisibleLogicalRange();
 if(!lead||!range){scale.scrollToRealTime();return}
 const span=range.to-range.from, to=tv112.current.length-1+Math.min(lead+1,span*.48);
 scale.setVisibleLogicalRange({from:to-span,to});
}
function tvDrawings403(){const tf=tv112.tf||Number($('tf').value);return tvCfg403.drawings[tf]||(tvCfg403.drawings[tf]=[])}
function tvSave403(){try{localStorage.setItem(marketDrawKey,JSON.stringify(tvCfg403.drawings))}catch(_){}tv112.primitive?.requestUpdate?.()}
function tvTool403(m){tvCfg403.mode=m;tvCfg403.draft=null;for(const [k,id] of Object.entries(tvButtons403))$(id).setAttribute('aria-pressed',String(m===k));const hint=$('tvHint403');hint.hidden=m==='cursor';hint.textContent=m==='hline'?'차트에서 수평선 가격을 누르세요':m==='trend'?'추세선 시작점을 누르세요':m==='measure'?'측정 시작점을 누르세요':'';if(tv112.chart)tv112.chart.applyOptions({handleScroll:{pressedMouseMove:m==='cursor',horzTouchDrag:m==='cursor',vertTouchDrag:m==='cursor'}});tv112.primitive?.requestUpdate?.()}
function tvClick403(e){let m=tvCfg403.mode;if(m==='cursor'){showCandleSignals(Number(e.time)*1000,tv112.signalMarks||[]);return}if(!e.point||!Number.isFinite(e.time))return;let p=tv112.series.coordinateToPrice(e.point.y);if(!Number.isFinite(p)||p<=0)return;const a={t:e.time*1000,p};if(m==='hline'){tvDrawings403().push({kind:m,a})}else if(!tvCfg403.draft){tvCfg403.draft=a;$('tvHint403').textContent='끝점을 누르세요';tv112.primitive?.requestUpdate?.();return}else{tvDrawings403().push({kind:m,a:tvCfg403.draft,b:a})}while(tvDrawings403().length>50)tvDrawings403().shift();tvSave403();tvTool403('cursor')}
function tvPaintDraw403(c,w,h,xx,yy){const list=tvDrawings403();c.save();c.lineWidth=1.5;c.font='11px system-ui';for(const d of list){let x=xx(d.a.t),y=yy(d.a.p);if(y==null)continue;c.strokeStyle=d.kind==='measure'?'#90b4ff':'#e0b75f';c.fillStyle=c.strokeStyle;c.setLineDash(d.kind==='hline'?[4,3]:[]);if(d.kind==='hline'){c.beginPath();c.moveTo(0,y);c.lineTo(w,y);c.stroke();c.fillText(num(d.a.p,1),5,y-5);continue}let xe=xx(d.b.t),ye=yy(d.b.p);if(x==null||xe==null||ye==null)continue;c.beginPath();c.moveTo(x,y);c.lineTo(xe,ye);c.stroke();for(const [px,py] of [[x,y],[xe,ye]]){c.beginPath();c.arc(px,py,3,0,Math.PI*2);c.fill()}if(d.kind==='measure'){let diff=d.b.p-d.a.p,txt=(diff>=0?'+':'')+num(diff,1)+' ('+num(diff/d.a.p*100,2)+'%) · '+Math.round(Math.abs(d.b.t-d.a.t)/60000)+'m';let tx=Math.max(3,Math.min(w-c.measureText(txt).width-6,(x+xe)/2)),ty=Math.max(14,Math.min(h-5,(y+ye)/2));c.fillStyle='#202d48';c.fillRect(tx-2,ty-12,c.measureText(txt).width+4,16);c.fillStyle='#d4e1ff';c.fillText(txt,tx,ty)}}if(tvCfg403.draft){let x=xx(tvCfg403.draft.t),y=yy(tvCfg403.draft.p);if(x!=null&&y!=null){c.fillStyle='#90b4ff';c.beginPath();c.arc(x,y,4,0,Math.PI*2);c.fill()}}c.restore()}
function tvLegend403(r){if(!state)return;let tf=state.tf; $('tvTf403').textContent=tf>=60?(tf/60)+'H':tf+'m';if(!r&&!tv112.hover){if(state.forming){let [s,o,h,l,c,v]=state.forming;r={s,o,h,l,c,v,forming:true}}if(!r)r=state.candles?.at(-1)}if(!r){$('tvOH403').textContent='O — H — L — C —';return}let cl=r.c>=r.o?'pos':'neg';$('tvOH403').innerHTML=['o','h','l','c'].map(k=>'<span>'+k.toUpperCase()+' <b class="'+cl+'">'+num(r[k],1)+'</b></span>').join('')+'<span class="'+cl+'">'+(r.c>=r.o?'+':'')+num((r.c/r.o-1)*100,2)+'%</span>';}
function tvTimer403(){if(!state?.connected||!state.forming){$('tvTimer403').textContent=state?.connected?'진행봉 수신 대기':'KST · 확정봉';return}let sec=Math.ceil((state.forming[0]+state.tf*60000-Date.now())/1000);if(sec<=0||sec>state.tf*60){$('tvTimer403').textContent='봉 갱신 대기';return}let pad=n=>String(n).padStart(2,'0');$('tvTimer403').textContent=(sec>=3600?pad(Math.floor(sec/3600))+':':'')+pad(Math.floor(sec/60)%60)+':'+pad(sec%60)}
function tvLiveLine403(){let q=tv112;if(!Number.isFinite(state.price)){if(q.liveLine403){q.series.removePriceLine(q.liveLine403);q.liveLine403=null}return}let r=state.forming,up=r?state.price>=r[1]:state.price>=(state.candles?.at(-1)?.o??state.price);let opt={price:state.price,title:'',color:up?'#089981':'#f23645',lineWidth:1,lineStyle:window.LightweightCharts.LineStyle.Dotted,axisLabelVisible:true};if(q.liveLine403)q.liveLine403.applyOptions(opt);else q.liveLine403=q.series.createPriceLine(opt)}
function tvApply403(){let q=tv112;if(!q.chart)return;let L=window.LightweightCharts; q.volume.applyOptions({visible:tvCfg403.volume});q.chart.applyOptions({grid:{vertLines:{visible:tvCfg403.grid},horzLines:{visible:tvCfg403.grid}},rightPriceScale:{autoScale:tvCfg403.auto,mode:tvCfg403.log?L.PriceScaleMode.Logarithmic:L.PriceScaleMode.Normal,scaleMargins:{top:.10,bottom:tvCfg403.volume?.20:.08}}});for(const [k,id] of [['volume','tvVol403'],['grid','tvGrid403'],['auto','tvAuto403'],['log','tvLog403']])$(id).setAttribute('aria-pressed',String(tvCfg403[k]));}
function tvFull403(full){$('chart').classList.toggle('full',full);document.body.classList.toggle('tvFull403',full);$('full').textContent=full?'×':'⛶';$('full').setAttribute('aria-label',full?'전체화면 닫기':'전체화면');if(full&&$('indicatorPanel').open)$('indicatorPanel').close();requestAnimationFrame(draw)}
for(const [mode,id] of Object.entries(tvButtons403))$(id).onclick=()=>{if(tv112.chart)tvTool403(mode);else if(mode!=='cursor')tvStatus('그리기 도구는 공식 차트 연결 후 사용 가능')};$('tvUndo403').onclick=()=>{tvDrawings403().pop();tvSave403();tvTool403('cursor')};$('tvClear403').onclick=()=>{if(tvDrawings403().length&&confirm('이 시간봉의 직접 그린 선을 모두 삭제할까요?')){tvDrawings403().length=0;tvSave403();tvTool403('cursor')}};
for(const [k,id] of [['volume','tvVol403'],['grid','tvGrid403'],['auto','tvAuto403'],['log','tvLog403']])$(id).onclick=()=>{if(!tv112.chart){tvStatus('공식 차트 연결 후 사용 가능');return}tvCfg403[k]=!tvCfg403[k];tvApply403()};$('tvFit403').onclick=()=>{if(!tv112.chart){n=60;offset=0;draw();return}let ts=tv112.chart.timeScale(),len=tv112.current.length;tvCfg403.auto=true;tvApply403();tvFitLatest403(ts,len)};document.addEventListener('keydown',e=>{if(e.key==='Escape'){if(tvCfg403.mode!=='cursor')tvTool403('cursor');else if($('chart').classList.contains('full'))tvFull403(false)}});setInterval(tvTimer403,1000);
function tvInit112(){
 if(tv112.disabled)return false;if(tv112.chart)return true;
 const L=window.LightweightCharts,host=$('tv112');if(!L?.createChart||!L.CandlestickSeries||!L.createSeriesMarkers)return false;
 try{
  host.hidden=false;$('cv').hidden=true;
  const palette=getComputedStyle($('chart'));
  const chartColor=(name,fallback)=>palette.getPropertyValue(name).trim()||fallback;
  const background=chartColor('--tvbg','#101827'),grid=chartColor('--tvgrid','#202b3d');
  const text=chartColor('--tvtext','#b2bfd0'),border=chartColor('--tvline','#363a45');
  const chart=L.createChart(host,{autoSize:true,layout:{background:{type:'solid',color:background},textColor:text,fontSize:12,attributionLogo:true},grid:{vertLines:{color:grid},horzLines:{color:grid}},rightPriceScale:{borderColor:border,scaleMargins:{top:.10,bottom:.20},alignLabels:true,minimumWidth:68},timeScale:{borderColor:border,timeVisible:true,secondsVisible:false,rightOffsetPixels:tvCfg403.profile?78:36,barSpacing:8,minBarSpacing:2,tickMarkFormatter:(t,type)=>typeof t==='number'?(type===0?tvYearFmt.format(new Date(t*1000)):type<=2?tvDayFmt.format(new Date(t*1000)):tvClock(t)):null},localization:{locale:'ko-KR',timeFormatter:tvDate},crosshair:{mode:L.CrosshairMode.Normal,vertLine:{color:'#68788f',labelBackgroundColor:'#37465a'},horzLine:{color:'#68788f',labelBackgroundColor:'#37465a'}},handleScroll:{mouseWheel:true,pressedMouseMove:true,horzTouchDrag:true,vertTouchDrag:true},handleScale:{axisPressedMouseMove:true,mouseWheel:true,pinch:true},kineticScroll:{touch:true,mouse:false}});
  tv112.chart=chart;tv112.series=chart.addSeries(L.CandlestickSeries,{upColor:'#20ad96',downColor:'#ef657b',borderVisible:false,wickUpColor:'#20ad96',wickDownColor:'#ef657b',priceFormat:{type:'price',precision:1,minMove:.1},lastValueVisible:false,priceLineVisible:false});
  tv112.volume=chart.addSeries(L.HistogramSeries,{priceFormat:{type:'volume'},priceScaleId:'',lastValueVisible:false,priceLineVisible:false});tv112.volume.priceScale().applyOptions({scaleMargins:{top:.82,bottom:0}});
  tv112.markers=L.createSeriesMarkers(tv112.series,[]);
  const overlayRenderer={
   drawBackground(target){target.useMediaCoordinateSpace(tvPaintProfile44)},
   draw(target){target.useMediaCoordinateSpace(tvPaint112)},
  };
  const primitive={attached(p){this.requestUpdate=p.requestUpdate},detached(){this.requestUpdate=null},paneViews(){return [this.view]},view:{zOrder:()=> 'normal',renderer:()=>overlayRenderer}};
  tv112.primitive=primitive;tv112.series.attachPrimitive(primitive);
  chart.subscribeClick(tvClick403);tvApply403();
  chart.subscribeCrosshairMove(p=>{tv112.hover=!!(p.time&&p.point);if(!tv112.hover){tvOHLC112();return}let r=tv112.rows.get(Number(p.time)*1000);tvLegend403(r);if(r)$('ohlc').textContent=tvDate(p.time)+' · 시 '+num(r.o,1)+' · 고 '+num(r.h,1)+' · 저 '+num(r.l,1)+' · 종 '+num(r.c,1)+(r.forming?' · 진행봉':' · 확정봉');else $('ohlc').textContent='저장된 캔들 없음'});
  chart.timeScale().subscribeVisibleLogicalRangeChange(r=>{
   if(!tv112.markFrame)tv112.markFrame=requestAnimationFrame(()=>{
    tv112.markFrame=null;if(tv112.chart===chart&&state?.tf===tv112.tf&&!$('page-chart').hidden)tvMarks112();
   });
   const live=tvLatestVisible44(r);tvProfileInfo44(live);tvXgbLines112(live);if(r&&r.from<20)tvMore112()});
  tvStatus('TradingView Lightweight Charts · KST');return true;
 }catch(e){console.warn('chart init',e);try{tv112.chart?.remove()}catch(_){}tv112.chart=null;tv112.disabled=true;host.hidden=true;$('cv').hidden=false;tvStatus('기본 차트 · TradingView 초기화 실패');return false}
}
function tvOHLC112(){if(!tv112.hover){$('ohlc').textContent='길게 누르면 십자선 · 핀치 확대 · 좌측 이동 시 과거봉 조회';tvLegend403();}}
function tvReset112(tf){tv112.tf=tf;tvTool403('cursor');tv112.rows.clear();tv112.history=[];tv112.current=[];tv112.signalMarks=[];showCandleSignals(null,[]);tv112.generation++;tv112.rangeLoading=false;tv112.done=false;tv112.dataKey='';tv112.lineKey='';tv112.xgbLineKey='';if(tv112.liveLine403){tv112.series.removePriceLine(tv112.liveLine403);tv112.liveLine403=null}tv112.markKey='';tv112.prevVol=[];tv112.hover=false;tv112.markers.setMarkers([]);for(const l of [...tv112.lines,...tv112.xgbLines])tv112.series.removePriceLine(l);tv112.lines=[];tv112.xgbLines=[];tv112.series.setData([]);tv112.volume.setData([])}
function tvMerge112(s){for(const [k,v] of tv112.rows)if(v.forming)tv112.rows.delete(k);for(const r of s.candles||[])tv112.rows.set(r.s,r);if(s.forming){let [t,o,h,l,c,v]=s.forming;if(!tv112.rows.has(t))tv112.rows.set(t,{s:t,o,h,l,c,v,forming:true})}while(tv112.rows.size>5000)tv112.rows.delete(Math.min(...tv112.rows.keys()));}
function tvDraw112(){if(!state||state.tf!==Number($('tf').value)||$('page-chart').hidden)return; if(!tvInit112()){drawLegacy112();return}const q=tv112,chart=q.chart,ts=chart.timeScale();const reset=q.tf!==state.tf;if(reset)tvReset112(state.tf);
 const vr=ts.getVisibleLogicalRange(),prev=q.current,oldFirst=prev[0]?.time,atEnd=!vr||vr.to>=prev.length-3;tvMerge112(state);
 const bars=[],vol=[],sorted=[...q.rows.values()].sort((a,b)=>a.s-b.s),step=state.tf*60000;
 for(let i=0;i<sorted.length;i++){let r=sorted[i];if(i&&r.s-sorted[i-1].s>step){let start=sorted[i-1].s+step;let missing=Math.min(120,Math.floor((r.s-start)/step));for(let j=0;j<missing;j++){let time=(start+j*step)/1000;bars.push({time});vol.push({time})}}let time=r.s/1000;bars.push({time,open:r.o,high:r.h,low:r.l,close:r.c});vol.push({time,value:r.v,color:r.c>=r.o?'#08998170':'#f2364570'})}
 const key=JSON.stringify([bars,vol]);if(key!==q.dataKey){q.dataKey=key;q.current=bars;const oldN=prev.length;let common=oldN&&bars.length>=oldN&&prev.every((v,i)=>i===oldN-1?v.time===bars[i]?.time:JSON.stringify(v)===JSON.stringify(bars[i])&&JSON.stringify(q.prevVol[i])===JSON.stringify(vol[i]));q.prevVol=vol;if(common&&oldN&&bars.length-oldN<=1){for(let i=oldN-1;i<bars.length;i++){q.series.update(bars[i]);q.volume.update(vol[i])}}else{q.series.setData(bars);q.volume.setData(vol);if(vr&&!reset&&oldFirst!=null){let shift=bars.findIndex(v=>v.time===oldFirst);if(shift>=0)ts.setVisibleLogicalRange({from:vr.from+shift,to:vr.to+shift})}}
 if(reset||!oldN){tvFitLatest403(ts,bars.length)}else if(atEnd&&bars.length>oldN&&bars[0]?.time===oldFirst){tvFollowLatest403(ts)}}
 const lead=trendCloudLead();
 if(lead!==q.cloudLead){
  q.cloudLead=lead;
  if(atEnd)tvFitLatest403(ts,bars.length);
 }
 try{window.smartMoneyCvd?.update(chart,window.LightweightCharts,sorted,state.tf,$('cvdPane').checked)}catch(err){console.warn('cvd',err)}
 tvMarks112();tvLines112();tvXgbLines112(tvLatestVisible44());q.primitive?.requestUpdate?.();tvOHLC112();tvProfileInfo44(tvLatestVisible44());if(!bars.length)tvStatus('TradingView · 캔들 수집 중');else if(!q.rangeLoading)tvStatus('TradingView · 저장봉 '+q.rows.size+'개'+(q.done?' · 과거 끝':''));
}
function tvLatestVisible44(range=tv112.chart?.timeScale().getVisibleLogicalRange()){
 const last=tv112.current.length-1;
 return Boolean(range&&last>=0&&range.from<=last&&range.to>=last);
}
function tvProfileInfo44(atLatest){
 const node=$('tvProfileStatus44'),p=state?.terminal20?.profile;
 node.hidden=!tvCfg403.profile;
 if(node.hidden)return;
 const label=!atLatest?'프로필 · 최신 차트에서 표시':p?.chart_levels?.length?
  '프로필 · 검증 '+p.n+'/'+p.total+'분 · POC '+num(p.poc,1)+' · '+tvClock(p.end/1000)+' KST 기준':
  '프로필 · 검증된 Bybit 체결 수집 중';
 if(node.textContent!==label)node.textContent=label;
 node.title='최근 검증 구간의 가격대별 Bybit 체결 금액(USDT)';
}
$('tvProfile44').onclick=()=>{
 tvCfg403.profile=!tvCfg403.profile;
 $('tvProfile44').setAttribute('aria-pressed',String(tvCfg403.profile));
 try{localStorage.setItem('smc.chart.profile44',tvCfg403.profile?'on':'off')}catch(_){}
 const scale=tv112.chart?.timeScale(),range=scale?.getVisibleLogicalRange();
 if(scale){
  scale.applyOptions({rightOffsetPixels:tvCfg403.profile?78:36});
  if(range&&(trendCloudLead()||!tvLatestVisible44(range)))scale.setVisibleLogicalRange(range);
 }
 draw();
};
function profileWidth44(width){return Math.min(72,width*.28)}
function paintProfileBars44(c,p,right,top,bottom,width,yy){
 const levels=p?.chart_levels||[];
 const peak=Math.max(0,...levels.map(v=>v.volume));
 if(!(peak>0))return;
 c.save();
 for(const level of levels){
  const hi=yy(level.hi),lo=yy(level.lo);
  if(!Number.isFinite(hi)||!Number.isFinite(lo)||lo<=top||hi>=bottom)continue;
  const y=Math.max(hi,top),height=Math.min(lo,bottom)-y;
  const span=width*level.volume/peak;
  c.fillStyle=level.lo<=p.poc&&p.poc<level.hi?'#9676d99c':level.hi>=p.val&&level.lo<=p.vah?'#8d76cc64':'#6e62a740';
  c.fillRect(right-span,y,span,Math.max(.6,height-.5));
 }
 c.restore();
}
function paintChartLabel44(c,label,x,y,left,right,top,bottom,col,placed){
 c.font='600 10px system-ui';
 const width=c.measureText(label).width+10,height=15;
 if(width>right-left||bottom-top<height)return;
 x=Math.max(left,Math.min(x,right-width));
 y=Math.max(top,Math.min(y,bottom-height));
 if(placed.some(r=>x<r.x+r.w+3&&x+width+3>r.x&&y<r.y+17&&y+17>r.y))return;
 placed.push({x,y,w:width});
 c.fillStyle='#172034ed';c.fillRect(x,y,width,height);
 c.fillStyle=col;c.fillText(label,x+5,y+11);
}
function paintProfilePoc44(c,p,left,right,top,bottom,width,yy,placed){
 const y=yy(p.poc);
 if(!Number.isFinite(y)||y<top||y>=bottom)return;
 c.strokeStyle='#f2ce83';c.lineWidth=1.4;
 c.beginPath();c.moveTo(Math.max(left,right-width-24),y);c.lineTo(right,y);c.stroke();c.lineWidth=1;
 const label='POC '+num(p.poc,1);
 c.font='600 10px system-ui';
 paintChartLabel44(c,label,right-c.measureText(label).width-14,y-17,left,right,top,bottom,'#f2ce83',placed);
}
function tvPaintProfile44({context:c,mediaSize:{width:w,height:h}}){
 if(state&&tv112.series&&tv112.tf===state.tf){
  const scale=tv112.chart.timeScale();
  const sources=tvAll112(),coordinate=s=>tv112.rows.has(s)?scale.timeToCoordinate(s/1000):null;
  const price=v=>tv112.series.priceToCoordinate(v);
  paintKnnNavigator(c,{x:coordinate,y:price,left:0,top:0,right:w,bottom:h},true);
  const lastIndex=tv112.current.length-1, lastCandle=tv112.current[lastIndex]?.time*1000;
  const cloudX=s=>s>lastCandle?scale.logicalToCoordinate(lastIndex+(s-lastCandle)/(state.tf*60000)):scale.timeToCoordinate(s/1000);
  paintTrendCloud(c,sources,state.tf,cloudX,price,w,lastCandle);
  if($('externalHeatmap').checked)paintExternalHeat(c,sources,state.tf,coordinate,price);
 }
 if(!tvCfg403.profile||!tvLatestVisible44())return;
 paintProfileBars44(c,state?.terminal20?.profile,w,0,h,profileWidth44(w),v=>tv112.series.priceToCoordinate(v));
}
function paintZones44(c,zones,a,b,lo,hi,xx,yy,left,right,top,bottom,zoneRight,placed){
 for(const z of pickZones132(zones,a,b,lo,hi)){
  const x=xx(z.start),end=z.end==null||z.end>b?zoneRight:xx(z.end),y=yy(z.hi),base=yy(z.lo);
  if(![x,end,y,base].every(Number.isFinite)||end<=x||base<=top||y>=bottom)continue;
  const x0=Math.max(x,left),x1=Math.min(end,zoneRight);
  if(x1<=x0)continue;
  const col=z.side===1?'#5be0bf':'#fa8399',fvg=z.kind==='FVG';
  c.fillStyle=z.side===1?(fvg?'#207b7138':'#207b715e'):(fvg?'#a8425935':'#a842595e');
  c.fillRect(x0,y,x1-x0,base-y);
  c.strokeStyle=z.side===1?'#5be0bf88':'#fa839988';
  c.setLineDash(fvg?[3,3]:[]);c.strokeRect(x0,y,x1-x0,base-y);c.setLineDash([]);
  if(x1-x0>=46)paintChartLabel44(c,(z.side===1?'상승 ':'하락 ')+z.kind,x0+3,y+2,left,right,top,bottom,col,placed);
 }
}
function paintSwings44(c,levels,a,b,xx,yy,left,right,top,bottom,lineRight,placed,sr){
 const detail=$('smcMode132').value==='detail';
 const visible=levels.filter(z=>z.start<=b&&(z.end==null||z.end>=a)).sort((x,y)=>x.start-y.start);
 const active=[1,-1].map(side=>visible.findLast(z=>z.side===side&&(z.end==null||z.end>b))).filter(Boolean);
 const picked=detail?visible.slice(-8):active;
 for(const z of picked){
  const x=xx(z.start),y=yy(z.price),end=z.end==null||z.end>b?lineRight:xx(z.end);
  if(![x,y,end].every(Number.isFinite)||y<top||y>=bottom||x>=end)continue;
  const col=z.side===1?'#f199a7':'#7dddc9';
  c.strokeStyle=z.side===1?'#f199a788':'#7dddc988';
  c.setLineDash([4,4]);c.beginPath();c.moveTo(Math.max(left,x),y);c.lineTo(end,y);c.stroke();c.setLineDash([]);
  if(active.includes(z)&&!sr.some(level=>Math.abs(level.price-z.price)<.05)){
   const label=(z.side===1?'스윙 고점 ':'스윙 저점 ')+num(z.price,1);
   c.font='600 10px system-ui';
   paintChartLabel44(c,label,lineRight-c.measureText(label).width-13,y+2,left,right,top,bottom,col,placed);
  }
 }
}
function srLabel132(z){return (z.side===1?'R':'S')+' '+z.strength+'/5 '+(z.p==null?'—':Math.round(z.p*100)+'%')}
function pickZones132(zones,a,b,lo,hi){
 const visible=zones.filter(z=>z.start<=b&&(z.end==null||z.end>=a)&&(lo==null||z.hi>=lo)&&(hi==null||z.lo<=hi));
 if($('smcMode132').value==='detail')return visible.sort((x,y)=>x.start-y.start).slice(-8);
 const ref=Number.isFinite(lo)&&Number.isFinite(hi)?(lo+hi)/2:state?.candles?.at(-1)?.c;
 const distance=z=>Number.isFinite(ref)?Math.abs((z.hi+z.lo)/2-ref):0;
 const active=visible.filter(z=>z.end==null||z.end>b).sort((x,y)=>distance(x)-distance(y)||y.start-x.start);
 const selected=[];
 for(const z of active){
  if(selected.some(q=>q.side===z.side||Math.min(q.hi,z.hi)>=Math.max(q.lo,z.lo)))continue;
  selected.push(z);
  if(selected.length===2)break;
 }
 return selected;
}
function paintSR132(c,w,h,yy,reserve,labels,levels){
 for(const z of levels){
  const y=yy(z.price);
  if(!Number.isFinite(y)||y<15||y>h-18)continue;
  const col=z.side===1?'#efb66d':'#64aaf4';
  c.strokeStyle=col;c.globalAlpha=.70;c.lineWidth=z.strength>=4?1.5:1;
  c.setLineDash([5,4]);c.beginPath();c.moveTo(w*.12,y);c.lineTo(w-reserve,y);c.stroke();
  c.setLineDash([]);c.globalAlpha=1;c.lineWidth=1;
  const txt=srLabel132(z)+' · '+num(z.price,1);
  c.font='600 10px system-ui';
  paintChartLabel44(c,txt,w-reserve-c.measureText(txt).width-14,y-16,2,w-reserve,2,h-2,col,labels);
 }
}
function renderSR132(s){
 const d=s.sr132||{},el=$('srBody132');
 if(!el)return;
 const criteriaOpen=el.querySelector('details')?.open;
 let out='<div class="sr132head"><span class="sr132meta">'+esc(d.reason||'대기')+
  '</span><span class="sr132meta">기준 '+num(d.ref,1)+'</span></div>';
 for(const side of [1,-1]){
  const levels=(d.levels||[]).filter(z=>z.side===side);
  out+='<div class="sr132tag" style="color:'+(side===1?'#efb66d':'#64aaf4')+';margin-top:10px">'+(side===1?'저항 · R':'지지 · S')+'</div>';
  if(!levels.length)out+='<div class="sr132desc">유효 레벨 부족</div>';
  for(const z of levels){
   const r=z.reaction||{};
   const rate=p=>p==null?'—':num(p*100,0)+'%';
   out+='<div class="sr132row"><div><b>'+num(z.price,1)+'</b><div class="sr132meta">강도 '+z.strength+
    '/5 · 피벗 '+z.touches+'회 · '+num(z.distance,2)+' ATR</div></div>'+
    '<div class="sr132prob"><strong>'+rate(z.p)+'</strong><div class="sr132meta">'+esc(d.minutes??'—')+
    '분 내 도달 · '+z.hits+'/'+z.n+'건</div></div>'+
    '<div class="sr132meta" style="grid-column:1/-1">'+
    (z.interval?'도달 95% 구간 '+rate(z.interval[0])+'–'+rate(z.interval[1])+' · '+esc(z.cohort)+'<br>':'')+
    '접촉 봉 이후 '+esc(d.reaction_minutes??'—')+'분 · 반등 '+rate(r.bounce)+' · 돌파 '+rate(r.breakout)+
    '<br>평가 '+(r.n??0)+'건 · '+(r.bounce==null?'최소 '+(d.min_n||20)+'건':'기준폭 미도달 '+rate(r.flat)+' · '+esc(r.cohort))+
    (r.ambiguous?' · 순서 불명 '+r.ambiguous+'건 제외':'')+'</div></div>';
  }
 }
 out+='<div class="sr132desc">'+(d.asof?'기준봉 '+esc(date(d.asof))+' · ':'')+'비중첩 도달 관측 '+(d.origins||0)+'회</div>'+
  '<details'+(criteriaOpen?' open':'')+'><summary class="sr132meta">강도와 확률 산정 기준</summary><div class="sr132desc">'+
  '강도는 기본 1점에 반복 피벗, 꼬리 거부, 최근 30봉, 거래량 증가를 각 1점씩 더합니다. '+
  '도달은 이후 10봉 안에 레벨에 닿은 비율입니다. 반등·돌파는 접촉 봉 다음 3봉에서 레벨 기준 0.5 ATR에 먼저 닿은 방향입니다. '+
  '같은 봉에서 양쪽에 닿아 순서를 모르면 제외합니다. 자료 공백을 제외하고 각 평가의 유효 표본이 20건 이상일 때 확률을 표시합니다.</div></details>';
 el.innerHTML=out;
}

function rfPlusStatus(){
 const note=$('rfPlusDetail'),status=state?.rf_plus?.status;
 note.hidden=!status||state.tf!==1||state.tf!==Number($('tf').value);
 if(!note.hidden)note.textContent='RF 강화 · '+(status.error||(status.ready?'작동 중':status.reason||'준비 중'));
}
function renderRfPlus(){
 const board=$('rfPlusBoard'),report=opsData?.rf_plus;
 if(!board||!report)return;
 const side=Number($('rfPlusSide').value),rows=(report.periods?.[$('rfPlusPeriod').value]?.rows||[]).filter(r=>r.side===side);
 const names={all:'전체',cloud:'⭐ 구름 일치',other:'그 외'},all=rows.find(r=>r.group==='all');
 const rate=v=>v==null?'—':(v*100).toFixed(1)+'%',mean=v=>v==null?'—':(v>0?'+':'')+v.toFixed(3)+'%';
 const body=Object.keys(names).map(group=>{
  const r=rows.find(row=>row.group===group)||{n:0};
  return '<tr><th scope="row">'+names[group]+'</th><td>'+r.n+'</td><td>'+rate(r.win)+'</td><td>'+mean(r.mean_gross)+'</td><td>'+mean(r.mean_net)+'</td></tr>';
 }).join('');
 board.innerHTML=(all&&all.n+all.open+all.unverified?'<table class="rfplus"><thead><tr><th></th><th>신호</th><th>적중률</th><th>수수료 전</th><th>수수료 후</th></tr></thead><tbody>'+body+'</tbody></table>'+
  '<small>완료 '+all.n+' · 진행 중 '+all.open+' · 미확인 '+all.unverified+'</small><br>':'<small>신호 수집 중</small><br>')+
  '<small>익절·손절 ATR 3배 · 최대 40분 · 수수료 왕복 0.064%</small>';
}
for(const id of ['rfPlusPeriod','rfPlusSide'])if($(id))$(id).onchange=renderRfPlus;
function renderHarmonicStats(){
 const board=$('harmonicStatsBoard'),full=opsData?.harmonic_stats;
 if(!board||!full)return;
 const fast=$('harmonicStatsMode')?.value==='early';
 const report={...full,...((fast?full.early:full.by_tf)?.[$('harmonicStatsTf').value]||{})};
 const side=Number($('harmonicStatsSide').value),rows=(report.periods?.[$('harmonicStatsPeriod').value]?.rows||[]).filter(r=>r.side===side);
 const names={all:'전체',...(report.names||{})},all=rows.find(r=>r.group==='all');
 const rate=v=>v==null?'—':(v*100).toFixed(1)+'%',mean=v=>v==null?'—':(v>0?'+':'')+v.toFixed(3)+'%';
 const body=Object.keys(names).map(group=>{
  const r=rows.find(row=>row.group===group)||{n:0};
  return '<tr><th scope="row">'+names[group]+'</th><td>'+r.n+'</td><td>'+rate(r.win)+'</td><td>'+mean(r.mean_gross)+'</td><td>'+mean(r.mean_net)+'</td></tr>';
 }).join('');
 const roe=all&&all.sum_net!=null?' · 수수료 후 합계 '+(all.sum_net>0?'+':'')+all.sum_net.toFixed(2)+'% (50배 ROE '+(all.sum_net>0?'+':'')+(all.sum_net*50).toFixed(0)+'%)':'';
 board.innerHTML=(all&&all.n+all.open+all.unverified?'<table class="rfplus"><thead><tr><th></th><th>패턴</th><th>적중률</th><th>수수료 전</th><th>수수료 후</th></tr></thead><tbody>'+body+'</tbody></table>'+
  '<small>완료 '+all.n+' · 진행 중 '+all.open+' · 미확인 '+all.unverified+roe+'</small><br>':'<small>패턴 수집 중</small><br>')+
  '<small>'+(fast?'D 구역에 닿은 봉 종가 진입 (D 확정 전)':'패턴 확정 봉 종가 진입')+' · ±1 ATR 먼저 닿는 쪽 · 최대 '+(report.horizon||12)+'봉 · 수수료 왕복 0.064%</small>'+
  (report.replayed?'<br><small>이 중 '+report.replayed+'개는 과거 봉을 다시 돌려 채운 기록</small>':'');
}
for(const id of ['harmonicStatsMode','harmonicStatsTf','harmonicStatsPeriod','harmonicStatsSide'])if($(id))$(id).onchange=renderHarmonicStats;
function renderSmcStats(){
 const board=$('smcStatsBoard'),full=opsData?.smc_stats;
 if(!board||!full)return;
 const report=full.by_tf?.[$('smcStatsTf').value]||{};
 const side=Number($('smcStatsSide').value),rows=(report.periods?.[$('smcStatsPeriod').value]?.rows||[]).filter(r=>r.side===side);
 const names={all:'전체',...(full.names||{})},all=rows.find(r=>r.group==='all');
 const rate=v=>v==null?'—':(v*100).toFixed(1)+'%',mean=v=>v==null?'—':(v>0?'+':'')+v.toFixed(3)+'%';
 const body=Object.keys(names).map(group=>{
  const r=rows.find(row=>row.group===group)||{n:0,missed:0};
  return '<tr><th scope="row">'+names[group]+'</th><td>'+r.n+'</td><td>'+(r.missed||0)+'</td><td>'+rate(r.win)+'</td><td>'+mean(r.mean_net)+'</td></tr>';
 }).join('');
 const roe=all&&all.sum_net!=null?' · 수수료 후 합계 '+(all.sum_net>0?'+':'')+all.sum_net.toFixed(2)+'% (50배 ROE '+(all.sum_net>0?'+':'')+(all.sum_net*50).toFixed(0)+'%)':'';
 board.innerHTML=(all&&all.n+all.open+all.unverified+all.missed?'<table class="rfplus"><thead><tr><th></th><th>체결</th><th>안 닿음</th><th>적중률</th><th>수수료 후</th></tr></thead><tbody>'+body+'</tbody></table>'+
  '<small>완료 '+all.n+' · 진행 중 '+all.open+' · 안 닿음 '+all.missed+' · 미확인 '+all.unverified+roe+'</small><br>':'<small>알림 수집 중 · 알림이 뜬 뒤부터 기록</small><br>')+
  '<small>알림의 지정가에 체결됐다고 보고 목표가·손절가 중 먼저 닿는 쪽 · 분봉의 12봉(최소 30분, 최대 12시간) · 수수료 왕복 0.064%</small>';
}
for(const id of ['smcStatsTf','smcStatsPeriod','smcStatsSide'])if($(id))$(id).onchange=renderSmcStats;
function tvAll112(){return [...tv112.history,{trend_cloud:state.trend_cloud,overlays:state.overlays,chart_signals:state.chart_signals,reversal_ai:state.reversal_ai,xgb_reversal:state.xgb_reversal,xgb_burst:state.xgb_burst,chart_studies:state.chart_studies,external_consensus:state.external_consensus,rf_plus:state.rf_plus}]}
function collectSignalMarks(sources,tf,rows){
 const marks=[], seen=new Set(), step=tf*60000;
 function add(t,side,shape,color,label,caption,priority){
  const s=Math.floor(t/step)*step, bar=rows.get(s), key=[s,side,caption].join(':');
  if(!bar||bar.forming||seen.has(key))return;
  seen.add(key);marks.push({s,side,shape,color,label,caption,priority});
 }
 if(indicatorEnabled('signals'))for(const h of sources)for(const r of h.chart_signals||[]){
  if(r.engine!=='smc_ml'||r.tf!==tf)continue;
  const direction=r.side===1?'LONG':'SHORT';
  add(r.s+step-1,r.side,r.side===1?'arrowUp':'arrowDown',tvColor(r.side),
   'ML '+direction,'다중 SMC 기계학습 '+direction,5);
  if($('history').checked&&r.closed!=null&&r.exit!=null)add(r.closed-1,-r.side,'circle',
   r.status==='TP'?'#27d9b6':r.status==='SL'?'#ff667c':'#91a0b6','', '종료 '+r.status,0);
 }
 if($('whales').checked){
  const list=[...rows.values()].filter(r=>r.flow_ok===1).flatMap(r=>[[r,1,r.lb],[r,-1,r.ls]]).filter(x=>x[2]>0);
  list.sort((a,b)=>b[2]-a[2]);
  for(const [r,side,v] of list.slice(0,30))add(r.s,side,'circle',tvColor(side),'','대량 '+num(v,1)+' '+marketCoin,0);
 }
 for(const m of reversalMarks112(sources,tf))add(m.s,m.side,'circle',tvColor(m.side),'','반전 AI '+(m.side===1?'LONG':'SHORT'),1);
 for(const m of xgbMarks112(sources,tf))add(m.s,m.side,'circle',xgbMarkColor112(m),'','XGBoost 반전 '+xgbMarkLabel112(m),2);
 for(const m of xgbBurstMarks112(sources,tf))add(m.s,m.side,m.side===1?'arrowUp':'arrowDown',xgbBurstColor112(m.side),xgbBurstLabel112(m.side),'급등·급락 '+xgbBurstLabel112(m.side),4);
 if(tf===1)for(const source of sources)for(const m of source.rf_plus?.signals||[]){
  if(!Number.isSafeInteger(m.s)||(m.side!==1&&m.side!==-1))continue;
  add(m.s,m.side,m.side===1?'arrowUp':'arrowDown',tvColor(m.side),m.agree?'⭐RF':'RF','RF 강화 '+(m.side===1?'LONG':'SHORT')+(m.agree?' · 구름 일치':''),8);
 }
 for(const m of chartStudyMarks(sources,tf)){
  const direction=m.side===1?'LONG':'SHORT';
  const caption=chartStudyLabel(m);
  const label=m.result==='failed'?(m.side===1?'상승 실패':'하락 실패'):
   m.kind==='external'?'외부 '+direction:m.kind==='confluence'?'종합 '+direction:m.kind==='breakout'?'안착 '+direction:'흡수 '+direction;
  add(m.s,m.result==='failed'?-m.side:m.side,'square',chartStudyColor(m),label,caption,m.kind==='external'?7:m.kind==='confluence'?6:5);
 }
 return marks;
}
function compactSignalMarks(marks,coordinate,width){
 const chosen=[], nearby={1:[],'-1':[]}, labels=[];
 const ordered=marks.map(mark=>({...mark,x:coordinate(mark.s)}))
  .filter(mark=>Number.isFinite(mark.x)&&mark.x>=0&&mark.x<=width)
  .sort((a,b)=>b.s-a.s||b.priority-a.priority);
 const labelLimit=width<600?2:4;
 for(const mark of ordered){
  const positions=nearby[mark.side];
  if(positions.some(x=>Math.abs(x-mark.x)<11))continue;
  positions.push(mark.x);
  const labelFits=mark.label&&mark.x>=45&&mark.x<=width-45&&labels.length<labelLimit&&labels.every(x=>Math.abs(x-mark.x)>=94);
  if(labelFits)labels.push(mark.x);
  chosen.push({...mark,label:labelFits?mark.label:''});
 }
 return chosen.sort((a,b)=>a.s-b.s);
}
function showCandleSignals(stamp,marks){
 const node=$('chartSignalReadout'),names=[...new Set(marks.filter(mark=>mark.s===stamp).map(mark=>mark.caption))];
 node.hidden=!names.length;
 node.textContent=names.length?tvClock(stamp/1000)+' · '+names.join(' / '):'';
}
function tvMarks112(){
 const q=tv112,scale=q.chart.timeScale(),width=$('tv112').clientWidth-q.chart.priceScale('right').width();
 q.signalMarks=collectSignalMarks(tvAll112(),state.tf,q.rows);
 const marks=compactSignalMarks(q.signalMarks,s=>scale.timeToCoordinate(s/1000),width)
  .map(m=>({time:m.s/1000,position:m.side===1?'belowBar':'aboveBar',shape:m.shape,color:m.color,text:m.label,size:.45}));
 const key=JSON.stringify(marks);
 if(key!==q.markKey){q.markKey=key;q.markers.setMarkers(marks)}
}
function tvXgbLines112(live){
 const q=tv112;
 if(!q.series)return;
 const data=xgbPlan112(live&&state?.tf===q.tf),key=JSON.stringify(data);
 if(key===q.xgbLineKey)return;
 q.xgbLineKey=key;
 for(const line of q.xgbLines)q.series.removePriceLine(line);
 q.xgbLines=data.map(([price,title,color])=>q.series.createPriceLine({price,title,color,lineWidth:1,lineStyle:window.LightweightCharts.LineStyle.Dashed,axisLabelVisible:true}));
}
function tvLines112(){const q=tv112,L=window.LightweightCharts;let a=mlPlanOnChart(state);let data=[];tvLiveLine403();if($('signals').checked&&a)for(let [v,t,c] of [[a.lim,'ML 지정가','#86a9ff'],[a.tp,'ML 목표가','#27d9b6'],[a.sl,'ML 손절가','#ff667c']])if(Number.isFinite(v))data.push([v,t,c]);if($('walls12').checked){let v=(state.flow1200?.walls||[]).at(-1);if(v&&Date.now()-v[0]<20000){data.push([v[1],'매수 호가벽 '+num(v[2],0),'#22aa99'],[v[3],'매도 호가벽 '+num(v[4],0),'#e16f82'])}}const key=JSON.stringify(data);if(key===q.lineKey)return;q.lineKey=key;for(const l of q.lines)q.series.removePriceLine(l);q.lines=data.map(([price,title,color])=>q.series.createPriceLine({price,title,color,lineWidth:1,lineStyle:L.LineStyle.Dashed,axisLabelVisible:true}));}
function tvPaint112({context:c,mediaSize:{width:w,height:h}}){
 if(!state||!tv112.series)return;
 const q=tv112,ts=q.chart.timeScale(),range=ts.getVisibleRange();
 if(!range)return;
 const a=Number(range.from)*1000,b=Number(range.to)*1000;
 const first=q.current[0]?.time*1000,last=q.current.at(-1)?.time*1000;
 const xx=t=>t<first?-8:t>last?w:ts.timeToCoordinate(t/1000);
 const yy=v=>q.series.priceToCoordinate(v);
 const loadedX=stamp=>q.rows.has(stamp)?ts.timeToCoordinate(stamp/1000):null;
 const profile=tvCfg403.profile&&tvLatestVisible44()?state.terminal20?.profile:null;
 const reserve=profile?.chart_levels?.length?profileWidth44(w):0;
 const zoneRight=reserve?Math.max(w-reserve-3,Math.min(w,xx(last)+4)):w;
 const sr=$('sr132').checked&&b>=last-state.tf*60000*5?(state.sr132?.levels||[]):[];
 const labels=[],zones=new Map(),events=new Map(),levels=new Map();
 if($('structure').checked){
  for(const source of tvAll112()){
   for(const z of source.overlays?.zones||[])zones.set([z.kind,z.side,z.start,z.lo,z.hi].join(':'),z);
   for(const z of source.overlays?.events||[])events.set([z.kind,z.side,z.s,z.price].join(':'),z);
   for(const z of source.overlays?.levels||[])levels.set([z.side,z.pivot,z.price].join(':'),z);
  }
 }
 c.save();c.beginPath();c.rect(0,0,w,h);c.clip();
 paintStudyVwap(c,tvAll112(),state.tf,stamp=>q.rows.has(stamp)?ts.timeToCoordinate(stamp/1000):null,yy);
 if(reserve)paintProfilePoc44(c,profile,2,w-1,2,h-2,reserve,yy,labels);
 if($('structure').checked){
  const hi=q.series.coordinateToPrice(0),lo=q.series.coordinateToPrice(h);
  paintZones44(c,[...zones.values()],a,b,lo,hi,xx,yy,1,w-2,2,h-2,zoneRight,labels);
  paintSwings44(c,[...levels.values()],a,b,xx,yy,1,w-2,2,h-2,zoneRight,labels,sr);
  const limit=$('smcMode132').value==='detail'?8:2;
  const drawn=[...events.values()].filter(z=>z.s>=a&&z.s<=b).sort((x,y)=>x.s-y.s).slice(-limit);
  for(const z of drawn){
   const x=xx(z.pivot),end=xx(z.s),y=yy(z.price);
   if(![x,end,y].every(Number.isFinite)||y<0||y>h)continue;
   const col=z.kind==='SWEEP'?'#efbf70':tvColor(z.side);
   c.strokeStyle=col;c.setLineDash([3,3]);c.beginPath();c.moveTo(x,y);c.lineTo(end,y);c.stroke();c.setLineDash([]);
   const label=z.kind==='SWEEP'?'스윕':z.kind==='BREAK'?'구조 돌파':z.kind;
   paintChartLabel44(c,label,end-12,y-17,1,w-2,2,h-2,col,labels);
  }
 }
 if($('walls12').checked){
  const step=state.tf*60000,wall=state.flow1200?.walls||[],peak=Math.max(1,...wall.flatMap(v=>[v[2],v[4]]));
  for(const v of wall){
   const t=Math.floor(v[0]/step)*step,x=xx(t);
   if(t<a||t>b||!Number.isFinite(x))continue;
   for(const [price,usd,col] of [[v[1],v[2],'#22aa99'],[v[3],v[4],'#e16f82']]){
    const y=yy(price);if(!Number.isFinite(y)||y<0||y>h)continue;
    c.fillStyle=col;c.globalAlpha=.12+.35*Math.sqrt(usd/peak);c.fillRect(x-2,y-1,4,3);
   }
  }
  c.globalAlpha=1;
 }
 paintKnnNavigator(c,{x:loadedX,y:yy,left:0,right:w,top:0,bottom:h});
 paintSmcLux(c,{x:loadedX,y:yy,left:1,right:zoneRight,top:2,bottom:h-2});
 paintHarmonics(c,{x:loadedX,y:yy,left:1,right:zoneRight,top:2,bottom:h-2});
 paintAiFollow(c,{x:loadedX,y:yy,left:1,right:zoneRight,top:2,bottom:h-2});
 paintSR132(c,w,h,yy,reserve,labels,sr);
 tvPaintDraw403(c,w,h,xx,yy);c.restore();
}
async function tvMore112(){const q=tv112;if(!q.chart||q.rangeLoading||q.done||!q.rows.size||q.rows.size>=5000||$('page-chart').hidden||q.tf!==Number($('tf').value))return;const tf=q.tf,gen=q.generation,before=Math.min(...q.rows.keys());q.rangeLoading=true;tvStatus('과거 확정봉 불러오는 중…');try{let r=await fetch('/api/chart-history?tf='+tf+'&before='+before,{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);let z=await r.json();if(gen!==q.generation||tf!==Number($('tf').value))return;for(const row of z.candles||[])if(!q.rows.has(row.s))q.rows.set(row.s,row);const boundary=(z.candles||[]).at(-1)?.s+tf*60000;if(Number.isFinite(boundary))for(const list of [z.overlays?.zones||[],z.overlays?.levels||[]])for(const v of list)if(v.end==null)v.end=boundary;q.history.push(z);q.done=!z.has_more||!(z.candles||[]).length;tvDraw112()}catch(e){if(gen===q.generation)tvStatus('과거 조회 실패 · 다시 왼쪽 이동')}finally{if(gen===q.generation)q.rangeLoading=false}}
$('walls12').addEventListener('change',()=>draw());$('sr132').addEventListener('change',()=>draw());$('smcMode132').addEventListener('change',()=>draw());
const chartStudyLoads={
 trendDetector:{query:null,stamp:null,at:0,controller:null,data:null},
 harmonicDetector:{query:null,stamp:null,at:0,controller:null,data:null},
 knnNavigator:{query:null,stamp:null,at:0,controller:null,data:null},
 aiFollow:{query:null,stamp:null,at:0,controller:null,data:null},
 smcLux:{query:null,stamp:null,at:0,controller:null,data:null}
};
function paintAiFollow(ctx,project){
 const data=chartStudyLoads.aiFollow.data;
 if($('aiFollow').checked&&data?.tf===state?.tf&&data?.tf===Number($('tf').value))
  window.smartMoneyAiFollow?.draw(ctx,data,project);
}
function paintSmcLux(ctx,project){
 const data=chartStudyLoads.smcLux.data;
 if($('smcLux').checked&&data?.tf===state?.tf&&data?.tf===Number($('tf').value))
  window.smartMoneySmcLux?.draw(ctx,data,project);
}
function paintHarmonics(ctx,project){
 const data=chartStudyLoads.harmonicDetector.data;
 if($('harmonicDetector').checked&&data?.tf===state?.tf&&data?.tf===Number($('tf').value))
  window.smartMoneyHarmonic?.draw(ctx,data,{...project,panel:$('harmonicDetectorPanel')});
}
function paintKnnNavigator(ctx,project,background=false){
 const data=chartStudyLoads.knnNavigator.data,view=window.smartMoneyKnnNavigator;
 if($('knnNavigator').checked&&data?.tf===state?.tf&&data?.tf===Number($('tf').value)){
  if(background)view?.drawBackground(ctx,data,project);
  else view?.draw(ctx,data,project);
 }
}
function requestChartStudies(){
 loadChartStudy('trendDetector',window.smartMoneyTrendDetector,!$('chart').classList.contains('full'));
 loadChartStudy('harmonicDetector',window.smartMoneyHarmonic,true);
 loadChartStudy('knnNavigator',window.smartMoneyKnnNavigator,true);
 loadChartStudy('aiFollow',window.smartMoneyAiFollow,true);
 loadChartStudy('smcLux',window.smartMoneySmcLux,true);
}
function loadChartStudy(id,view,visible){
 if(!view)return;
 const panel=$(id+'Panel'),load=chartStudyLoads[id];
 const enabled=visible&&$(id).checked&&!$('page-chart').hidden;
 const tf=Number($('tf').value);
 const query=enabled?new URLSearchParams({tf,...view.settings?.()}).toString():null;
 if(!enabled||query!==load.query){
  load.controller?.abort();
  Object.assign(load,{query,stamp:null,at:0,controller:null,data:null});
  if(enabled||!panel.hidden)view.render(panel,null,enabled);
 }
 if(!enabled||state?.tf!==tf)return;
 const stamp=state.candles.at(-1)?.s??null,now=Date.now();
 if(load.stamp===stamp&&(load.controller||now-load.at<30000))return;
 load.controller?.abort();
 const controller=new AbortController();
 Object.assign(load,{stamp,at:now,controller});
 fetch(panel.dataset.endpoint+'?'+query,{signal:controller.signal})
  .then(async response=>{
   if(!response.ok)throw new Error();
   const data=await response.json();
   if(data.tf!==tf||data.symbol!==marketSymbol)throw new Error();
   return data;
  })
  .catch(()=>({status:'unavailable',tf,reason:'지표 데이터를 불러오지 못했습니다'}))
  .then(data=>{
   if(load.controller!==controller)return;
   load.controller=null;
   load.data=data;
   view.render(panel,data,true);
   if(view.draw){
    if(tv112.chart)tv112.primitive?.requestUpdate?.();
    else drawLegacy112();
   }
  });
}
function draw(){requestChartStudies();if($('page-chart').hidden)return;renderTrendCloud();rfPlusStatus();reversalStatus112();xgbStatus112();xgbSummary112();xgbSelectionStatus112();xgbBurstStatus112();chartStudyStatus();if(!indicatorPanel.open)renderIndicators();tvTimer403();if(window.LightweightCharts&&tvInit112()){try{tvDraw112();return}catch(e){console.warn('TradingView draw',e);try{tv112.chart?.remove()}catch(_){}tv112.chart=null;tv112.disabled=true;$('tv112').hidden=true;$('cv').hidden=false;tvStatus('기본 차트 · TradingView 표시 오류')}}tvProfileInfo44(!offset);drawLegacy112()}
function tvZoom112(delta){const q=tv112;if(!q.chart)return false;let ts=q.chart.timeScale(),r=ts.getVisibleLogicalRange();if(r){let length=Math.max(10,Math.min(5000,(r.to-r.from)*delta));ts.setVisibleLogicalRange({from:r.to-length,to:r.to})}return true}
function tvLatest112(){if(!tv112.chart)return false;tvFollowLatest403(tv112.chart.timeScale());return true}
$('tvLibrary112').addEventListener('load',()=>{draw()});$('tvLibrary112').addEventListener('error',()=>tvStatus('기본 차트 · TradingView CDN 연결 실패'));

setTimeout(()=>{if(!tv112.chart&&!window.LightweightCharts)tvStatus('기본 차트 · TradingView 연결 대기 또는 차단')},6000);

async function refresh(){
 const tf=$('tf').value;
 if(stateRequest?.tf===tf)return;
 stateRequest?.controller.abort();
 const request={tf,controller:new AbortController()};
 stateRequest=request;
 try{
  const response=await fetch('/api/state?tf='+tf,{cache:'no-store',signal:request.controller.signal});
  if(!response.ok)throw Error('state request failed');
  const next=await response.json();
  if(next.symbol!==marketSymbol)throw Error('시장 응답 불일치');
  if(stateRequest===request&&tf===$('tf').value)render(next);
 }catch(error){
  if(stateRequest===request&&!request.controller.signal.aborted){
   const connection=$('conn');
   connection.textContent='서버 응답 지연';
   connection.classList.remove('pos');
   connection.classList.add('neg');
  }
 }finally{
  if(stateRequest===request)stateRequest=null;
 }
}
$('tf').onchange=()=>{offset=0;showCandleSignals(null,[]);refresh()};$('whales').onchange=$('history').onchange=$('structure').onchange=$('signals').onchange=draw;$('minus').onclick=()=>{if(tvZoom112(1.25))return;n=Math.min(350,n+15);draw()};$('plus').onclick=()=>{if(tvZoom112(.8))return;n=Math.max(15,n-15);draw()};$('latest').onclick=()=>{if(tvLatest112())return;offset=0;draw()};$('full').onclick=()=>tvFull403(!$('chart').classList.contains('full'));let cv=$('cv');cv.onpointerdown=e=>{cv.setPointerCapture(e.pointerId);points.set(e.pointerId,[e.clientX,e.clientY]);lastX=e.clientX;if(points.size===2){let v=[...points.values()];lastDist=Math.hypot(v[0][0]-v[1][0],v[0][1]-v[1][1])}};cv.onpointermove=e=>{if(!points.has(e.pointerId))return;points.set(e.pointerId,[e.clientX,e.clientY]);if(points.size===2){let v=[...points.values()],dist=Math.hypot(v[0][0]-v[1][0],v[0][1]-v[1][1]);if(lastDist>10&&dist>10){n=Math.max(15,Math.min(350,Math.round(n*lastDist/dist)));draw()}lastDist=dist}else if(lastX!=null){let dx=e.clientX-lastX,step=Math.trunc(dx/Math.max(2,(cv.clientWidth-78)/n));if(step){offset=Math.max(0,offset+step);lastX=e.clientX;draw()}}};cv.onpointerup=cv.onpointercancel=e=>{points.delete(e.pointerId);lastX=points.size===1?[...points.values()][0][0]:null;lastDist=null};cv.onwheel=e=>{e.preventDefault();n=Math.max(15,Math.min(350,n+(e.deltaY>0?10:-10)));draw()};window.addEventListener('resize',draw);
$('tf').addEventListener('change',requestChartStudies);

let page916='chart',filter916='all';
const modeNames={safe:'보수적',normal:'균형',active:'공격적',scalp:'초단타'},statusNames={waiting:'체결 대기',open:'진행 중',TP:'익절',SL:'손절',unfilled:'미체결',timeout:'시간 종료',early:'조기 종료',invalid_entry:'진입 제외',gap:'데이터 누락',bootstrap_end:'연구 종료'},statusText=v=>statusNames[v]||v||'—',clock=v=>new Date(v).toLocaleTimeString('ko-KR',{timeZone:'Asia/Seoul',hour:'2-digit',minute:'2-digit',hour12:false});
async function refreshTerminal50(){
 try{
  const response=await fetch('/api/terminal-status',{cache:'no-store'});
  if(!response.ok)throw Error();
  const status=await response.json();
  $('terminalStatus50').innerHTML=kv('Bybit 데모',status.demo?'관리자 주문 가능':'연동 비활성')+
   kv('모의매매 원장',status.ledger_ok?'대조 정상':'수량·손익 대조 필요')+
   kv('모의 원장 백업',status.backup_error?'백업 확인 필요':status.backup_at?date(status.backup_at)+' KST':'백업 대기');
  $('demoPanel50').hidden=!status.demo;
 }catch(_){$('terminalStatus50').textContent='운영 상태 조회 지연'}
}
$('demoForm50').addEventListener('submit',async event=>{
 event.preventDefault();
 const action=event.submitter?.value||'list',ref=$('demoRef50').value.trim(),out=$('demoResult50');
 if(action==='place'&&!window.confirm('Bybit 데모 계정에 보호 주문이 포함된 지정가를 제출할까요?'))return;
 let password=window.prompt('관리자 비밀번호');
 if(password==null)return;
 const headers={'Content-Type':'application/json','X-SMC47':'demo',
  Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+password)))};
 password=null;
 for(const b of event.currentTarget.querySelectorAll('button'))b.disabled=true;
 try{
  const request=action==='list'?{headers}:{method:'POST',headers,
   body:JSON.stringify({action,ref,quantity:$('demoQty50').value.trim(),confirm:action==='place'})};
  const response=await fetch('/api/demo47',{...request,cache:'no-store'});
  if(!response.ok){out.textContent=await response.text();return}
  const data=await response.json();
  if(action==='list'){
   const candidates=(data.candidates||[]).map(r=>'<button type="button" class="linkbtn" data-demo-ref="'+esc(r.id)+'">'+
    esc(r.label+' · '+r.tf+'분 '+(r.side===1?'LONG':'SHORT'))+'</button>'+
    kv('선별 근거',r.evaluated+'건 · 비용 차감 평균 '+pct(r.mean))+
    kv('지정가 / TP / SL',[r.lim,r.tp,r.sl].map(v=>num(v)).join(' / '))).join('');
   const previous=(data.orders||[]).map(r=>{
    const o=r.observed?JSON.parse(r.observed):{};
    return kv(r.ref,r.status+' · '+date(r.created))+(o.closed?kv('종료 손익 · Bybit',o.closed.net+' USDT'):'');
   }).join('');
   out.innerHTML='<h3>성과 통과 후보</h3>'+(candidates||'<small>신규 후보 대기</small>')+
    '<h3>최근 데모 주문</h3>'+(previous||'<small>주문 기록 없음</small>');
  }else{
   if(data.ref)$('demoRef50').value=data.ref;
   out.innerHTML=kv('거래소 상태',data.status)+kv('누적 체결 BTC',data.filled||'—')+
    kv('보호 주문',data.protection===true?'거래소 확인':data.protection===false?'대조 필요':'포지션 확인 대기')+
    kv('진입 체결 수수료',Object.entries(data.fees||{}).map(([currency,v])=>v+' '+currency).join(' · ')||'대조 대기')+
    (data.closed?kv('종료 수수료',data.closed.exit_fee+' USDT')+kv('종료 손익 · Bybit',data.closed.net+' USDT'):'');
  }
 }catch(_){out.textContent='응답 지연 · 다시 제출하기 전에 주문 조회'}
 finally{for(const b of $('demoForm50').querySelectorAll('button'))b.disabled=false}
});
$('demoResult50').addEventListener('click',event=>{
 const button=event.target.closest('[data-demo-ref]');
 if(button)$('demoRef50').value=button.dataset.demoRef;
});
let toobitPaperState=null;
let bybitScoreState=null;
function renderBybitLive(p){
 $('bybitLiveStatus').innerHTML=kv('운영 상태',p.reason)+
  kv('실전 승인',p.armed?'기록됨':'OFF')+
  kv('계정·통합 성과', (p.credentials?(p.account_ready?'계정 대조 완료':'계정 대조 대기'):'키 연결 대기')+' · 통과 '+p.eligible+'개')+
  kv('데모 체결·재시작 대조',p.demo_verified?'확인':'대기')+
  (p.limits?.leverage?kv('승인 배율 / 증거금 / 일일 손실',p.limits.leverage+'배 / '+
    p.limits.max_margin+' USDT / '+(p.limits.daily_loss==null?'없음':p.limits.daily_loss+' USDT')):'')+
  (p.active?kv('실전 주문 원장',p.active.status+' · '+(p.active.notice||p.active.ref)):'');
}
async function refreshBybitLive(){
 try{
  const response=await fetch('/api/bybit-live',{cache:'no-store'});
  if(!response.ok)throw Error();
  renderBybitLive(await response.json());
 }catch(_){$('bybitLiveStatus').textContent='실전 상태 조회 지연'}
}
$('bybitLiveReview').onclick=async()=>{
 const pwd=window.prompt('관리자 비밀번호');
 if(pwd===null)return;
 try{
  const response=await fetch('/api/bybit-live?details=1',{cache:'no-store',
   headers:{Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+pwd)))}});
  if(!response.ok)throw Error();
  renderBybitLive(await response.json());
 }catch(_){$('bybitLiveStatus').textContent='승인 조건 조회 실패'}
};
$('bybitLiveStop').onclick=async()=>{
 const pwd=window.prompt('관리자 비밀번호');
 if(pwd===null)return;
 try{
  const response=await fetch('/api/bybit-live',{method:'POST',
   headers:{'Content-Type':'application/json','X-SMC50':'bybit-live',
    Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+pwd)))},
   body:JSON.stringify({enabled:false})});
  if(!response.ok)throw Error();
  renderBybitLive(await response.json());
 }catch(_){$('bybitLiveStatus').textContent='실전 신규 주문 중지 처리 실패'}
};
const paperStates={waiting:'지정가 대기',open:'모의 체결',TP:'익절',SL:'손절',timeout:'시간 종료',
 cancelled:'미체결 취소',unfilled:'미체결',gap:'자료 공백',ambiguous:'봉 안 순서 미확정'};
function renderBybitScoreStatus(p){
 bybitScoreState=p;
 const a=p.active;
 $('bybitScoreStatus').innerHTML=kv(p.symbol,p.enabled?'신규 모의 진입 ON':'신규 모의 진입 OFF')+
  kv('선별 상태',p.reason)+(a?kv('선별 모의 포지션',a.label+' · '+(a.side===1?'LONG':'SHORT'))+
  kv('진입 / TP / SL',[a.entry,a.tp,a.sl].map(v=>num(v,1)).join(' / ')):'')+
  (p.orders.length?'<details><summary>모의 거래 이력</summary>'+p.orders.map(r=>kv(r.label+' · '+date(r.at),
   (r.status==='waiting'?'확정봉 진입 대기':paperStates[r.status]||r.status)+' · '+pct(r.net))).join('')+'</details>':'')+
  '<small>신규 진입 KST 09–21시 · 지정 시각 뒤 첫 완전한 1분봉 · 15분간 TP/SL ±0.30% · 진입·청산 테이커 '+num(p.rate*100,3)+'%</small>';
 const b=$('bybitScoreToggle');
 b.textContent=p.enabled?'모의 신규 진입 끄기':'모의 신규 진입 켜기';
 b.disabled=false;
}
async function refreshBybitScore(){
 try{
  const response=await fetch('/api/bybit-score-paper',{cache:'no-store'});
  if(!response.ok)throw Error();
  renderBybitScoreStatus(await response.json());
 }catch(_){$('bybitScoreStatus').textContent='Bybit 모의 상태 조회 지연'}
}
$('bybitScoreToggle').onclick=async()=>{
 if(!bybitScoreState)return;
 const pwd=window.prompt('관리자 비밀번호');
 if(pwd===null)return;
 const button=$('bybitScoreToggle');
 button.disabled=true;
 try{
  const response=await fetch('/api/bybit-score-paper',{method:'POST',
   headers:{'Content-Type':'application/json','X-SMC50':'paper',Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+pwd)))},
   body:JSON.stringify({enabled:!bybitScoreState.enabled})});
  if(!response.ok)throw Error('설정 저장 실패 · HTTP '+response.status);
  renderBybitScoreStatus(await response.json());
 }catch(error){$('bybitScoreStatus').textContent=error.message}
 finally{button.disabled=false}
};
function renderToobitPaper(p){
 toobitPaperState=p;
 const a=p.active,q=p.stats||{};
 $('toobitPaperStatus').innerHTML=kv(p.symbol,p.connected?'Toobit 확정봉 연결':p.error||'확정봉 수신 대기')+
  kv('최근 확정 종가',p.asof?num(p.price,1)+' · '+date(p.asof)+' KST':'—')+
  kv('신규 모의 주문',p.enabled?'ON':'OFF')+
  kv('최근 7일 신호 / 평가 거래',(q.signals??0)+' / '+(q.trades??0)+'건')+
  kv('수수료 차감 평균',pct(q.mean))+
  (a?kv('현재 모의 주문',(a.side===1?'LONG':'SHORT')+' · '+(paperStates[a.status]||a.status))+
     kv('지정가 / TP / SL',[a.lim,a.tp,a.sl].map(v=>num(v,1)).join(' / ')):'')+
  ((p.history||[]).length?'<details><summary>모의 주문 이력</summary>'+
    p.history.map(r=>kv(date(r.created)+' · '+(r.side===1?'LONG':'SHORT'),
                       (paperStates[r.status]||r.status)+' · '+pct(r.net))).join('')+'</details>':'')+
  '<small>SMC 구역·대량 체결 흡수 후보 · Toobit 확정봉 평가 · 페이백 60% 가정</small>';
 const button=$('toobitPaperToggle');
 button.textContent=p.enabled?'모의 신규 진입 끄기':'모의 신규 진입 켜기';
 button.disabled=false;
}
async function refreshToobitPaper(){
 try{
  const response=await fetch('/api/toobit-paper',{cache:'no-store'});
  if(!response.ok)throw Error();
  renderToobitPaper(await response.json());
 }catch(_){$('toobitPaperStatus').textContent='Toobit 모의 상태 조회 지연'}
}
$('toobitPaperToggle').onclick=async()=>{
 if(!toobitPaperState)return;
 let password=window.prompt('관리자 비밀번호');
 if(password===null)return;
 const headers={'Content-Type':'application/json','X-SMC50':'paper',
  Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+password)))};
 password=null;
 $('toobitPaperToggle').disabled=true;
 try{
  const response=await fetch('/api/toobit-paper',{method:'POST',headers,
   body:JSON.stringify({enabled:!toobitPaperState.enabled})});
  if(!response.ok)throw Error('저장 실패 · HTTP '+response.status);
  renderToobitPaper(await response.json());
 }catch(error){$('toobitPaperStatus').textContent=error.message}
 finally{$('toobitPaperToggle').disabled=false}
};
setInterval(()=>{if(page916==='menu'){refreshToobitPaper();refreshBybitScore();refreshBybitLive()}},15000);
function go916(name){
 if(!$('page-'+name)||(marketCoin==='ETH'&&name==='menu'))return;
 page916=name;
 document.querySelectorAll('.page').forEach(e=>e.hidden=e.id!=='page-'+name);
 requestChartStudies();
 document.querySelectorAll('.nav button').forEach(e=>{
  const selected=e.dataset.go===name;
  e.setAttribute('aria-selected',String(selected));
  if(selected)e.setAttribute('aria-current','page');else e.removeAttribute('aria-current');
 });
 window.scrollTo(0,0);
 if(state)renderPage916(state);
 if(name==='chart')requestAnimationFrame(draw);
 if(name==='menu'){refreshTerminal50();refreshToobitPaper();refreshBybitScore();refreshBybitLive()}
}
document.querySelectorAll('[data-go]').forEach(e=>e.onclick=()=>go916(e.dataset.go));
document.querySelectorAll('[data-tf]').forEach(e=>e.onclick=()=>{$('tf').value=e.dataset.tf;document.querySelectorAll('[data-tf]').forEach(b=>b.setAttribute('aria-pressed',String(b===e)));$('tf').dispatchEvent(new Event('change'))});
const sources1211={smc_ml:'다중 SMC 기계학습',multi:'기존 다중 SMC',full:'전체 수급 연구',aux:'보조 연구',v10:'V10 독립 검증',v11:'V11 독립 검증'};
const time1211=v=>{if(v==null)return '—';const p=Object.fromEntries(new Intl.DateTimeFormat('en-US',{timeZone:'Asia/Seoul',month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).formatToParts(new Date(v)).map(x=>[x.type,x.value]));return p.month+'/'+p.day+' '+p.hour+':'+p.minute};

let fusionKey13='';
function render13(s){let z=s.fusion1300||{},q=z.quality||{},tf=$('perfTf1220').value,el=$('fusionCard13'),a=tf==='all'?Object.values(z.latest||{}).sort((x,y)=>y.created-x.created)[0]:z.latest?.[tf],key=[z.at,tf,s.connected].join(':');if(key===fusionKey13)return;fusionKey13=key;let f=a?.forecast||{},p=f.p||{},ns=f.n||{},side=a?.side===1?'LONG':a?.side===-1?'SHORT':'방향 대기',dir=a?.side===1?'상승':a?.side===-1?'하락':'방향',fresh=a&&Date.now()-a.created<Math.max(180000,a.tf*120000)&&Date.now()>=a.created-5000,verified=fresh&&a?.qualified&&q.ready&&s.connected;
const cell=(l,v,n,cl='')=>'<div><small>'+esc(l)+'</small><b class="'+cl+'">'+(v==null?'—':(100*v).toFixed(1)+'%')+'</b><small>'+esc(n)+'</small></div>';
let bars=[['가격 구조','structure'],['실제 수급','flow'],['유동성 분석','liquidity'],['상위 시간봉','higher'],['시장 국면','regime']].map(([l,k])=>{let v=a?.features?.[k];return '<div class="fusionbar13"><span>'+l+'</span><div><i style="width:'+ (v==null?0:Math.max(0,Math.min(100,100*v)))+'%"></i></div><b>'+ (v==null?'—':Math.round(v*100)+'%')+'</b></div>'}).join('');
el.innerHTML='<div class="titlebar"><h2 class="'+(a?.side===1?'pos':a?.side===-1?'neg':'')+'">'+esc(side)+' · 통합 AI</h2><span class="tag">'+(verified?'검증 후보':fresh?'연구 후보':a?'최근 기록':'표본 수집')+'</span></div><div class="perfsub1220">'+(a?esc(a.tf+'분 · '+(s.multi915?.strategies?.[a.strategy]||a.strategy)+' · '+time1211(a.created)+' KST'):'신규 신호부터 독립 사전 예측 기록')+'</div><div class="perfgrid1220 fusiongrid13">'+cell('초반 '+dir+' 확률',p.early,(ns.early||0)+'건')+cell('중반 '+dir+' 확률',p.mid,(ns.mid||0)+'건')+cell('TP 도달 확률',p.tp,(ns.tp||0)+'건')+'</div><div class="fusioncaption13">방향 일치도 · 규칙 점수 (확률 아님)</div>'+bars+'<div class="perfgrid1220 fusiongrid13">'+cell('예상 순수익',f.net,(f.net_n||0)+'건',f.net>0?'pos':f.net<0?'neg':'')+cell('손실 시 평균',f.loss,'비용 반영','neg')+'<div><small>검증 체결 표본</small><b>'+esc(f.net_n||0)+'회</b><small>'+esc(f.blocks==null?(f.days||0)+'일 관측':f.blocks+'개 시간 구간')+'</small></div></div>'+(a?'<div class="fusionplan13">지정가 '+num(a.lim,2)+' · TP '+num(a.tp,2)+' · SL '+num(a.sl,2)+'</div>':'')+'<div class="perfsub1220">1봉·3봉 방향은 사전 예측 이후 첫 전체 봉 시가 기준. TP·손익은 모의체결 조건부. 표본 20건 미만 미표시. 실거래 아님.</div>';
$('quality13').innerHTML='<div class="titlebar"><h2>데이터 품질</h2><span class="tag '+(q.ready?'pos':'')+'">'+(q.ready?'정상':'검증 대기')+'</span></div><div class="perfgrid1220">'+cell('틱 검증 정상률',q.rate,(q.ok||0)+' / '+(q.total||30)+'봉')+'<div><small>보조 수집</small><b>'+ (q.backup?'연결':'대기')+'</b><small>이중 연결</small></div><div><small>수급 1·3·5분</small><b class="fusioncoverage13">'+[1,3,5].map(h=>q.coverage?.[h]??0).join(' / ')+'</b><small>각 최근 4봉</small></div></div><div class="perfsub1220">'+esc(q.action||'수집 대기')+' · '+esc(Object.entries(q.counts||{}).map(([k,v])=>({ok:'엄격',anchored_open:'시가 앵커',missing:'미수집',ohlc_mismatch:'OHLC 불일치',volume_mismatch:'거래량 불일치',session_partial:'연결 공백',overflow:'한도 초과'})[k]||k).map((v,i)=>v+' '+Object.values(q.counts||{})[i]).join(' · '))+'</div>';
let duel=f.duel||{};$('duel13').innerHTML='<div class="perfsub1220">사전 예측 '+(z.counts?.total||0)+'건 · 경쟁 계획 '+(z.counts?.shadow||0)+'건 · 검증 후보 '+(z.counts?.qualified||0)+'건 · 방향 충돌 '+(z.counts?.conflicts||0)+'건</div>'+['early','mid','tp'].map((k,i)=>{let d=duel[k]||{};return '<div class="kv"><span>'+['초반','중반','TP'][i]+' 모델 경쟁</span><b>'+ (d.promoted?'개선 모델':'기준 모델')+' · '+(d.n||0)+'건</b></div><div class="perfsub1220">Brier '+num(d.base,4)+' → '+num(d.challenger,4)+' · '+(d.blocks==null?(d.days||0)+'일 관측':d.blocks+'개 시간 구간')+'</div>'}).join('')+'<div class="perfsub1220">독립 사전 평가 100건 이상, 서로 다른 6시간 구간 3개와 최근 성능 기준을 충족할 때 개선 모델을 사용합니다. 조건 미달 시 기준 모델 유지.</div>'+ (z.board||[]).filter(r=>tf==='all'||String(r.tf)===tf).slice(0,60).map(r=>'<div class="perfcard1220"><h3>'+esc(r.tf+'분 · '+r.strategy+(r.side===1?' LONG':r.side===-1?' SHORT':'')+' · '+r.regime+' · '+(r.tier==='flow'?'수급':'가격'))+'</h3><div class="perfsub1220">체결 '+r.n+'건 · 승률 '+pct(r.win)+' · 순수익 '+pct(r.net)+' · 초반 '+pct(r.early)+' · 중반 '+pct(r.mid)+'</div></div>').join('')+(z.error?'<div class="perfsub1220">'+esc(z.error)+'</div>':'');}

let perfKey1220='';
function perfCell1220(label,v,n,min=20){return '<div><small>'+esc(label)+'</small><b class="'+(n<min?'low1220':'')+'">'+(v==null?'—':(100*v).toFixed(1)+'%')+'</b><small>'+esc(n)+'건'+(n<min?' · 잠정':'')+'</small></div>'}
function perfGrid1220(a,min){return '<div class="perfgrid1220">'+perfCell1220('순수익 승률',a.win,a.n,min)+perfCell1220('초반 · 1봉',a.early,a.early_n,min)+perfCell1220('중반 · 3봉',a.mid,a.mid_n,min)+'</div>'}
function render1220(s){let p=s.performance1220||{},el=$('perfBoard1220'),tf=$('perfTf1220').value,kind=$('perfGroup1220').value,min=p.minimum||20,key=[p.at,tf,kind].join(':');if(perfKey1220===key)return;perfKey1220=key;let open=new Set([...el.querySelectorAll('details[open][data-perf]')].map(x=>x.dataset.perf));let main=['multi','live','full','aux_partial','aux_price'];let groups=(p.groups||[]).filter(g=>g.key!=='strict').filter(g=>kind==='all'||(kind==='main'&&main.includes(g.key))||(kind==='lab'&&g.key.startsWith('lab_'))||(kind==='validation'&&/^v1[01]_/.test(g.key))||(kind==='ai'&&g.key.startsWith('v12_')));$('perfAt1220').textContent=p.at?'30초 갱신':'대기';el.innerHTML=groups.map(g=>{let a=tf==='all'?g:g.frames?.[tf];if(!a)return '';let detail=(tf==='all'?(g.details||[]):[]).map(d=>'<div class="perfsub1220">'+esc(d.name)+'</div>'+perfGrid1220(d,min)).join('');let cls=g.classification&&tf==='all'?'<div class="perfsub1220">전체 수익 분류 적중률 '+pct(g.classification.accuracy)+' · '+g.classification.n+'건 · Brier '+num(g.classification.brier,4)+'</div>':'';return '<div class="perfcard1220"><h3>'+esc(g.name)+'</h3><div class="perfsub1220">'+esc(g.desc)+'</div>'+perfGrid1220(a,min)+'<div class="perfsub1220">평균 순수익 '+pct(a.net)+' · TP '+pct(a.tp)+' · 대기 '+a.pending+' / 제외 '+a.excluded+(a.truncated?' · 최근 표본 제한':'')+'</div>'+ (detail?'<details data-perf="'+esc(g.key)+'"><summary>가격·수급 분리</summary>'+detail+'</details>':'')+cls+'</div>'}).join('')+(p.error?'<div class="perfsub1220">성과 계산 오류: '+esc(p.error)+'</div>':'')||'<div class="empty">성과 데이터 대기</div>';for(let d of el.querySelectorAll('details[data-perf]'))d.open=open.has(d.dataset.perf);$('perfForecast1220').innerHTML='<div class="perfgrid1220">'+(p.forecasts||[]).map(a=>perfCell1220(a.h+'분 방향',a.accuracy,a.n,min)).join('')+'</div>'}
$('perfTf1220').onchange=$('perfGroup1220').onchange=()=>{if(state){render13(state);render1220(state)}};
function signalPerf1220(r){let k=r.source==='multi'?(r.live1212?'live':'multi'):r.source==='aux'?'aux_'+r.mode:r.source==='v10'?'v10_qualified':r.source==='v11'?'v11_qualified':r.source;let g=state?.performance1220?.groups?.find(x=>x.key===k),a=g?.frames?.[r.tf];if(!a)return '';let f=(v,n)=>v==null?'—':pct(v)+' ('+n+'건)';return '<div class="perfSig1220">엔진 과거 성과 · '+r.tf+'분 전체 전략<br>승률 '+f(a.win,a.n)+' · 초반 '+f(a.early,a.early_n)+' · 중반 '+f(a.mid,a.mid_n)+'</div>'}

function signal916(r,z){
 let col=r.side===1?'pos':'neg',label=sources1211[r.source]||'연구',tier=({flow:'수급 연구',price:'가격 연구',partial:'부분 수급'})[r.tier]||'', members=r.members||[r];
 let title=members.map(q=>z.strategies?.[q.strategy]||q.kind|| (q.source==='aux'?tier:label)).filter((v,i,a)=>a.indexOf(v)===i).join(' / ');
 let detail=members.map(q=>{let info=[];if(q.score!=null)info.push('점수 '+q.score+'/100');info.push((q.live1212?'기존 봉 AI TP':q.source==='smc_ml'?'TP 선도달 보정치':q.prob_kind==='profit'?'수익 확률':'AI TP')+' '+pct(q.p));if(q.source==='smc_ml')info.push('확률 보정 '+q.calibration_n+'건');if(q.live1212)info.push('실시간 TP 통계 '+(q.live_p==null?'표본 부족':pct(q.live_p))+' ('+q.live_n+'회)');if(q.grade)info.push(q.grade+'등급');if(q.competition_tag)info.push(({leader:'우선',challenger:'경쟁',research:'탐색'})[q.competition_tag]||q.competition_tag);return (members.length>1?(z.strategies?.[q.strategy]||label)+' · ':'')+info.join(' · ')}).map(x=>esc(x)).join('<br>');
 let entryLabel=r.entry!=null?'모의 체결가':'연구 기준가',entry=r.entry??(r.entry_kind==='next_open'?r.ref:r.lim);
 let moves=r.plan1212,moveText=moves?'목표 '+(moves.tp_move>=0?'+':'')+pct(moves.tp_move)+' · 손절 '+(moves.sl_move>=0?'+':'')+pct(moves.sl_move)+' (비용 전)':'';let liveText=r.live1212?'실시간 '+(r.live_verified?'틱 검증 완료':r.verified_status==='gap'||r.verified_status==='ambiguous'?'검증 제외':'잠정 관측 · 틱 검증 대기')+' · 기존 봉 평가: '+statusText(r.legacy_status)+(r.fill_at?' · 체결 '+time1211(r.fill_at):'')+(r.gap_reason1213?' · 제외 사유 '+r.gap_reason1213:''):'';
 let status=r.source==='smc_ml'&&r.status==='waiting'?'평가 대기':({ambiguous:'체결 순서 불명',AI_EXIT:'AI 종료',defense:'방어 종료',funding_unknown:'펀딩 미확인'})[r.status]||statusText(r.status);
 return '<div class="signal"><div class="sighead"><strong class="'+col+'">'+(r.side===1?'▲ 연구 LONG':'▼ 연구 SHORT')+'</strong><span class="tag">'+esc(r.tf)+'분</span><span class="tag">'+esc(status)+'</span><span class="right muted">'+esc(time1211(r.signal_close))+'</span></div><div style="margin-top:6px"><strong>'+esc(label)+'</strong>'+(title!==label?' · '+esc(title):'')+(tier&&title!==tier?' <span class="muted">· '+esc(tier)+'</span>':'')+'</div><div class="sigprices"><div><small>'+entryLabel+'</small><b>'+num(entry)+'</b></div><div><small>TP</small><b class="pos">'+num(r.tp)+'</b></div><div><small>'+(r.source==='v11'?'현재 SL':'SL')+'</small><b class="neg">'+num(r.sl)+'</b></div></div><div class="sigfoot">'+esc(moveText)+'</div><div class="sigfoot">'+detail+(r.net!=null?' · 순수익 '+esc(pct(r.net)):'')+(r.projected?' · 측정폭 목표':'')+'</div><div class="sigfoot">신호 봉 마감 KST'+(r.live1212?' · 신호 등록 이후 틱 모의평가':r.entry_kind==='next_open'?' · 다음 전체 봉 시가 모의평가':' · 기존 지정가 봉 평가')+(r.ref_reconstructed&&r.entry==null?' · 기준가: 저장 확정봉 종가':'')+(r.closed_at!=null?' · 종료 '+esc(time1211(r.closed_at)):'')+(r.exit!=null?' · 종료가 '+num(r.exit):'')+(r.selected?' · '+esc(r.selected):'')+(r.entry!=null&&r.entry_kind==='next_open'&&r.ref!=null?' · 기준가 '+num(r.ref):'')+'</div>'+(liveText?'<div class="sigfoot">'+esc(liveText)+'</div>':'')+signalPerf1220(r)+'</div>';
}
function rows916(s){return (s.signals1211||[]).filter(row=>row.source!=='strict')}
function groups1211(rows,limit=Infinity){let groups=new Map();for(let r of rows){let key=r.source==='multi'?JSON.stringify([r.source,r.s,r.tf,r.side,r.tier,r.status,r.lim,r.entry,r.tp,r.sl,r.net,r.closed_at,r.exit,r.projected,r.live1212,r.live_verified,r.verified_status,r.legacy_status]):r.id;if(!groups.has(key)){if(groups.size>=limit)continue;groups.set(key,{...r,members:[]})}groups.get(key).members.push(r)}return [...groups.values()]}
const signalDetails916=$('signalList').closest('details');
function lists916(s){
 const z=s.multi915||{},rows=rows916(s);
 if(page916==='signals'){
  if(signalDetails916&&!signalDetails916.open)return;
  const source=$('signalSource1211').value;
  const visible=groups1211(rows.filter(row=>(source==='all'||row.source===source)&&
   (filter916==='all'||(filter916==='closed'?!['waiting','open'].includes(row.status):row.status===filter916))));
  $('signalCount1211').textContent='최근 기록 '+visible.length+'개 카드 · 동일 다중 SMC 조건 묶음';
  $('signalList').innerHTML=visible.length?visible.map(row=>signal916(row,z)).join(''):'<div class="empty">해당 신호 없음</div>';
 }else if(page916==='chart'){
  const first=groups1211(rows,1)[0];
  $('latestSignal').innerHTML=first?signal916(first,z):'<div class="empty">아직 기록된 연구 신호 없음</div>';
 }else if(page916==='alerts'){
  $('alertSignals').innerHTML=groups1211(rows,5).map(row=>signal916(row,z)).join('')||'<div class="empty">기록 없음</div>';
 }
}
signalDetails916?.addEventListener('toggle',()=>{if(state&&signalDetails916.open&&page916==='signals')lists916(state)});
$('signalSource1211').onchange=()=>{if(state)lists916(state)};
document.querySelectorAll('[data-filter]').forEach(e=>e.onclick=()=>{filter916=e.dataset.filter;document.querySelectorAll('[data-filter]').forEach(b=>b.setAttribute('aria-pressed',String(b===e)));if(state)lists916(state)});
function instantContext1312(s){let a=s.instant1312||{},out='';let direction=x=>x===1?'상승':x===-1?'하락':x===0?'보합':'—';for(let tf of [1,3,5]){let q=a[tf];if(!q||q.mode==='strict')continue;let status=q.mode==='provisional'?'잠정 분석 중':q.mode==='stale'?'최신봉 수신 대기':'저장봉 부족';out+='<div class="compitem"><div class="sighead"><b>'+tf+'분 · '+status+'</b><span class="tag">독립 참고</span></div>'+kv('저장 관측 / 연속 / 누락',(q.n??0)+' / '+(q.continuous??0)+' / '+(q.missing??'—'))+kv('관측 구간 방향',direction(q.direction))+kv('최신 확정봉 변동',q.mode==='provisional'?pct(q.body):'—')+kv('최근 연속 구간 변동',q.mode==='provisional'?pct(q.move):'—')+kv('현재 실측가 / 마지막 종가',num(q.live)+' / '+num(q.close))+kv('과거 관측 범위',num(q.low)+' ~ '+num(q.high))+kv('과거 기준봉', (q.reference_n??0)+'봉 · '+(q.reference_end?date(q.reference_end):'—'))+kv('과거 구조 방향',direction(q.reference_trend))+kv('검증 체결 순비율',q.delta==null?'—':pct(q.delta)+' · '+q.flow_n+'봉')+(q.events||[]).map(x=>'<div class="muted">'+esc(x)+'</div>').join('')+'<small class="muted">'+esc(q.reason)+' · 승률 예측 아님 · 과거 범위는 공백 중 소진 여부 미확인</small></div>'}return out}
function render916(s){
 const z=s.multi915||{},r=s.research903||{},frames=s.frames||{};
 if(page916==='chart'){
  const cand=s.candles||[],f=s.forming,bar=f?{o:f[1],h:f[2],l:f[3],c:f[4]}:cand.at(-1),tail=cand.slice(-30),last=tail.at(-1),base=tail[0],change=base&&last&&base.o?(last.c/base.o-1):null;
  $('funding').textContent='펀딩 '+(s.market916?.funding==null?'—':(s.market916.funding*100).toFixed(4)+'%');
  $('change').textContent=change==null?'—':(change>0?'+':'')+pct(change);
  $('change').setAttribute('aria-label','최근 '+tail.length+'봉 변동률');
  $('change').className='change '+(change==null?'muted':change>=0?'pos':'neg');
  $('change').title='최근 '+tail.length+'개 확정봉 변동률 (24시간 아님)';
  $('change').dataset.label=tail.length+'봉 변동';
  $('ohlcs').innerHTML=bar?['시','고','저','종'].map((a,i)=>'<span>'+a+' <b>'+num([bar.o,bar.h,bar.l,bar.c][i],1)+'</b></span>').join('')+'<span>· '+(f?'진행봉':'확정봉')+'</span>':'';let min=Math.min(...tail.map(q=>q.c)),max=Math.max(...tail.map(q=>q.c));
  $('spark').innerHTML=tail.length>1?'<polyline fill="none" stroke="'+(change>=0?'#27d9b6':'#ff667c')+'" stroke-width="1.8" points="'+tail.map((q,i)=>(i*96/(tail.length-1)+2)+','+(33-(q.c-min)/Math.max(max-min,1)*30)).join(' ')+'"/>':'';
  $('modebadge').textContent=modeNames[z.mode]||'—';let active=z.active||[];let metrics=[['🔥 24시간 후보',z.day??'—'],['📍 모의 진행',active.filter(q=>q.status==='open').length],['🐋 3분 실제 체결',(r.flow_n??'—')+'/4'],['🧠 다중전략 종료',(z.stats||[]).reduce((a,q)=>a+(q.settled||0),0)]];
  $('summary').innerHTML=metrics.map(([a,b])=>'<div class="metric"><small>'+esc(a)+'</small><strong>'+esc(b)+'</strong></div>').join('');
 }
 if(page916==='chart'||page916==='scan'){
  let ready=[1,3,5].map(tf=>{let v=frames[tf]?.n??0,g=s.gaps922?.frames?.[tf]||{};return '<div class="readyrow"><b>'+tf+'분</b><div class="progress"><i style="width:'+Math.min(100,v/30*100)+'%"></i></div><small>'+ (v>=30?'준비 '+v:'연속 '+v+'/30')+'</small></div><div class="muted" style="font-size:12px;text-align:right;margin:0 0 8px">저장 '+esc(g.total??'—')+'봉 · '+(v>=30?'정규 분석 가능':s.instant1312?.[tf]?.mode==='provisional'?'잠정 분석 중 · 정규 복구 대기':'최신봉 수신 대기')+'</div>'}).join('');
  const instant=instantContext1312(s);
  if(page916==='chart'){
   $('homeReady').innerHTML=ready+instant;
  }else{
   $('scanReady').innerHTML=ready+instant+kv('확정 3분봉',(r.price_n??'—')+' / 40 이상');
   $('scanStatus').innerHTML=Object.entries(z.detail||{}).map(([k,v])=>kv(k+'분',v)).join('')+kv('스캔 오류',z.error||'없음');let gaps=s.gaps922||{};
   $('scanStatus').innerHTML+=kv('가격봉 보조 연결',gaps.backup?'연결':(gaps.backup_error||'대기'))+kv('자동 보완 (이번 실행)',(gaps.recovered??0)+'개')+kv('공식 과거 가격 복구',gaps.archive||'대기')+kv('기존 검증 DB 복구',(gaps.local_repaired??0)+'개'+(gaps.local_repair_error?' · '+gaps.local_repair_error:''))+[1,3,5].map(tf=>{let g=gaps.frames?.[tf]||{};return kv(tf+'분 저장 / 연속 / 누락', (g.total??'—')+' / '+(g.continuous??'—')+' / '+(g.missing??'—'))+(g.missing_times?.length?kv(tf+'분 최근 누락 시각',g.missing_times.map(x=>date(x)).join(' · ')):'')+(g.delayed?kv(tf+'분 최신봉','마감 데이터 수신 대기'):'')}).join('');
  }
 }
 if(page916==='menu'){
  $('modeinfo').textContent='적용: '+(modeNames[z.mode]||'—')+' · 수급 '+(z.threshold??'—')+'점 / 가격 '+(z.price_threshold??'—')+'점';
  $('systeminfo').innerHTML=kv('WebSocket',s.connected?'연결':'대기')+kv('REST',s.rest_error||'오류 없음')+kv('영구 저장소',s.storage?'마운트 확인':'확인 필요');
 }else if(page916==='alerts'){
  syncResearchAlerts(s.research_alerts);
  $('alertStatus').innerHTML=kv('텔레그램',s.telegram?'활성':'비활성')+Object.entries(s.notifications||{}).map(([k,v])=>kv(({sent:'전송 성공',pending:'전송 대기',failed:'전송 실패',expired:'만료'})[k]||k,v+'건')).join('')+(!Object.keys(s.notifications||{}).length?kv('전송 기록','없음'):'');
 }
 lists916(s);
}

const researchAlertInputs={rf:$('researchAlertRf'),reversal:$('researchAlertReversal'),multi:$('researchAlertMulti'),xgb:$('researchAlertXgb'),confluence:$('researchAlertConfluence'),external:$('researchAlertExternal'),harmonic:$('researchAlertHarmonic'),smc:$('researchAlertSmc'),absorb:$('researchAlertAbsorb'),ivwall:$('researchAlertIvwall'),heat_ai:$('researchAlertHeatAi'),turn:$('researchAlertTurn')};
const researchAlertDraft=new Set();
let researchAlertSaving=false;
function syncResearchAlerts(preferences){
  if(researchAlertSaving||!preferences)return;
  for(const [key,input] of Object.entries(researchAlertInputs)){
    if(typeof preferences[key]!=='boolean')continue;
    if(!researchAlertDraft.has(key))input.checked=preferences[key];
    input.disabled=false;
  }
  $('saveResearchAlerts').disabled=!researchAlertDraft.size;
}
for(const [key,input] of Object.entries(researchAlertInputs)){
  input.onchange=()=>{
    researchAlertDraft.add(key);
    $('saveResearchAlerts').disabled=false;
    $('researchAlertStatus').textContent='저장할 변경 사항이 있습니다.';
  };
}
$('researchAlertForm').onsubmit=async e=>{
  e.preventDefault();
  if(researchAlertSaving||!researchAlertDraft.size)return;
  let pw=prompt('관리자 비밀번호');
  if(pw===null)return;
  const button=$('saveResearchAlerts'),out=$('researchAlertStatus');
  researchAlertSaving=true;
  for(const input of Object.values(researchAlertInputs))input.disabled=true;
  button.disabled=true;
  try{
    const headers={'Content-Type':'application/json',Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+pw)))};
    pw=null;
    const payload=Object.fromEntries([...researchAlertDraft].map(key=>[key,researchAlertInputs[key].checked]));
    const response=await fetch('/api/research-alerts',{method:'POST',headers,body:JSON.stringify(payload)});
    if(response.status===401)throw Error('관리자 비밀번호를 확인해 주세요.');
    if(!response.ok)throw Error('연구 알림 설정을 저장하지 못했습니다.');
    const saved=await response.json();
    // An earlier state poll can still carry the preferences from before this save.
    stateRequest?.controller.abort();
    stateRequest=null;
    state.research_alerts=saved;
    researchAlertDraft.clear();
    out.textContent='연구 알림 설정을 저장했습니다.';
    refresh();
  }catch(error){
    out.textContent=error.message;
  }finally{
    pw=null;
    researchAlertSaving=false;
    syncResearchAlerts(state?.research_alerts);
  }
};
$('telegramCopyTest').onclick=async()=>{
  const btn=$('telegramCopyTest'),out=$('telegramCopyStatus');
  if(btn.disabled)return;
  let pw=prompt('관리자 비밀번호');if(pw===null)return;
  btn.disabled=true;out.textContent='전송 요청 중…';
  try{
    const headers={Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+pw)))};pw=null;
    const req=async(path,method)=>{const r=await fetch(path,{method,headers,cache:'no-store',signal:AbortSignal.timeout?AbortSignal.timeout(12000):undefined});if(!r.ok){const m={401:'관리자 비밀번호가 올바르지 않습니다.',400:'텔레그램 설정이 비활성입니다.',429:'1분 뒤 다시 테스트해 주세요.',404:'테스트 기록을 찾을 수 없습니다.'};throw Error(m[r.status]||'서버 요청 실패 (HTTP '+r.status+')');}return r.json()};
    const q=await req('/api/telegram-test','POST');
    out.textContent='전송 대기열 등록 완료 · 텔레그램 응답 확인 중…';
    for(let i=0;i<20;i++){
      await new Promise(resolve=>setTimeout(resolve,2500));
      const r=await req('/api/telegram-test?id='+encodeURIComponent(q.id),'GET');
      if(r.status==='sent'){out.textContent='✅ 텔레그램 API 전송 성공 · 앱에서 복사 버튼 3개를 확인하세요.';refresh();return;}
      if(r.status==='failed'||r.status==='expired'){out.textContent='❌ 전송 '+(r.status==='expired'?'만료':'실패')+' · 봇 설정과 텔레그램 연결을 확인하세요.';refresh();return;}
      out.textContent='전송 대기 중 · 시도 '+r.attempt+'회';
    }
    out.textContent='전송 요청은 등록됐지만 아직 결과가 확정되지 않았습니다. 위 전송 상태를 확인하세요.';
  }catch(e){out.textContent='⚠ '+(e.message||'요청 결과 확인 실패');}
  finally{pw=null;btn.disabled=false;}
};
function render920(s){const c=s.competition920||{},g=(c.groups||[]).find(g=>g.tf===Number($('compTf').value)&&g.tier===$('compTier').value),home=(c.groups||[]).filter(g=>g.tf===Number(s.tf)),names=s.multi915?.strategies||{};const leaders=home.filter(g=>g.leader).map(g=>(g.tier==='flow'?'수급 ':'가격 ')+(names[g.leader]||g.leader));if(page916==='chart'){$('compHome').textContent='🏆 전략 경쟁 · '+(leaders.length?leaders.join(' / '):'선두 선정 대기');return}if(!g){$('compBoard').textContent='데이터 대기';return}let met=(a,b)=>'<div><small>'+esc(a)+'</small><b>'+esc(b)+'</b></div>';let tags={leader:'🏆 선두',challenger:'경쟁 가능',research:'탐색 중'};$('compBoard').innerHTML='<div class="comphead '+(g.leader?'compwinner':'muted')+'">'+esc(g.leader?'🏆 '+names[g.leader]:'선두 선정 대기 · 탐색 계속')+'</div>'+g.entries.map(a=>'<div class="compitem"><div class="sighead"><strong>'+esc(a.label)+'</strong><span class="tag">'+esc(tags[a.tag])+'</span><small class="right">'+a.n+'건 / '+a.days+'일</small></div><div class="compgrid">'+met('평균 순수익',pct(a.net))+met('수익 거래율',pct(a.win))+met('보수 점수',pct(a.lower))+met('체결률',pct(a.fill))+met('손익계수',a.no_loss?'손실 없음':num(a.pf))+met('누적 낙폭*',pct(a.dd))+'</div><div class="compfoot">AI Brier '+esc(num(a.brier,3))+' ('+a.evaluated+'건) · TP '+esc(pct(a.tp))+' · 누락 '+a.gaps+'건</div></div>').join('')+'<small>* 순수익률 단순 누적 기준, 실제 계좌 낙폭 아님 · 보수 점수는 일별 평균의 변동성 차감값이며 확률 보장 아님</small>';$('compCohorts').innerHTML=(c.cohorts||[]).filter(a=>a.tf===g.tf&&a.tier===g.tier).map(a=>kv(tags[a.tag],a.settled+'/'+a.candidates+'건 · 평균 '+pct(a.net))).join('')||'<div class="empty">신규 분류 기록 없음</div>'}
$('compTf').onchange=$('compTier').onchange=()=>{if(state)render920(state)};


const names931={structure:'구조',sweep:'스윕',cvd:'CVD',zone:'OB/FVG',whale:'대량 체결',book:'호가'};
function safe931(x){return String(x??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
function bar931(n,color){return '<div class="d931bar"><i style="width:'+Math.max(0,Math.min(100,Number(n)||0))+'%;background:'+color+'"></i></div>'}

function render1200(s){let z=s.flow1200,el=$('flow1200');if(!z||!el)return;let f=z.frames||{},out='<small>V12.1 검증 수급 · 최근 4봉 / 수급 비율은 최근 최대 8개 관측봉</small>';for(let tf of [1,3,5,15,60,240]){let a=f[tf]||{},r=a.latest||{};out+=kv(tf+'분 · 체결 / 호가',(a.valid||0)+'/4 · '+(a.book||0)+'/4')+kv('엄격 / 시가 앵커 / 기존 3분',(a.strict||0)+' / '+(a.anchored||0)+' / '+(a.legacy||0))+kv('CVD 순비율 / OI 변화',pct(a.cvd)+' / '+pct(a.oi_change))+kv('순체결 누적 (BTC) / 펀딩',num(a.delta_total,3)+' / '+pct(r.funding))+kv('수급 관측 / 다이버전스', (a.scenario||'대기')+' / '+(a.divergence||'—'))+kv('대량 군집 매수 / 매도',num(r.cluster_buy,0)+' / '+num(r.cluster_sell,0)+' USDT')+kv('청산 관측 롱 / 숏',num(r.liq_long,0)+' / '+num(r.liq_short,0)+' USDT');}out+='<hr><small>동일 모의 후보 · 순수익 양수 확률 · 사전 예측 비교 (낮은 Brier 우수)</small>';for(let a of z.comparison||[])out+=kv(a.tf+'분 '+({price:'가격 AI',flow:'수급 AI',combined:'종합 AI'}[a.kind]),a.n+'회 · Brier '+num(a.brier,4)+' · 선별 '+(a.selected||0)+'회 / '+pct(a.selected_net));out+=kv('평가 대기 / 제외',z.pending+' / '+(z.comparison_excluded||0))+kv('동일 매매 계획 제외',z.duplicate_plans||0)+kv('사전 예측 없이 기한 종료',z.comparison_skips?.due_elapsed_no_prediction||0)+kv('오류',z.error||'없음');for(let [k,v] of Object.entries(z.comparison_waiting||{}))out+=kv(safe931(k),v+'건');out+='<hr><small>V12.1 체결 검증 사유 · 신규 기록</small>';for(let q of z.quality1210||[])out+=kv(safe931(q.kind)+' · '+safe931(q.grade),q.n+'봉');for(let a of z.active||[])out+=kv(a.tf+'분 '+(a.side===1?'LONG':'SHORT')+' · '+a.strategy,a.warning);el.innerHTML=out;}
function render111(s){let z=s.stability111;if(!z)return;let el=$('stability111');if(!el){let target=$('perfDiagnostics1220')||$('page-scan');if(!target)return;let a=document.createElement('article');a.innerHTML='<details><summary>🛡️ V11.1 수집 안정성 · 분리 검증</summary><div id="stability111"></div></details>';target.appendChild(a);el=$('stability111')}let out=kv('저장 모드',z.disk_mode)+kv('메인 / 보조 재접속',z.reconnects+' / '+z.backup_reconnects)+kv('재접속 대기',z.backoff+' / '+z.backup_backoff+'초')+kv('수신 큐 최대 / 초과',z.queue_peak+' / '+z.queue_overflow)+kv('수신 처리 지연',z.delay_ms+'ms')+kv('루프 지연 / 최대',z.loop_lag+' / '+z.loop_peak+'ms')+kv('전략 / API 계산 시간',z.scan_ms+' / '+z.state_ms+'ms')+kv('호가 재동기화',z.book_resets+'회 · '+(z.book_error||'—'));for(let r of z.clusters||[])out+=kv('체결 군집 '+date(r.s),r.status==='ok'?num(r.buy,0)+' / '+num(r.sell,0)+' USDT':r.status);for(let r of z.forecasts||[])out+=kv(r.policy+' · '+r.n+'건 TP / SL / 수익 Brier',[r.tp_brier,r.sl_brier,r.profit_brier].map(v=>num(v,4)).join(' / '));el.innerHTML=out+'<small>동일 ms·방향 체결 합산은 주문자 식별이 아님 · 과거 학습 라벨 유지 · 신규 분리 검증</small>'}
function render1100(s){let z=s.v1100||{},c=z.counts||{},f=z.fees||{},ex=z.excluded||{},t=z.tape||[],p=v=>v==null?'—':(v*100).toFixed(3)+'%';let tr=s.tape1213||{},tc=tr.counts||{};let a=kv('V12.1.3 보조 틱 수집',tr.backup?'연결':'대기')+kv('검증 재시도 대기',tr.retry??0)+kv('보조 틱 기여 / 재검증 복구',(tc.backup_contributed??0)+' / '+(tc.retry_recovered??0))+Object.entries(tc).filter(([k])=>!['backup_contributed','retry_recovered'].includes(k)).map(([k,v])=>kv('신규 틱 · '+k,v+'봉')).join('')+kv('👑 독립 검증 후보',z.qualified??0)+kv('연구 후보 / 체결 평가', (z.signals??0)+' / '+(Object.values(c).reduce((a,b)=>a+b,0)-(c.open||0)-(c.waiting||0)))+kv('검증 완료 체결 1분봉',t.find(x=>x.status==='ok')?.n??0)+kv('진행 / 대기',(c.open??0)+' / '+(c.waiting??0))+kv('모형 비용 (메이커 / 테이커 / 슬리피지)',p(f.maker)+' / '+p(f.taker)+' / '+p(f.slip))+kv('저장 여유 / 신규 기록', (z.free_mb??'—')+' MB · '+(z.storage_ok?'정상':'공간 보호 중지'))+kv('저장봉 1 / 3 / 5분', [1,3,5].map(i=>z.saved?.[i]??0).join(' / '))+kv('평가 제외',Object.entries(ex).map(([k,v])=>k+' '+v).join(' · ')||'없음')+kv('실패 기억',Object.entries(z.failures||{}).map(([k,v])=>k+' '+v).join(' · ')||'없음')+kv('비용 설정',z.cost_changed?'기존 학습 비용 기준 유지':'고정 학습 기준')+kv('오류',z.error||'없음');for(let item of (tr.recent_failures||[]).slice(-4).reverse())a+=kv('미검증 체결 · '+clock(item.s),item.grade+' · 주/보조 '+item.main+' / '+item.backup+'틱');for(let link of (tr.links||[]).slice(-4).reverse())a+=kv('구독 '+(link.source==='main'?'주':'보조')+' · '+clock(link.at),link.connected?'연결':'해제');let funding=z.funding42||{}, fundingNames={main:'주 WebSocket',backup:'보조 WebSocket',rest:'Bybit REST',ticker_retry:'펀딩 티커 재연결'};a+=kv('마지막 펀딩 비용 관측',funding.latest_observed?clock(funding.latest_observed):'—');for(let [source,d] of Object.entries(funding.sources||{})){let counters=d.counts||{},fails=Object.entries(counters).filter(([k])=>!['requests','received','validated','saved'].includes(k)).map(([k,n])=>k+' '+n).join(' · ');a+=kv(fundingNames[source]||source,'수신 '+(counters.received??0)+' · 검증 '+(counters.validated??0)+' · 저장 '+(counters.saved??0)+(fails?' · '+fails:''));}a+='<small>실제 공개 체결 순서 · 지정가 교차 체결 가정 · 펀딩 추정 · 실거래 없음</small>';for(let q of z.stats||[]){let st=q.stat||{};a+='<div class="compitem"><div class="sighead"><strong>'+(q.policy==='adaptive'?'ATR 방어 모델':'기준 모델')+'</strong><span class="tag">'+(q.tier==='flow'?'수급':'가격')+'</span><small class="right">'+(q.ready?'검증 가능':'탐색')+'</small></div>'+kv('독립 표본 / 관측일',(st.n??0)+' / '+(st.days??0))+kv('후보당 순수익 / 수익 거래율',p(st.net)+' / '+p(st.win))+kv('확률 오차 / 기준',num(q.brier,4)+' / '+num(q.baseline,4))+kv('최근 성능 저하',q.drift?'감지':'미감지')+'</div>'}for(let [k,v] of Object.entries(z.comparison||{}))a+=kv((k==='flow'?'수급':'가격')+' 개선 모델 비교',p(v.net)+' · '+(v.n??0)+'건 · '+(v.ready?'우위 검증':'검증 중'));for(let q of z.risks||[])a+=kv((q.side===1?'🟢 LONG':'🔴 SHORT')+' · '+q.tf+'분',p(q.net)+' · SL 거리 '+p(q.risk));$('v1100').innerHTML=a}
function render1000(s){let el=$('v1000'),z=s.v1000||{},h=z.history||{},f=v=>v==null?'—':(v*100).toFixed(3)+'%',n=v=>v==null?'—':Number(v).toFixed(3);let a=kv('장기 저장봉 / 목표',(h.n??0).toLocaleString()+' / '+(h.target??525600).toLocaleString())+kv('독립 확인 수급 / CSV 단독',(h.flow??0)+' / '+(h.archive_only??0))+kv('데이터 구간',h.first?date(h.first)+' ~ '+date(h.last):'대기')+kv('장기 DB',h.bytes?((h.bytes/1048576).toFixed(1)+' MB / 100 MB'):'대기')+kv('수집 상태',safe931(z.job||'대기'))+kv('수집 오류',safe931(z.error||h.error||'없음'))+kv('REST 재시도',h.rest_retry>Date.now()?date(h.rest_retry):'가능')+kv('CSV 재시도',h.archive_retry>Date.now()?date(h.archive_retry):'가능')+kv('CSV 실패 날짜',Object.keys(h.archive_failures||{}).length+'개')+kv('재생 후보 / 범위',(z.samples??0)+' / '+(z.replay_days??7)+'일')+kv('모델 시점',z.generated?date(z.generated):'학습 대기')+kv('독립 검증 후보 누적',z.qualified??0)+kv('TV 외부 참고 신호',z.webhooks??0)+'<small>365일 수집 목표 · 실제 학습은 최근 7~30일 · 과거/실시간 독립 검증 · 자동 주문 없음</small>';let ds=(k,t,b)=>'<details data-v10="'+k+'"><summary>'+t+'</summary>'+b+'</details>';let b='';for(let q of z.folds||[]){b+='<div class="d931card">'+kv('학습 / 검증 / 테스트',q.train+' / '+q.validation+' / '+q.test)+kv('테스트 종료',date(q.test_end))+kv('Brier / 기준',n(q.brier)+' / '+n(q.baseline))+kv('적응형 평균 순수익',f(q.adaptive?.net));for(let [k,v] of Object.entries(q.policies||{}))b+=kv(safe931(k),f(v.net)+' · '+v.n+'건');b+='</div>'}a+=ds('fold','📊 워크포워드 및 독립 백테스트',b||'과거 표본 수집 중');b='';for(let q of z.experts||[])b+=kv(safe931(q.name),q.n+'회 · 가중치 '+n(q.weight));a+=ds('expert','🤖 전문 모델 및 앙상블',b||'학습 대기');b='';for(let k of ['price','flow']){let q=z.test?.[k]||{},v=z.live?.[k]||{};b+='<div class="d931card"><b>'+safe931(k)+'</b>'+kv('과거 검증',q.ready?'기준 충족':'미충족')+kv('과거 표본 / 순수익',(q.n??0)+' / '+f(q.net))+kv('실시간 검증',v.ready?'기준 충족':'미충족')+kv('실시간 표본 / 일수',(v.n??0)+' / '+(v.days??0))+kv('순수익 / 손익계수',f(v.net)+' / '+n(v.pf))+kv('Brier / 기준',n(v.brier)+' / '+n(v.baseline))+kv('선별군 실시간 표본',(v.screened?.n??0)+'건 · '+(v.screened?.ready?'기준 충족':'미충족'))+kv('성능 저하',v.drift?'경고':'관측 대기 또는 없음')+'</div>'}a+=ds('live','🏆 실시간 독립 검증 및 성능 저하',b);b='';for(let q of z.risk||[])b+=kv(q.tf+'분 '+(q.side===1?'LONG':'SHORT')+' '+safe931(q.strategy),safe931(q.status)+' · '+f(q.net))+kv('SL / TP 거리',f(q.stop_distance)+' / '+f(q.target_distance));a+=ds('risk','🛡️ 모의 포지션 위험 관측',b||'실시간 가격 또는 진행 포지션 없음');let open=new Set([...el.querySelectorAll('details[open][data-v10]')].map(q=>q.dataset.v10));el.innerHTML=a;for(let d of el.querySelectorAll('details[data-v10]'))d.open=open.has(d.dataset.v10)}

function render940(s){let el=$('lab940'),z=s.lab940||{},names=z.policies||{},f=v=>v==null?'—':(v*100).toFixed(2)+'%',n=v=>v==null?'—':Number(v).toFixed(3);let h=kv('연구 후보',z.signals??0)+kv('상태',z.error?safe931(z.error):'독립 모의 검증')+'<p class="muted">동일 후보의 기준 모델과 개선 모델 비교 · 미체결 0% 포함 · 누락 제외 · 실제 주문 없음</p>';for(let a of z.board||[]){h+='<div class="d931card"><b>'+safe931(names[a.policy])+'</b>'+kv('비교 표본 / 관측일',a.n+' / '+a.days)+kv('평균 순수익 / 기준',f(a.net)+' / '+f(a.base))+kv('기준 대비 개선',f(a.delta))+kv('일별 보수 개선값',f(a.delta_lower))+kv('체결률 / 손익계수',f(a.fill)+' / '+n(a.pf))+kv('단순 누적 낙폭',f(a.dd))+kv('검증',a.policy==='reference'?'기준':a.eligible?'개선 후보 · 모의 검증':'표본 또는 성과 부족')+'</div>'}let details=(key,title,body)=>'<details data-lab="'+key+'"><summary>'+title+'</summary>'+body+'</details>';let b='';for(let a of z.reviews||[])b+=kv(safe931(a.tag),a.n+'건 · '+f(a.net))+kv('관측 MFE / MAE',f(a.mfe)+' / '+f(a.mae));h+=details('review','📉 기존 거래 실패 관측',b||'종료 기록 대기');b='';for(let a of z.models||[])b+=kv(a.tf+'분 · '+safe931(a.tier),a.n+'회 학습');for(let a of z.predictions||[])b+=kv(a.tf+'분 Brier / 누적 기준',n(a.brier)+' / '+n(a.baseline)+' ('+a.n+'건)');h+=details('model','🧠 학습 및 예측 검증',b||'학습 대기');b='';for(let a of z.memory||[])b+=kv(a.tf+'분 '+safe931(a.strategy)+' · '+safe931(a.regime),a.n+'건 · 손실 '+f(a.rate));h+=details('memory','🔁 반복 손실 기억',b||'학습 대기');b='';for(let a of z.active||[]){let c=JSON.parse(a.context);b+='<div class="d931card"><b>'+a.tf+'분 · '+(a.side===1?'LONG':'SHORT')+' · '+safe931(a.strategy)+'</b>'+kv('선택 모델',safe931(names[a.actual]||'검증상 제외 실험'))+kv('전략 가중치 / 보정 점수',n(c.strategy_weight)+' / '+n(c.weighted_score))+kv('상태',a.next_exit?'다음 봉 종료 예정':a.status==='open'?'모의 유지':'체결 대기')+kv('진입 / TP / SL',num(a.entry??a.lim)+' / '+num(a.tp)+' / '+num(a.sl))+kv('상위 구조 / 수급 합의',n(c.align)+' / '+n(c.flow_align))+kv('학습 수익 확률',a.prior_n>=40?f(a.p):'표본 부족')+kv('관측 MFE / MAE',f(a.mfe)+' / '+f(a.mae))+'</div>'}h+=details('active','🎯 개선 모델 포지션',b||'진행 없음');let open=new Set([...el.querySelectorAll('details[open][data-lab]')].map(x=>x.dataset.lab));el.innerHTML=h;for(let d of el.querySelectorAll('details[data-lab]'))d.open=open.has(d.dataset.lab)}

function render931(s,tf){let el=$('diag931'),z=s.diagnostics931||{},a=z.frames?.[tf];if(!a||!a.ready){el.innerHTML='<div class="d931card">'+safe931(z.errors?.[tf]||a?.reason||'분석 대기')+' · '+(a?.n??0)+'/30</div>';return}
// Preserve expanded details across the three-second refresh.
let open=new Set([...el.querySelectorAll('details[data-key][open]')].map(q=>q.dataset.key));let sides=a.sides||[],st=a.strength||[],last=st.at(-1)||{},old=st.length>4?st.at(-5):null;
let cards='<div class="d931row"><b>📊 방향 근거 점수</b><small>'+date(a.s)+' 봉</small></div><div class="summary">'+sides.map(q=>'<div class="metric d931side"><small>'+(q.side===1?'🟢 LONG':'🔴 SHORT')+'</small><strong class="'+(q.side===1?'pos':'neg')+'">'+q.score+'<small>/100</small></strong>'+bar931(q.score,q.side===1?'#26d2b2':'#ff667b')+'<small>관측 범위 '+q.coverage+'% · 사전 경보 '+q.warnings+'개</small></div>').join('')+'</div><small>규칙 기반 근거 점수 · 승률/AI 확률 아님 · 미측정은 가점 없음 · '+safe931(a.reason)+'</small>';
let warnings=sides.flatMap(q=>q.strategies.filter(r=>r.warning).map(r=>({side:q.side,...r})));cards+='<div class="d931card"><div class="d931row"><b>⚡ 사전 경보</b><span class="d931warn">'+warnings.length+'개</span></div>'+(warnings.length?warnings.map(r=>'<div class="d931muted">'+(r.side===1?'LONG':'SHORT')+' · '+safe931(r.label)+' · '+safe931(r.reason)+'</div>').join(''):'<small>현재 확인된 근접 조건 없음</small>')+'<small>확정봉 기준 한 조건 미충족 · 실제 신호와 별도</small></div>';
cards+='<div class="d931card"><b>💧 미소진 유동성 거리</b><div class="d931muted">기준가 '+num(a.ref)+'</div>'+(a.liquidity||[]).map(r=>'<div class="d931row"><span class="'+(r.side===1?'pos':'neg')+'">'+(r.side===1?'▲':'▼')+' '+num(r.price)+'</span><small>'+num(r.distance)+' · '+pct(r.pct)+' · '+num(r.atr,2)+' ATR</small></div>').join('')+'</div>';
cards+='<div class="d931card"><b>🐋 매집·분산 추적</b>'+kv('매집 / 분산 강도',(last.acc==null?'미측정':num(last.acc,1))+' / '+(last.dist==null?'미측정':num(last.dist,1)))+kv('최근 수급 관측',(last.n??0)+'/4봉')+kv('CVD / 대량 순비율',pct(last.cvd)+' / '+pct(last.whale))+kv('4봉 전 대비 CVD',old?.cvd==null||last.cvd==null?'미측정':num((last.cvd-old.cvd)*100,2)+'%p')+'<details data-key="strength"><summary>최근 8개 관측 구간</summary><div class="d931strength">'+st.map(r=>'<div><small>'+new Date(r.s).toLocaleTimeString('ko-KR',{hour:'2-digit',minute:'2-digit',hour12:false,timeZone:'Asia/Seoul'})+'</small><div>'+pct(r.cvd)+'</div><small>'+r.n+'/4</small></div>').join('')+'</div></details><small>강도는 전체 수급 4봉에서만 계산하는 규칙값 · 큰손 의도 확인 불가</small></div>';
for(let q of sides){let side=q.side===1?'LONG':'SHORT',color=q.side===1?'#26d2b2':'#ff667b';cards+='<details data-key="'+side+'"><summary>'+(q.side===1?'🟢':'🔴')+' '+side+' 전략별 조건 · '+q.strategies.filter(r=>r.trigger).length+'/10 이벤트</summary><div class="d931card"><small>'+Object.keys(names931).map(k=>names931[k]+' '+(q.known[k]?q.components[k]:'—')).join(' · ')+'</small>'+q.strategies.map(r=>'<div class="d931card"><div class="d931row"><b>'+safe931(r.label)+'</b><span class="'+(r.warning?'d931warn':r.status==='후보 기록됨'?'pos':'d931muted')+'">'+safe931(r.status)+'</span></div>'+bar931(r.progress,color)+'<div class="d931row"><small>조건 '+r.passed+'/'+r.total+' · 미측정 '+r.missing+'</small><small>'+(r.score==null?'':r.score+'/'+r.threshold+'점 · '+(r.tier==='flow'?'수급':'가격'))+'</small></div><div class="d931checks">'+r.checks.map(c=>'<span class="d931chip '+(c.ok===true?'pos':c.ok===null?'d931muted':'neg')+'">'+(c.ok===true?'✓ ':c.ok===null?'? ':'× ')+safe931(c.name)+'</span>').join('')+'</div><small>'+safe931(r.reason)+'</small>'+(r.model_n==null?'':'<div class="d931muted">AI 학습 '+r.model_n+'회 · '+(r.model_p==null?'확률 미측정':'TP 추정 '+pct(r.model_p)+' (검증 별도)')+'</div>')+'</div>').join('')+'</div></details>'}
el.innerHTML=cards;for(let d of el.querySelectorAll('details[data-key]'))d.open=open.has(d.dataset.key);
}

const regimes930={up:'상승 추세',down:'하락 추세',range:'횡보',transition:'구조 전환',volatile:'고변동 혼조',unknown:'데이터 대기'};
function render930(s){let z=s.market930||{},tf=Number($('marketTf930').value),tier=$('marketTier930').value,a=z.frames?.[tf]||{},v=a.votes,home=z.frames?.[s.tf];if(page916==='chart'){$('marketHome930').textContent='🧠 시장 국면 · '+(regimes930[home?.regime]||'분석 대기');return}if(page916==='menu'){let grade=$('grade930');if(!grade.dataset.dirty)grade.value=z.grade||'C';$('gradeInfo930').textContent='현재 적용: '+(z.grade||'C')+' 이상 · 모든 연구 신호 저장';return}
render931(s,tf);let vote=v?'<div class="summary"><div class="metric"><small>🟢 LONG 근거군</small><strong class="pos">'+v.long+'</strong></div><div class="metric"><small>🔴 SHORT 근거군</small><strong class="neg">'+v.short+'</strong></div></div>'+kv('양방향 충돌 근거군',v.conflict)+kv('LONG 전략',v.long_strategies.map(k=>s.multi915.strategies[k]||k).join(' · ')||'없음')+kv('SHORT 전략',v.short_strategies.map(k=>s.multi915.strategies[k]||k).join(' · ')||'없음'):'<div class="empty">해당 확정봉 전략 스캔 대기</div>';
$('market930').innerHTML=kv('시장 국면',regimes930[a.regime]||'대기')+kv('확정봉 / 수급 관측',(a.n??0)+' / '+(a.flow_n??0)+'봉')+vote+kv('🐋 대량 체결 순비율',pct(a.whale))+kv('대량 매수 / 매도 (BTC)',num(a.large_buy)+' / '+num(a.large_sell))+kv('매집·분산 후보',a.accumulation||'미측정')+kv('실제 체결 순비율',pct(a.cvd))+kv('호가 불균형',pct(a.book))+kv('흡수 후보',(a.absorption||[]).map(x=>x===1?'LONG':'SHORT').join(' / ')||'미확인')+kv('상단 미소진 유동성',(a.above||[]).map(x=>num(x)).join(' · ')||'없음')+kv('하단 미소진 유동성',(a.below||[]).map(x=>num(x)).join(' · ')||'없음')+'<small>유동성은 거리순 관측 후보이며 도달 순서나 큰손의 의도는 확인할 수 없음.</small>'+kv('분석 오류',z.error||'없음');
let b=(z.boards||[]).find(q=>q.tf===tf&&q.tier===tier);$('rank930').innerHTML=b?b.entries.map((q,i)=>kv((i===0&&q.eligible?'🏆 ':'')+q.label,q.n+'건 / '+q.days+'일 · '+pct(q.net)+(q.eligible?' · 경쟁 가능':' · 탐색'))).join(''):'<div class="empty">국면별 표본 대기</div>';$('grades930').innerHTML=(z.grades||[]).map(q=>kv(q.grade+'등급',q.settled+'/'+q.candidates+' 종료 · '+pct(q.net))).join('')||'<div class="empty">새 등급 신호 대기</div>';
$('forecast930').innerHTML=kv('유사 패턴 저장',z.feature_n??0)+(z.forecasts||[]).map(q=>{let p=q.stale?null:q.p;return '<div class="compitem"><div class="sighead"><strong>'+q.h+'분 후</strong><span class="tag">'+(q.tier==='flow'?'수급':'가격')+' 연구</span><small class="right">'+(q.n??0)+' 사례</small></div>'+(p?'<div class="compgrid"><div><small>상승</small><b class="pos">'+pct(p[2])+'</b></div><div><small>중립</small><b>'+pct(p[1])+'</b></div><div><small>하락</small><b class="neg">'+pct(p[0])+'</b></div></div>':'<div class="empty">'+(q.stale?'최신 확정봉 예측 대기':'유사 사례 부족')+'</div>')+kv('실시간 평가 / 정확도',q.evaluated+'건 · '+pct(q.accuracy))+kv('Brier / 기준',num(q.brier,3)+' / '+num(q.base_brier,3))+'</div>'}).join('');let route=z.route||{},p=route.stale?null:route.p;$('route930').innerHTML=(route.stale?'<div class="empty">최신 양방향 유동성 후보 대기</div>':kv('상단 / 하단',num(route.up)+' / '+num(route.down))+kv('유사 사례',route.n??0)+(p?kv('상단 먼저 / 하단 먼저',pct(p[0])+' / '+pct(p[1]))+kv('미도달 / 동봉 모호',pct(p[2])+' / '+pct(p[3])):'<div class="empty">유사 사례 부족</div>'))+kv('실시간 검증 / Brier',(route.evaluated??0)+'건 · '+num(route.brier,3))+'<small>1분봉으로 관측한 첫 도달 · 같은 봉에서 양쪽에 닿으면 순서 미확정 · 거래 수익률과 무관</small>'}
$('marketTf930').onchange=$('marketTier930').onchange=()=>{if(state)render930(state)};
$('grade930').onchange=()=>{$('grade930').dataset.dirty='1'};$('saveGrade930').onclick=async()=>{let pw=prompt('관리자 비밀번호');if(pw===null)return;try{let r=await fetch('/api/grade930',{method:'POST',headers:{'Content-Type':'application/json',Authorization:'Basic '+btoa(unescape(encodeURIComponent('admin:'+pw)))},body:JSON.stringify({grade:$('grade930').value})});if(!r.ok)throw Error();delete $('grade930').dataset.dirty;refresh()}catch(e){alert('설정 저장 실패')}};
function render20(s){let z=s.terminal20||{},el=$('terminal20Body'),home=$('terminal20Home');if(!el)return;let tf=Number(s.tf),f=[1,3,5].includes(tf)?tf:3,board=z.forecast||{},q=z.quality||{},pr=z.profile||{},pol=z.policy||{},p=pol.policies||{},sel=h=>board[f+':'+h]||{},fresh=h=>z.connected?sel(h).p:null,fmt=x=>pct(x),v=h=>{let a=sel(h),x=fresh(h),g=a.progress||{},b=a.board?.research||{},stage={verified:'독립 검증 통과',historical:'시간순 검증 · 실시간 대기',warmup:'초기 연구 추정',baseline:'과거 빈도 (예측 아님)',degraded:'성능 경고 · 연구 전용',waiting:'예측 대기'}[a.stage]||'예측 대기';return '<div class="v20tile"><small>'+h+'분 방향 · '+stage+'</small><strong class="'+(x==null?'':x>.5?'pos':x<.5?'neg':'')+'">'+(x==null?'—':x===.5?'균형 50%':(x>.5?'상승 ':'하락 ')+fmt(Math.max(x,1-x)))+'</strong><small>상승 '+fmt(x)+' / 하락 '+fmt(x==null?null:1-x)+'</small><small>학습 '+(g.n||0)+'/100 · '+esc(g.source==='live'?'실시간 확정':g.source==='history'?'과거 확정봉':'표본 수집')+'</small><div class="v201bar"><i style="width:'+Math.min(100,g.n||0)+'%"></i></div><small>연구 평가 '+(b.n||0)+'건 · 적중 '+fmt(b.accuracy)+'</small><small>선별 검증 '+(a.board?.selected?.n||0)+'/100</small><small>'+esc(a.reason||'학습 대기')+'</small></div>'},rows=(z.levels||[]).map(a=>'<tr><td class="'+(a.side===1?'neg':'pos')+'">'+(a.side===1?'저항 ':'지지 ')+num(a.price,1)+'</td><td>'+a.strength+'/5</td>'+[5,15,30,60].map(h=>'<td>'+fmt(a.horizons?.[h]?.hit)+'</td>').join('')+'</tr>').join(''),lev=rows?'<div class="v20scroll"><table class="v20table"><thead><tr><th>레벨</th><th>강도</th><th>5분</th><th>15분</th><th>30분</th><th>60분</th></tr></thead><tbody>'+rows+'</tbody></table></div>':'<div class="v20note">유효 지지·저항 후보 대기</div>',lab=z.connected?'': '<div class="v20note">실시간 연결 미확인 · 현재 방향 확률 숨김</div>';if(page916==='chart'&&home){home.innerHTML='<div class="v20title"><h3>V20 지지·저항 도달 통계</h3><small>최소 30건</small></div>'+lev+'<div class="v20note">확정봉 거리 유사 사례 · 도달 확률은 반등 확률과 다름</div>'}
if(page916!=='scan')return;
let key=[z.at,tf,z.connected,JSON.stringify(Object.values(board).map(a=>[a.p,a.stage,a.reason])),JSON.stringify(z.levels||[])].join(':');if(el.dataset.key===key)return;el.dataset.key=key;let opened=new Set([...el.querySelectorAll('details[open]')].map(x=>x.dataset.k));let names={price:'가격 AI',structure:'구조 AI',combined:'종합 AI',flow:'수급 AI',selected:'선별 AI',research:'표시 연구 AI',baseline:'과거 빈도'};let modelRows=[5,15,30,60].map(h=>{let a=sel(h);return '<details data-k="h'+h+'"><summary>'+h+'분 AI 비교 · '+(a.selected?esc(names[a.selected]||a.selected):'선별 대기')+'</summary><div class="v20scroll"><table class="v20table"><thead><tr><th>모델</th><th>학습</th><th>방향 적중</th><th>Brier</th><th>기준</th></tr></thead><tbody>'+Object.keys(names).filter(k=>k!=='baseline').map(k=>{let b=a.board?.[k]||{},m=a.experts?.[k]||{};return '<tr><td>'+names[k]+'<small style="display:block">'+esc(b.drift?'최근 성능 저하':m.reason||'독립 평가')+'</small></td><td>'+(m.n??'—')+'<small style="display:block">'+(m.days==null?'':m.days+'일')+'</small></td><td>'+fmt(b.accuracy)+' ('+(b.n||0)+')</td><td>'+num(b.brier,3)+'</td><td>'+num(b.base,3)+'</td></tr>'}).join('')+'</tbody></table></div>'+kv('최근 성능 저하',a.board?.selected?.drift?'감지':'미확인')+kv('확률 오차 ECE',fmt(a.board?.selected?.ece))+'</details>'}).join('');let profileRows=(pr.levels||[]).map(a=>'<tr><td>'+num(a.price,1)+'</td><td class="pos">'+num(a.buy,0)+'</td><td class="neg">'+num(a.sell,0)+'</td></tr>').join('');let levelDetails=(z.levels||[]).map(a=>'<details data-k="l'+a.price+'"><summary>'+num(a.price,1)+' · '+a.strength+'/5</summary>'+[5,15,30,60].map(h=>{let b=a.horizons?.[h]||{};return kv(h+'분 · '+(b.n||0)+'건','도달 '+fmt(b.hit)+' / 반등 '+fmt(b.bounce)+' / 돌파 '+fmt(b.breakout))}).join('')+'</details>').join('');el.innerHTML='<div class="v20sub">'+f+'분 입력 · 미래 5/15/30/60분 방향 · 보합 제외 · '+esc(z.worker||'대기')+'</div>'+lab+'<div class="v20note">초기 연구는 12개 이상 및 양방향 3건 이상 · 8건 이상은 과거 빈도만 표시 가능 · 검증 완료와 별도</div><div class="v20grid">'+[5,15,30,60].map(v).join('')+'</div><div class="v20section"><h3>데이터 신뢰도</h3>'+kv('검증 체결봉',(q.ok??0)+' / '+(q.total??30))+kv('역사 학습 가격봉',(z.history_minutes??0).toLocaleString())+kv('평가 대기',z.pending??0)+kv('가격 복구 (이번 실행)',z.repair??0)+kv('저장 상태',q.disk||'대기')+kv('오류',z.error||'없음')+'</div><div class="v20section"><h3>지지·저항</h3>'+lev+levelDetails+'<div class="v20note">반등/돌파는 도달한 사례의 해당 시간 종료 종가 기준. 중립 별도. 표본 부족은 —.</div></div><div class="v20section"><h3>실제 체결 가격대 · USDT</h3>'+kv('검증 범위',(pr.n||0)+' / 30분')+kv('POC / VAH / VAL',num(pr.poc,1)+' / '+num(pr.vah,1)+' / '+num(pr.val,1))+'<details data-k="profile"><summary>가격대별 매수·매도</summary><div class="v20scroll"><table class="v20table"><thead><tr><th>가격</th><th>매수</th><th>매도</th></tr></thead><tbody>'+profileRows+'</tbody></table></div></details><div class="v20note">검증된 분만 집계 · 부분 관측은 전체 시장 거래량 아님</div></div><div class="v20section"><h3>AI 모델 경쟁</h3>'+modelRows+'</div><div class="v20section"><h3>포지션 관리 실험</h3><div class="v20grid">'+['fixed','managed'].map(k=>'<div class="v20tile"><small>'+(k==='fixed'?'고정 TP/SL':'다음 봉 추적 손절')+'</small><strong>'+fmt(p[k]?.net)+'</strong><small>승률 '+fmt(p[k]?.win)+' · PF '+num(p[k]?.pf,2)+'</small><small>비용 +0.05% '+fmt(p[k]?.stress)+'</small></div>').join('')+'</div>'+kv('동일 계획 비교',(pol.paired||0)+'건 · 제외 '+(pol.excluded||0))+kv('순수익 개선 하한',fmt(pol.lower))+kv('적응 정책',pol.promoted?'독립 비교 통과':'검증 대기')+kv('평가 대기',pol.pending||0)+(z.active||[]).map(a=>kv(a.tf+'분 '+(a.side===1?'LONG':'SHORT'), '목표 '+fmt(a.td)+' / 손절 '+fmt(a.sd))).join('')+'<div class="v20note">다음 전체 1분봉 시가 진입 가정 · 수수료/슬리피지 반영, 펀딩 제외 · 동봉 순서 불명 제외 · 기존 확정 틱 연구와 분리</div></div>';for(let d of el.querySelectorAll('details'))d.open=opened.has(d.dataset.k)}

// 화면 정리: 성과는 SMC·하모닉 성과표를 맨 위에 두고 나머지 연구 기록을 한 묶음으로 접는다. 알림은 긴 '최근 연구 후보'를 접는다.
// 옮기기만 하고 지우지 않는다: 각 카드의 id 와 내용은 그대로라 기존 갱신 코드가 그대로 동작한다.
(function tidyPages(){
  const fold=(nodes,title,note,key)=>{if(!nodes.length)return null;const d=document.createElement('details');d.className='archive';
    const sm=document.createElement('summary');sm.innerHTML='<span>'+title+' <small>'+note+'</small></span>';const body=document.createElement('div');body.className='archive-body';
    d.append(sm,body);nodes[0].before(d);for(const n of nodes)body.append(n);
    try{d.open=localStorage.getItem(key)==='1'}catch(e){}
    d.addEventListener('toggle',()=>{try{localStorage.setItem(key,d.open?'1':'0')}catch(e){}});
    // 접힌 묶음 안으로 가는 링크(#...)를 누르면 펼쳐 준다
    addEventListener('hashchange',()=>{const t=location.hash.length>1&&document.getElementById(location.hash.slice(1));if(t&&d.contains(t)&&!d.open){d.open=true;t.scrollIntoView()}});
    return d};
  const scan=$('page-scan');
  if(scan){const smcCard=$('smcStatsPanel'),harm=$('harmonicStatsPanel'),title=scan.querySelector('.titlebar');
    if(smcCard&&title){title.after(smcCard);if(harm)smcCard.after(harm);
      const rest=[...scan.children].filter(n=>n.tagName==='ARTICLE'&&n!==smcCard&&n!==harm);
      fold(rest,'다른 연구 기록',rest.length+'개 · 통합 성과, AI 연구, 데이터 상태 등','fold:scan')}}
  const alerts=$('page-alerts');
  if(alerts){const recent=[...alerts.children].filter(n=>n.tagName==='ARTICLE'&&/최근 연구 후보/.test((n.querySelector('h2')||n).textContent));
    fold(recent,'최근 연구 후보','지난 알림 목록','fold:alerts')}
})();

refresh();
setInterval(()=>{if(!document.hidden)refresh()},3000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden)refresh()});
</script></body></html>'''

HEATMAP_PAGE=Path(__file__).with_name('heatmap-page.html')

async def heat_ai_loop(heat,brain,path,eth=None):
    """Once a minute: one feature row, a prediction and forward scoring; hourly LightGBM retraining."""
    saved=time.time()
    try:brain.base=await asyncio.to_thread(heat_ai.load_base)
    except Exception as ex:brain.base_error=type(ex).__name__
    while True:
        await asyncio.sleep(10)
        seen=len(brain.signals)
        try:brain.tick(heat)
        except Exception as ex:brain.train_error='tick '+type(ex).__name__
        if eth is not None and len(brain.signals)>seen:
            try:
                with eth.db:
                    for sig in brain.signals[seen:]:
                        eth.queue_research('turn' if sig['kind']=='turn' else 'heat_ai',heat_ai.alert_text(sig,brain.last))
            except (sqlite3.Error,KeyError,TypeError,ValueError):pass
        if brain.due():
            try:brain.adopt(await asyncio.to_thread(heat_ai.train,brain.training_rows()))
            except ImportError:brain.train_error='lightgbm 없음';brain.trained_at=time.time()
            except Exception as ex:brain.train_error='train '+type(ex).__name__;brain.trained_at=time.time()
        if time.time()-saved>=heat_ai.SAVE_EVERY:
            saved=time.time()
            try:await asyncio.to_thread(brain.save,path);brain.save_error=None
            except OSError as ex:brain.save_error=type(ex).__name__

def heatmap_page(coin):
    """The heatmap page for one coin. The file is written for ETH; BTC swaps the labels, the SMC address and drops the AI tab."""
    page=HEATMAP_PAGE.read_text(encoding='utf-8')
    if coin=='BTC':
        page=(page.replace('ETH','BTC').replace("'/eth/api/smc-lux","'/api/smc-lux")
              .replace('<button data-t="ai">','<button data-t="ai" hidden>'))
    here=' aria-current="page"'
    nav=('<nav class="seg" aria-label="메뉴"><a href="%s" aria-label="메인 차트로">← 홈</a><a href="/btc/heatmap"%s>BTC</a><a href="/heatmap"%s>ETH</a><a href="/iv-wall">IV</a></nav>'
         %(('/',here,'') if coin=='BTC' else ('/eth/','',here)))
    return page.replace('__HEAT_NAV__',nav)

def add_heatmap(app,run=True,heat=None,brain=None,eth=None,btc=None,btc_heat=None):
    """Public order-book heatmap pages: ETH at /heatmap, BTC at /btc/heatmap. State lives in snapshot files; no database writes."""
    heat=heat or book_heatmap.Heatmap()
    btc_heat=btc_heat or book_heatmap.Heatmap(market=book_heatmap.BTC_MARKET)
    brain=brain or heat_ai.Brain()
    if eth is not None:eth.heat=heat        # the SMC zone alert reads resting size from it
    if btc is not None:btc.heat=btc_heat
    def page_for(coin):
        async def page(req):
            return web.Response(text=heatmap_page(coin),content_type='text/html',headers={'Cache-Control':'no-store'})
        return page
    def api_for(source,ai):
        async def api(req):
            q=req.query
            def num(k,lo,hi,cast=float):
                try:v=cast(q[k])
                except (KeyError,ValueError):return None
                return v if lo<=v<=hi and math.isfinite(v) else None
            minutes=int(num('minutes',5,360) or 60)
            venues=[v for v in q.get('venues','').split(',') if v in book_heatmap.SOURCES] or list(book_heatmap.SOURCES)
            since=num('since',0,1e14);step=num('step',10,60,int)
            body=await asyncio.to_thread(source.payload,minutes,venues,int(since) if since is not None else None,step)
            if ai is not None:body['ai']=ai.view()
            resp=web.json_response(body,headers={'Cache-Control':'no-store'});resp.enable_compression()
            return resp
        return api
    folder=Path(os.getenv('DATA_DIR','/data'))/'heatmap'
    snap=str(folder/'heatmap-state.pkl.gz');btc_snap=str(folder/'heatmap-state-btc.pkl.gz')
    ai_snap=str(folder/'ai-state.pkl.gz')
    async def heat_life(app):
        tasks=[]
        if run:
            # Separate files on the data volume; the trading databases are not touched.
            heat.restored=await asyncio.to_thread(heat.load,snap)
            btc_heat.restored=await asyncio.to_thread(btc_heat.load,btc_snap)
            brain.restored=await asyncio.to_thread(brain.load,ai_snap)
            session=lambda:ClientSession(timeout=ClientTimeout(total=6))
            tasks=[asyncio.create_task(heat.loop(session)),asyncio.create_task(heat.saver(snap)),
                   asyncio.create_task(btc_heat.loop(session)),asyncio.create_task(btc_heat.saver(btc_snap)),
                   asyncio.create_task(heat_ai_loop(heat,brain,ai_snap,eth))]
        yield
        for task in tasks:task.cancel()
        await asyncio.gather(*tasks,return_exceptions=True)
        if run:
            for source,path in ((heat,snap),(btc_heat,btc_snap),(brain,ai_snap)):
                try:await asyncio.to_thread(source.save,path)
                except OSError:pass
    app.router.add_get('/heatmap',page_for('ETH'))
    app.router.add_get('/api/heatmap',api_for(heat,brain))
    app.router.add_get('/btc/heatmap',page_for('BTC'))
    app.router.add_get('/btc/api/heatmap',api_for(btc_heat,None))
    app.cleanup_ctx.append(heat_life)

def make_app(e,password='',run=True,*,eth=None):
    app=web.Application(client_max_size=65536);state_cache={}
    chart_models={'trend-detector':(trend_detector.build,420),'harmonic-detector':(harmonic_detector.build,5000),
                  'knn-navigator':(knn_navigator.build,2200),'ai-follow':(trend_detector.build_follow,420),'smc-lux':(smc_lux.build,smc_lux.CANDLE_LIMIT)}
    chart_study_cache=OrderedDict()
    chart_study_locks={name:asyncio.Lock() for name in chart_models}
    ops_lock=asyncio.Lock()
    ops_cache=None

    def frontend_response(req, body, content_type):
        response = web.Response(
            text=body, content_type=content_type, zlib_executor_size=64 * 1024,
            headers={'Cache-Control': 'no-store', 'Vary': 'Accept-Encoding'},
        )
        # Explicit negotiation also respects clients that send gzip;q=0.
        for token in ','.join(req.headers.getall('Accept-Encoding', [])).split(','):
            name, _, preference = token.lower().partition(';')
            if name.strip() != 'gzip':
                continue
            param, _, weight = preference.partition('=')
            try:
                if not preference or param.strip() == 'q' and 0 < float(weight) <= 1:
                    response.enable_compression(force=web.ContentCoding.gzip)
            except ValueError:
                pass
            break
        return response

    coin=e.symbol.removesuffix('USDT')
    current=' aria-current="page"'
    page=(PAGE.replace('__MARKET_SYMBOL__',e.symbol).replace('__MARKET_COIN__',coin)
          .replace('__MARKET_ICON__','Ξ' if e.research_market else '₿')
          .replace('__MARKET_VERDICT__','ETH 연구 판정' if e.research_market else '최종 신호')
          .replace('__BTC_CURRENT__','' if e.research_market else current)
          .replace('__HEATMAP_HREF__','/heatmap' if e.research_market else '/btc/heatmap')
          .replace('__ETH_CURRENT__',current if e.research_market else '')
          .replace('__RF_PLUS_PANEL__',(RF_PLUS_PANEL if e.research_market else '')+HARMONIC_STATS_PANEL.replace('__COIN__','ETH' if e.research_market else 'BTC')))
    if e.research_market:
        page=page.replace('/api/','/eth/api/')

    async def home(req):
        return frontend_response(req, page, 'text/html')
    async def cvd_asset(req):
        return web.FileResponse(Path(__file__).with_name('cvd-ui.js'),headers={'Content-Type':'application/javascript','Cache-Control':'public, max-age=3600'})
    async def chart_study_asset(req):
        return web.FileResponse(Path(__file__).with_name(req.match_info['asset']+'-ui.js'),
                                headers={'Content-Type':'application/javascript','Cache-Control':'public, max-age=3600'})
    async def market_chart_study(req):
        try:
            tf=int(req.query.get('tf','3'))
        except ValueError:
            raise web.HTTPBadRequest()
        if tf not in TFS:
            raise web.HTTPBadRequest()
        name=req.match_info['study']
        model,candle_limit=chart_models[name]
        args=()
        if name=='knn-navigator':
            try:
                settings=knn_navigator.parse_settings([(key,value) for key,value in req.query.items() if key!='tf'])
            except ValueError:
                raise web.HTTPBadRequest()
            args=(settings,)
            if tf==1 and 'vwap' in (settings.price,settings.target):
                candle_limit=3500
        key=(name,tf,args)
        async with chart_study_locks[name]:
            cutoff=bucket(now()-16000,tf)
            expected=cutoff-tf*60000
            cached=chart_study_cache.get(key)
            if cached and cached[0]==expected and time.monotonic()-cached[1]<10:
                body=cached[2]
            else:
                rows=e.rows(tf,cutoff,candle_limit)
                extra={}
                if name=='smc-lux':
                    # the guide's 15m / 1h trend (closed bars only) and the previous day / week / month levels
                    extra['htf']={h:e.rows(h,bucket(now()-16000,h),300) for h in smc_lux.HTF}
                    extra['hourly']=e.rows(60,bucket(now()-16000,60),24*70)
                result=await asyncio.to_thread(model,rows,tf,*args,expected=expected,**extra)
                result['symbol']=e.symbol
                body=json.dumps(result,ensure_ascii=False,allow_nan=False)
                chart_study_cache[key]=(expected,time.monotonic(),body)
            chart_study_cache.move_to_end(key)
            if len(chart_study_cache)>36:
                chart_study_cache.popitem(last=False)
        return frontend_response(req,body,'application/json')
    app.router.add_get('/api/{study:trend-detector|harmonic-detector|knn-navigator|ai-follow|smc-lux}',market_chart_study)

    async def state(req):
        try:tf=int(req.query.get('tf','3'))
        except ValueError:raise web.HTTPBadRequest()
        if tf not in TFS:raise web.HTTPBadRequest()
        stamp=time.monotonic();cached=state_cache.get(tf)
        if cached is None or stamp-cached[0]>=3:
            data=e.state(tf);e.stability111.state_ms=round((time.monotonic()-stamp)*1000,1);data['stability111']=e.stability111.state(now());cached=(time.monotonic(),json.dumps(data,ensure_ascii=False,allow_nan=False));state_cache[tf]=cached
        return frontend_response(req, cached[1], 'application/json')
    async def ops(req):
        nonlocal ops_cache
        async with ops_lock:
            t=now()
            if ops_cache is None or t-ops_cache[0]>=30000:
                data=await asyncio.to_thread(operations_snapshot,e.terminal20.path,t)
                if not e.research_market:data['bybit_auto']=e.bybit_score.state(t)
                data['rf_plus']=rf_plus.report(e.db,t) if e.rf_plus else None
                data['harmonic_stats']=harmonic_stats.report(e.db,t,TFS)
                data['smc_stats']=smc_stats.report(e.db,t,TFS)
                ops_cache=(t,json.dumps(data,ensure_ascii=False,allow_nan=False))
        return frontend_response(req,ops_cache[1],'application/json')
    async def chart_history112(req):
        try:tf=int(req.query.get('tf','3'));before=int(req.query['before'])
        except (ValueError,KeyError):raise web.HTTPBadRequest()
        if tf not in TFS or not 0<before<=now()+tf*60000 or before%(tf*60000):raise web.HTTPBadRequest()
        rows=[dict(r) for r in reversed(e.db.execute('SELECT * FROM candles WHERE tf=? AND s<? AND s+?<=? ORDER BY s DESC LIMIT 450',(tf,before,tf*60000,now())).fetchall())]
        if not rows:return web.json_response(dict(symbol=e.symbol,candles=[],overlays={},chart_signals=[],reversal_ai=[],xgb_reversal=dict(signals=[],latest=None),xgb_burst=e.terminal20.burst.state(tf,0,0),has_more=False),headers={'Cache-Control':'no-store'})
        first=rows[0]['s'];step=tf*60000
        prior=[dict(r) for r in reversed(e.db.execute('SELECT * FROM candles WHERE tf=? AND s<? ORDER BY s DESC LIMIT 100',(tf,first)).fetchall())]
        end=rows[-1]['s']+step
        sig=[dict(r) for r in e.db.execute('SELECT s,tf,side,due,entry,closed,exit,status,strategy FROM multi915 WHERE tf=? AND ((s>=? AND s<?) OR (closed>=? AND closed<?)) ORDER BY s',(tf,first-step,end,first,end))]
        sig += [dict(r) for r in e.db.execute('SELECT s,side,due,entry,closed,exit,status FROM trades WHERE (s>=? AND s<?) OR (closed>=? AND closed<?) ORDER BY s',(first-STEP,end,first,end))]
        sig += e.smc_ml.chart(tf,first,end)
        more=bool(e.db.execute('SELECT 1 FROM candles WHERE tf=? AND s<? LIMIT 1',(tf,first)).fetchone())
        return web.json_response(dict(symbol=e.symbol,candles=rows,trend_cloud=trend_cloud_state(e.db,tf,prior+rows,first),overlays=chart_structure(prior+rows,tf),chart_signals=sig,reversal_ai=e.terminal20.reversal_marks(tf,first,end),xgb_reversal=e.terminal20.xgb.state(tf,first,end),xgb_burst=e.terminal20.burst.state(tf,first,end),chart_studies=chart_studies(e.db,tf,prior+rows,first,min(end,now()-16000)),external_consensus=e.terminal20.ensemble.snapshot(tf,first,end),rf_plus=dict(signals=e.rf_plus.chart(e.db,first,end)) if e.rf_plus and tf==1 else None,has_more=more),headers={'Cache-Control':'no-store'})
    async def mode915(req):
        expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
        if not password or not secrets.compare_digest(req.headers.get('Authorization',''),expected):raise web.HTTPUnauthorized()
        try:mode=(await req.json()).get('mode')
        except (ValueError,AttributeError):raise web.HTTPBadRequest()
        if mode not in MODES915:raise web.HTTPBadRequest()
        e.db.execute("INSERT INTO config915 VALUES('mode',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",(mode,));e.db.commit();e.multi915.mode=mode;state_cache.clear()
        return web.json_response({'mode':mode})
    async def grade930(req):
        expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
        if not password or not secrets.compare_digest(req.headers.get('Authorization',''),expected):raise web.HTTPUnauthorized()
        try:g=(await req.json()).get('grade')
        except (ValueError,AttributeError):raise web.HTTPBadRequest()
        if not isinstance(g,str) or g not in G930:raise web.HTTPBadRequest()
        e.db.execute("INSERT INTO config930 VALUES('grade',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",(g,));e.db.commit();e.multi915.market930.grade=g;state_cache.clear()
        return web.json_response({'grade':g})
    accuracy_cache = None
    accuracy_lock = asyncio.Lock()

    async def accuracy42(req):
        nonlocal accuracy_cache
        async with accuracy_lock:
            stamp = now()
            if accuracy_cache is None or stamp - accuracy_cache[0] >= 3600000:
                db_file = e.db.execute('PRAGMA database_list').fetchone()[2]
                if not db_file:
                    raise web.HTTPServiceUnavailable(text='저장 데이터가 필요합니다.')
                uri = Path(db_file).resolve().as_uri() + '?mode=ro'

                def read_report():
                    db = sqlite3.connect(uri, uri=True, timeout=1)
                    try:
                        db.row_factory = sqlite3.Row
                        db.execute('BEGIN')
                        start = stamp - 7 * 86400000
                        report = compare_accuracy42(db,start,stamp)
                        report['model_audit'] = model_audit42(db,start,stamp)
                        split = start + 4*86400000
                        report['audit_windows'] = [
                            ('이전 4일',model_audit42(db,start,split)),
                            ('이후 3일',model_audit42(db,split,stamp)),
                        ]
                        report['trace'] = db.execute("""
                            SELECT s.created,s.tf,s.side,s.strategy,t.status,t.reason,t.lim,t.tp,t.sl,t.net,
                                   json_extract(s.context,'$.horizon_research42.reason') AS horizon_reason,
                                   json_extract(s.context,'$.horizon_research42.side') AS horizon_side
                            FROM signal1100 s JOIN trade1100 t USING(s,tf,strategy,side)
                            WHERE t.policy='reference' AND s.created>=? AND s.created<?
                            ORDER BY s.created DESC LIMIT 50
                        """,(start,stamp)).fetchall()
                        return report
                    finally:
                        db.close()

                try:
                    result = await asyncio.to_thread(read_report)
                except sqlite3.Error as ex:
                    raise web.HTTPServiceUnavailable(text='성과 자료를 읽지 못했습니다.') from ex
                accuracy_cache = (stamp, result)

        _, result = accuracy_cache
        labels = {'gap': '체결 공백', 'funding_unknown': '펀딩 미확인', 'unfilled': '미체결',
                  'ambiguous': '체결 순서 불명'}
        exclusions = ' · '.join(
            f"{html.escape(labels.get(key, key))} {value}건"
            for key, value in result['결과미포함'].items()
        )
        def ratio(value):
            return '—' if value is None else f'{value:.2%}'

        rows = ''.join(
            f"<tr><th scope='row'>{html.escape(name)}</th><td>{m['통과']}</td>"
            f"<td>{m['비용검증완료']}</td><td>{ratio(m['TP도달률'])}</td>"
            f"<td>{ratio(m['승률'])}</td><td>{ratio(m['평균순수익률'])}</td></tr>"
            for name, m in result['정책별'].items()
        )
        audit = result['model_audit']
        trace_rows = ''.join('<tr>'+''.join(
            '<td>'+html.escape(str(value))+'</td>' for value in (
                datetime.datetime.fromtimestamp(r['created']/1000,datetime.timezone(datetime.timedelta(hours=9))).strftime('%m/%d %H:%M'),
                r['tf'], 'LONG' if r['side']==1 else 'SHORT', STRATEGIES915.get(r['strategy'],r['strategy']),
                r['horizon_reason'] or '기록 대기', labels.get(r['reason'],r['reason'] or r['status']),
                *('—' if r[key] is None else f"{r[key]:,.2f}" for key in ('lim','tp','sl')), ratio(r['net'])
            ))+'</tr>' for r in result['trace'])
        windows = ''.join(
            '<tr><td>'+name+'</td><td>'+label+'</td><td>'+str(m['candidates'])+'</td><td>'+str(m['verified'])
            +'</td><td>'+ratio(m['tp'])+'</td><td>'+ratio(m['net'])+'</td></tr>'
            for name,window in result['audit_windows']
            for label,m in window['regimes']['전체'].items() if label in ('전체 기록','최종 합의','15·60분 수급 확인')
        )
        regime_names = {'up':'상승','down':'하락','range':'횡보','volatile':'급변','transition':'전환'}
        tables = []
        for regime, group in audit['regimes'].items():
            audit_rows = ''.join(
                f"<tr><th scope='row'>{html.escape(name)}</th><td>{a['candidates']}</td>"
                f"<td>{a['verified']}</td><td>{ratio(a['tp'])}</td>"
                f"<td>{ratio(a['win'])}</td><td>{ratio(a['net'])}</td></tr>"
                for name,a in group.items()
            )
            opening = ' open' if regime=='전체' else ''
            tables.append(f"<details{opening}><summary>{html.escape(regime_names.get(regime,regime))}</summary>"
                          "<section><table><thead><tr><th>모델</th><th>후보</th><th>검증</th>"
                          "<th>TP 도달률</th><th>순수익 승률</th><th>평균 순수익률</th>"
                          f"</tr></thead><tbody>{audit_rows}</tbody></table></section></details>")
        return web.Response(content_type='text/html', text=(
            "<!doctype html><html lang='ko'><meta charset='utf-8'>"
            "<meta name='viewport' content='width=device-width,initial-scale=1'>"
            "<title>3분봉 적중률 비교</title><style>body{font:16px system-ui;margin:24px;"
            "background:#101721;color:#e6edf5}a{color:#9cc2ff}section{overflow:auto}"
            "table{border-collapse:collapse}th,td{padding:9px;border-bottom:1px solid #364153;"
            "white-space:nowrap;text-align:right}th:first-child{text-align:left}</style>"
            "<a href='/'>대시보드로 돌아가기</a><h1>3분봉 적중률 비교</h1>"
            "<p>최근 7일의 수급 신호 · 동일 체결 조건 · 검증 30건 미만은 승률과 TP 도달률 표시 보류</p>"
            f"<p>전체 후보 {result['후보']}건 · 미확정 또는 비용 검증 제외 "
            f"{sum(result['결과미포함'].values())}건</p>"
            f"<p>{exclusions}</p>"
            "<section><table><thead><tr><th>기준</th><th>통과</th><th>비용 검증</th>"
            "<th>TP 도달률</th><th>순수익 승률</th><th>평균 순수익률</th>"
            f"</tr></thead><tbody>{rows}</tbody></table></section>"
            f"<h2>AI 사전 판단 비교</h2><p>최근 7일 저장 {audit['recorded']}건 · "
            "1·3·5분 기준 거래 · 시간봉과 방향별로 5분당 첫 후보 · 검증 30건 미만 성과 표시 보류</p>"
            "<p>각 모델이 같은 방향을 낸 기존 진입가·TP·SL 후보의 비용 검증 결과입니다.</p>"
            + ''.join(tables) +
            "<h2>시간순 독립 비교</h2><p>각 구간 종료 전에 확정된 거래만 집계합니다.</p>"
            "<section><table><thead><tr><th>평가 구간</th><th>정책</th><th>후보</th><th>검증</th>"
            f"<th>TP 도달률</th><th>평균 순수익률</th></tr></thead><tbody>{windows}</tbody></table></section>"
            "<h2>최근 후보 추적</h2><section><table><thead><tr><th>등록 KST</th><th>분봉</th><th>방향</th>"
            "<th>전략</th><th>15·60분 판정</th><th>체결 결과</th><th>지정가</th><th>TP</th><th>SL</th><th>순수익률</th>"
            f"</tr></thead><tbody>{trace_rows}</tbody></table></section></html>"
        ))

    async def health(req):return web.json_response(dict(server='ok',version=VERSION))
    async def research_alerts(req):
        expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
        if not password or not secrets.compare_digest(req.headers.get('Authorization',''),expected):raise web.HTTPUnauthorized()
        try:settings=await req.json()
        except (ValueError,TypeError):raise web.HTTPBadRequest()
        if not isinstance(settings,dict) or not settings:raise web.HTTPBadRequest()
        if any(
            kind not in RESEARCH_ALERT_PREFIX or type(enabled) is not bool for kind,enabled in settings.items()
        ):raise web.HTTPBadRequest()
        if e.research_market and 'external' in settings:raise web.HTTPBadRequest()
        if not e.rf_plus and settings.get('rf'):raise web.HTTPBadRequest()
        with e.db:
            for kind,enabled in settings.items():
                e.db.execute('INSERT OR REPLACE INTO meta922(k,v) VALUES(?,?)',('research_alert_'+kind,str(int(enabled))))
                if not enabled:
                    e.db.execute("UPDATE outbox SET status='expired' WHERE status='pending' AND msg LIKE ?",
                                 (RESEARCH_ALERT_PREFIX[kind]+'%',))
        if settings.get('confluence') and not e.research_alerts['confluence']:
            e.confluence_alert_since = now()
        if settings.get('external') and not e.research_alerts['external']:
            e.external_alert_since = now()
        e.research_alerts.update(settings);state_cache.clear()
        return web.json_response(e.research_alerts,headers={'Cache-Control':'no-store'})
    async def test(req):
        expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
        if not password or not secrets.compare_digest(req.headers.get('Authorization',''),expected):raise web.HTTPUnauthorized(headers={'WWW-Authenticate':'Basic realm="SmartMoney"'})
        if req.method=='GET':
            try:i=int(req.query.get('id',''))
            except ValueError:raise web.HTTPBadRequest()
            if not 0<i<=9223372036854775807:raise web.HTTPBadRequest()
            r=e.db.execute('SELECT status,attempt FROM outbox WHERE id=? AND msg=?',(i,TELEGRAM_COPY_TEST)).fetchone()
            if r is None:raise web.HTTPNotFound()
            return web.json_response(dict(r),headers={'Cache-Control':'no-store'})
        if not e.telegram:raise web.HTTPBadRequest(text='Telegram 비활성')
        if e.db.execute('SELECT 1 FROM outbox WHERE msg IN (?,?) AND at>?',('SMC 연결 테스트',TELEGRAM_COPY_TEST,now()-60000)).fetchone():raise web.HTTPTooManyRequests()
        cur=e.db.execute('INSERT INTO outbox(at,msg) VALUES(?,?)',(now(),TELEGRAM_COPY_TEST));i=cur.lastrowid;e.db.commit()
        e.telegram_ready.set()
        return web.json_response({'queued':True,'id':i},headers={'Cache-Control':'no-store'})
    async def webhook1000(req):
        # TV webhooks cannot set custom authorization headers. Dedicated secret, disabled by default.
        token=os.getenv('SMC10_WEBHOOK_SECRET','')
        if len(token)<24:raise web.HTTPNotFound()
        try:a=await req.json()
        except (ValueError,TypeError):raise web.HTTPBadRequest()
        if not isinstance(a,dict) or not isinstance(a.get('secret'),str) or not secrets.compare_digest(a['secret'],token):raise web.HTTPUnauthorized()
        try:
            event=a['event_id'];tf=int(a['tf']);ts=a['s'];s=int(datetime.datetime.fromisoformat(ts.replace('Z','+00:00')).timestamp()*1000) if isinstance(ts,str) and 'T' in ts else int(ts);side={'LONG':1,'SHORT':-1}[a['side']];price=float(a['price']);t=now()
            if a['symbol'] not in ('BTCUSDT','BYBIT:BTCUSDT.P','BTCUSDT.P') or not isinstance(event,str) or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,100}',event) or tf not in (1,3,5) or not math.isfinite(price) or price<=0 or not t-600000<=s<=t+5000 or s%(tf*60000):raise ValueError()
        except (ValueError,KeyError,TypeError,OverflowError):raise web.HTTPBadRequest()
        if e.db.execute('SELECT count(*) FROM webhook1000 WHERE received>?',(t-60000,)).fetchone()[0]>=30:raise web.HTTPTooManyRequests()
        ctx={'status':'확정봉 확인 대기','regime':None,'flow':None,'matches':0}
        if s+tf*MIN10<=t:
            rows=e.contiguous(tf,s+tf*MIN10,100);m=market930(rows,tf)
            if len(rows)>=30:
                ctx=dict(status='서버 독립 분석 참고',regime=m['regime'],flow=m.get('cvd'),matches=sum(1 for d in setups915(rows,tf,side)))
        added=bool(e.db.execute('INSERT OR IGNORE INTO webhook1000(event_id,received,s,tf,side,price,context) VALUES(?,?,?,?,?,?,?)',(event,t,s,tf,side,price,json.dumps(ctx))).rowcount);e.db.commit();e.research10.cache={}
        return web.json_response(dict(accepted=added,mode='external_reference_only',context=ctx))
    def auth40(req):
        expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
        if not password or not secrets.compare_digest(req.headers.get('Authorization',''),expected):raise web.HTTPUnauthorized(headers={'WWW-Authenticate':'Basic realm="SmartMoney V40"'})
    def data40():
        t=now();d=e.auto40.state(t);sr=sr_state132(e,3,t,e.live.get('price') if e.auto40.connected(t) else None);d['levels']=[dict(z,p=z['p'] if e.auto40.connected(t) else None) for z in sr.get('levels',[])];return d
    async def auto40_home(req):
        auth40(req);return web.Response(text=AUTO40_PAGE,content_type='text/html',headers={'Cache-Control':'no-store','X-Frame-Options':'DENY'})
    async def auto40_api(req):
        auth40(req)
        if req.method=='POST':
            if req.headers.get('X-SMC40')!='admin' or req.content_type!='application/json':raise web.HTTPForbidden()
            try:
                obj=await req.json();action=obj['action'];t=now()
                if action=='configure':e.auto40.configure(obj['values'],t)
                elif action=='emergency':e.auto40.emergency(t)
                else:raise ValueError('지원하지 않는 동작')
            except (ValueError,KeyError,TypeError) as ex:raise web.HTTPBadRequest(text=str(ex)[:200])
        return web.json_response(data40(),headers={'Cache-Control':'no-store'})
    if e.research_market:
        async def eth_lifecycle(app):
            tasks=[]
            if run:
                public_workers=(confirmed_feed922,collect,backup922,collect_coinbase42,recover,archive_gap922,notify,lag111,
                                multi_loop915,terminal20_loop,smc_learning_loop,confluence_alert_loop,harmonic_alert_loop,harmonic_stats_loop,smc_alert_loop,
                                absorb_alert_loop)
                tasks=[asyncio.create_task(worker(e)) for worker in public_workers]
                tasks.extend(asyncio.create_task(job) for job in (e.rf_plus.loop(e,now,alert_time),))
            try:
                yield
            finally:
                for task in tasks:task.cancel()
                await asyncio.gather(*tasks,return_exceptions=True)
                e.terminal20.reversal_db.close();e.bonus_trial.db.close();e.macro131.db.close();e.db.close()
        app.router.add_get('/',home)
        app.router.add_get('/api/state',state)
        app.router.add_get('/api/chart-history',chart_history112)
        app.router.add_get('/api/operations',ops)
        app.router.add_post('/api/research-alerts',research_alerts)
        app.cleanup_ctx.append(eth_lifecycle)
        return app

    demo=bybit_demo.DemoLedger(e.terminal20.path.parent,now())
    demo_lock=asyncio.Lock()
    executor_report={}

    async def terminal_status(req):
        paper=e.auto40
        return web.json_response(dict(demo=demo.enabled,ledger_ok=not paper.ledger_issue,
                                      backup_at=paper.backup_at,backup_error=paper.backup_error),
                                 headers={'Cache-Control':'no-store'})

    async def toobit_paper_api(req):
        if req.method=='POST':
            auth40(req)
            if req.headers.get('X-SMC50')!='paper' or req.content_type!='application/json':
                raise web.HTTPForbidden()
            try:
                data=await req.json()
            except (ValueError,TypeError):
                raise web.HTTPBadRequest(text='모의 설정 형식 오류')
            if not isinstance(data,dict) or set(data)!={'enabled'} or type(data['enabled']) is not bool:
                raise web.HTTPBadRequest(text='모의 자동진입 상태를 확인하세요')
            e.toobit_paper.configure(data['enabled'],now())
        return web.json_response(e.toobit_paper.state(now()),headers={'Cache-Control':'no-store'})

    async def bybit_score_api(req):
        if req.method=='POST':
            auth40(req)
            if req.headers.get('X-SMC50')!='paper' or req.content_type!='application/json':
                raise web.HTTPForbidden()
            try:
                data=await req.json()
            except (ValueError,TypeError):
                raise web.HTTPBadRequest(text='모의 설정 형식 오류')
            if not isinstance(data,dict) or set(data)!={'enabled'} or type(data['enabled']) is not bool:
                raise web.HTTPBadRequest(text='모의 자동진입 상태를 확인하세요')
            e.bybit_score.configure(data['enabled'])
        return web.json_response(e.bybit_score.state(now()),headers={'Cache-Control':'no-store'})

    async def bybit_live_api(req):
        private=req.method=='POST' or req.query.get('details')=='1'
        if private:
            auth40(req)
        live=e.bybit_live
        if req.method=='POST':
            if req.headers.get('X-SMC50')!='bybit-live' or req.content_type!='application/json':
                raise web.HTTPForbidden()
            try:
                config=await req.json()
                if not isinstance(config,dict) or config.get('enabled') is True and config.get('confirm') is not True:
                    raise ValueError()
                if config.get('enabled') is True and live.local() is not None:
                    raise bybit_live.LiveError('진행 중인 서버 주문 대조가 필요합니다')
                if config.get('enabled') is True and live.local_executor and config.get('executor','server')!='local':
                    if not 0<=now()-executor_report.get('at',0)<20000 or executor_report.get('active'):
                        raise bybit_live.LiveError('로컬 실행기의 포지션 종료를 확인하세요')
                live.configure(config,now())
            except bybit_live.LiveError as error:
                raise web.HTTPBadRequest(text=str(error))
            except (KeyError,ValueError,TypeError,ArithmeticError):
                raise web.HTTPBadRequest(text='실전 주문 승인 값 확인 필요')
        state=live.state()
        state['eligible']=sum(r['eligible'] for r in e.bybit_score.board)
        state['demo_verified']=bybit_demo.verified_recovery(e.terminal20.path.parent)
        if live.local_executor:
            t=now()
            current=executor_report if 0<=t-executor_report.get('at',0)<20000 else {}
            ready=current.get('ready',False)
            verified=current.get('verified',False)
            reason=next((message for blocked,message in (
                (not current,'로컬 주문 프로그램 연결 대기'),
                (not state['armed'],'실전 신규 주문 OFF'),
                (not ready,'로컬 Bybit 계정 대조 대기'),
                (not verified,'로컬 데모 체결·보호주문·재시작 대조 대기'),
            ) if blocked),'로컬 통합 성과 통과 전략 감시 중')
            state.update(credentials=current.get('credentials',False),account_ready=ready,demo_verified=verified,
                         reason=reason,local_active=current.get('active',False),
                         local_order_attempts=current.get('attempts'))
        if not private:
            state={k:state[k] for k in ('symbol','credentials','armed','account_ready','reason','eligible','demo_verified')}
        return web.json_response(state,headers={'Cache-Control':'no-store'})

    async def bybit_executor_api(req):
        auth40(req)
        if not e.bybit_live.local_executor:
            raise web.HTTPConflict(text='로컬 실행 승인 대기')
        t=now()
        if req.method=='POST':
            if req.headers.get('X-SMC50')!='bybit-executor' or req.content_type!='application/json':
                raise web.HTTPForbidden()
            try:
                report=await req.json()
                fields=('credentials','ready','verified','active')
                if not isinstance(report,dict) or any(type(report.get(key)) is not bool for key in fields):
                    raise ValueError()
                attempts=report['attempts']
                if type(attempts) is not int or attempts<0:
                    raise ValueError()
                fee=bybit_live.amount(report['fee'],zero=True)
                if fee>bybit_live.Decimal('.02'):
                    raise ValueError()
            except (KeyError,ValueError,TypeError,bybit_live.LiveError):
                raise web.HTTPBadRequest(text='로컬 상태 형식 오류')
            executor_report.update({key:report[key] for key in fields},attempts=attempts,at=t)
            if report['ready']:
                e.bybit_live.taker=max(bybit_live.TAKER,fee)
            return web.json_response({'received':True},headers={'Cache-Control':'no-store'})
        paper=e.bybit_score
        selected=paper.active()
        board=[row for row in paper.board if row['eligible'] and selected
               and bybit_performance.key(row)==bybit_performance.key(selected)]
        return web.json_response(dict(at=t,limits=e.bybit_live.limits,permitted=bybit_live_permitted(e,t),
                                      selected=selected if board else None,board=board,rate=paper.rates),
                                 headers={'Cache-Control':'no-store'})

    def demo_ready():
        t=now()
        return e.connected and e.ack and 0<=t-e.last<30000 and external_ensemble.session_open(t)

    async def demo_plans():
        if not demo_ready():
            return []
        rate=max(e.execution11.taker,float(e.bybit_live.taker))
        return await asyncio.to_thread(bybit_performance.demo_candidates,e.terminal20.path,now(),rate)

    async def demo47(req):
        auth40(req)
        if req.method=='POST' and (req.headers.get('X-SMC47')!='demo' or req.content_type!='application/json'):
            raise web.HTTPForbidden()
        if not demo.enabled:
            if req.method=='POST':
                raise web.HTTPServiceUnavailable(text='Bybit 데모 연동 비활성')
            return web.json_response(dict(enabled=False,orders=[]),headers={'Cache-Control':'no-store'})
        async with demo_lock:
            try:
                with closing(demo.connect()) as db:
                    if req.method=='GET':
                        orders=[dict(row) for row in db.execute('SELECT ref,signal,status,created,observed FROM orders ORDER BY created DESC LIMIT 20')]
                        return web.json_response(dict(enabled=True,orders=orders,candidates=await demo_plans()),headers={'Cache-Control':'no-store'})
                    obj=await req.json()
                    action=obj['action']
                    async with ClientSession(timeout=ClientTimeout(total=10)) as session:
                        if action=='place':
                            if obj.get('confirm') is not True:
                                raise web.HTTPBadRequest(text='데모 제출 확인 필요')
                            signal=next((r for r in await demo_plans() if r['id']==obj.get('ref')),None)
                            if signal is None:
                                raise web.HTTPBadRequest(text='성과 기준을 통과한 유효 데모 신호 ID가 필요합니다')
                            result=await demo.create(db,session,signal,obj['quantity'],now,permitted=demo_ready)
                        elif action in ('reconcile','cancel'):
                            ref=obj.get('ref','')
                            if not isinstance(ref,str) or not re.fullmatch(r'smc-demo-[0-9a-f]{24}',ref):
                                raise web.HTTPBadRequest(text='데모 주문 번호를 확인하세요')
                            operation=demo.cancel if action=='cancel' else demo.reconcile
                            result=await operation(db,session,ref,now)
                        else:
                            raise web.HTTPBadRequest(text='지원하지 않는 작업')
            except bybit_demo.DemoError as error:
                raise web.HTTPConflict(text=str(error))
            except (ClientError,asyncio.TimeoutError,sqlite3.Error):
                raise web.HTTPServiceUnavailable(text='데모 주문 대조 필요 · 같은 요청을 다시 제출하기 전에 주문 조회')
            except (ValueError,TypeError,KeyError,ArithmeticError):
                raise web.HTTPBadRequest(text='데모 주문 입력 또는 응답 형식 오류')
        return web.json_response(result,headers={'Cache-Control':'no-store'})

    async def reconcile_demo_positions():
        while True:
            if demo.path.is_file():
                try:
                    async with demo_lock:
                        with closing(demo.connect()) as db:
                            refs=db.execute("""SELECT ref FROM orders WHERE status NOT IN
                                ('Cancelled','Rejected','Deactivated') AND json_extract(observed,'$.closed') IS NULL
                                ORDER BY created DESC LIMIT 3""").fetchall()
                            async with ClientSession(timeout=ClientTimeout(total=8)) as session:
                                for row in refs:
                                    try:await demo.reconcile(db,session,row['ref'],now)
                                    except (bybit_demo.DemoError,ClientError,asyncio.TimeoutError,ValueError,TypeError,KeyError,ArithmeticError):continue
                except (OSError,sqlite3.Error):
                    pass
            await asyncio.sleep(60)

    async def lifecycle(app):
        tasks=[asyncio.create_task(f(e)) for f in (confirmed_feed922,collect,backup922,collect_coinbase42,recover,funding_recover42,funding_reconnect42,notify,archive904,archive_gap922,multi_loop915,research_loop10,lag111,macro_loop131,macro_tick131,terminal20_loop,auto40_loop,ledger_backup_loop)] if run else []
        if run:
            tasks.append(asyncio.create_task(e.terminal20.ensemble.loop()))
            tasks.append(asyncio.create_task(confluence_alert_loop(e)))
            tasks.append(asyncio.create_task(harmonic_alert_loop(e)))
            tasks.append(asyncio.create_task(harmonic_stats_loop(e)))
            tasks.append(asyncio.create_task(smc_alert_loop(e)))
            tasks.append(asyncio.create_task(smc_live_loop(e)))
            tasks.append(asyncio.create_task(absorb_alert_loop(e)))
            tasks.append(asyncio.create_task(smc_learning_loop(e)))
            tasks.append(asyncio.create_task(toobit_paper_loop(e)))
            tasks.append(asyncio.create_task(bybit_score_loop(e)))
            tasks.append(asyncio.create_task(bybit_live_loop(e)))
            if demo.enabled:
                tasks.append(asyncio.create_task(reconcile_demo_positions()))
        yield
        for t in tasks:t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True);e.terminal20.reversal_db.close();e.auto40.db.close();e.bonus_trial.db.close();e.toobit_paper.db.close();e.bybit_score.db.close();e.bybit_live.db.close();e.macro131.db.close();e.db.close()
    app.router.add_get('/accuracy-v42', accuracy42)
    app.router.add_get('/api/operations', ops)
    app.router.add_get('/api/terminal-status',terminal_status)
    app.router.add_get('/assets/cvd-ui.js',cvd_asset)
    app.router.add_get('/assets/{asset:trend-detector|harmonic-detector|knn-navigator|ai-follow|smc-lux}-ui.js',chart_study_asset)
    app.router.add_get('/api/bybit-executor',bybit_executor_api)
    app.router.add_post('/api/bybit-executor',bybit_executor_api)
    app.router.add_get('/api/toobit-paper',toobit_paper_api)
    app.router.add_post('/api/toobit-paper',toobit_paper_api)
    app.router.add_get('/api/bybit-score-paper',bybit_score_api)
    app.router.add_post('/api/bybit-score-paper',bybit_score_api)
    app.router.add_get('/api/bybit-live',bybit_live_api)
    app.router.add_post('/api/bybit-live',bybit_live_api)
    app.router.add_get('/api/demo47',demo47)
    app.router.add_post('/api/demo47',demo47)
    app.router.add_post('/api/research-alerts',research_alerts)
    app.router.add_get('/auto40',auto40_home);app.router.add_get('/api/auto40',auto40_api);app.router.add_post('/api/auto40',auto40_api);app.router.add_get('/',home);app.router.add_get('/admin',home);app.router.add_get('/api/state',state);app.router.add_get('/api/chart-history',chart_history112);app.router.add_get('/health',health);app.router.add_post('/api/webhook1000',webhook1000);app.router.add_post('/api/mode915',mode915);app.router.add_post('/api/grade930',grade930);app.router.add_post('/api/telegram-test',test);app.router.add_get('/api/telegram-test',test,allow_head=False)
    app.cleanup_ctx.append(lifecycle)
    if eth is not None:
        async def eth_link(req):
            raise web.HTTPMovedPermanently(location='/eth/')
        app.router.add_get('/eth',eth_link)
        app.add_subapp('/eth',make_app(eth,password,run))
        add_heatmap(app,run,eth=eth,btc=e)
        iv_wall.add_iv_wall(app,{e.symbol:e,eth.symbol:eth},run=run,on_touch=ivwall_touch)
    return app

if __name__=='__main__':
    folder=Path(os.getenv('DATA_DIR','/data'));folder.mkdir(parents=True,exist_ok=True)
    eth_folder=folder/'markets'/ETH_SYMBOL
    eth_folder.mkdir(parents=True,exist_ok=True)
    # Open public candle sockets before loading the research and trading databases.
    startup_feeds={symbol:start_confirmed_feed922(symbol) for symbol in (SYMBOL,ETH_SYMBOL)}
    btc_path,eth_path=folder/'smc900.sqlite3',eth_folder/'smc900.sqlite3'
    btc_backup,eth_backup=backup_price_store922(btc_path),backup_price_store922(eth_path)
    eth_seed=Path(__file__).with_name('eth_bybit_seed.json.gz') if eth_backup else None
    eth=Engine(eth_path,symbol=ETH_SYMBOL,price_seed=eth_seed,reviewed_capture=eth_backup)
    btc=Engine(btc_path,reviewed_capture=btc_backup)
    print(f'Pre-repair SQLite backup BTC={btc_backup} ETH={eth_backup}',flush=True)
    for engine in (btc,eth):
        engine.startup_confirmed_feed922=startup_feeds[engine.symbol]
    web.run_app(make_app(btc,os.getenv('DASH_PASSWORD',''),eth=eth),host='0.0.0.0',port=int(os.getenv('PORT','8080')),access_log=None)
