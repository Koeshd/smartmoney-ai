import asyncio, os, json, time, secrets, base64, sqlite3, re, math, csv, io
from collections import OrderedDict
from pathlib import Path
from aiohttp import web, ClientSession, ClientTimeout, WSMsgType

SYMBOL='BTCUSDT'; STEP=180000
URL='wss://stream.bybit.com/v5/public/linear'
TOPICS=[f'publicTrade.{SYMBOL}',f'orderbook.1.{SYMBOL}',f'kline.3.{SYMBOL}']
def now(): return int(time.time()*1000)
def bucket(t): return t//STEP*STEP
VERSION='V8.9.3'
REST_KLINE='https://api.bybit.com/v5/market/kline'
def valid_ohlc(o,h,l,c):
    return all(v is not None and math.isfinite(v) and v>0 for v in (o,h,l,c)) and l<=min(o,c)<=max(o,c)<=h

def price_bar(db,s):
    # New validated exchange candles can settle price-only outcomes even when flow/depth is missing.
    r=db.execute('SELECT o,h,l,c,usable FROM bars WHERE start=?',(s,)).fetchone()
    if not r:return None
    return (*r[:4],bool(valid_ohlc(*r[:4]) and (r[4] or db.execute('SELECT 1 FROM price553_confirmed WHERE start=?',(s,)).fetchone())))

def parse_rest553(payload,lo,hi,t):
    if payload.get('retCode')!=0:raise ValueError('REST retCode '+str(payload.get('retCode')))
    result=payload['result']
    if result.get('symbol')!=SYMBOL or result.get('category')!='linear':raise ValueError('REST market mismatch')
    out={}
    for r in result['list']:
        a=int(r[0]);o,h,l,c,v=map(float,r[1:6])
        if a%STEP or not lo<=a<=hi or a+STEP+15000>t:continue
        if not valid_ohlc(o,h,l,c) or not math.isfinite(v) or v<0:raise ValueError('invalid REST candle')
        if a in out:raise ValueError('duplicate REST candle')
        out[a]=dict(start=a,open=o,high=h,low=l,close=c,volume=v,confirm=True,rest553=True)
    return out

LARGE_USDT=100000.0
def newbar(): return dict(buy=0.,sell=0.,trades=0,large_buy=0.,large_sell=0.,large_n=0)
# Independent online learner: one non-overlapping 5-bar forecast at a time.
HORIZON=5; MIN_TRAIN=200; MIN_AUDIT=100; DIM=7
class FlowAI:
    def __init__(self,db):
        self.db=db
        db.execute('CREATE TABLE IF NOT EXISTS ai58_state (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS ai58_forecasts (start INTEGER PRIMARY KEY, target INTEGER NOT NULL, origin REAL NOT NULL, features TEXT NOT NULL, p REAL NOT NULL, base REAL NOT NULL, audit INTEGER NOT NULL, actual INTEGER, outcome TEXT NOT NULL DEFAULT \'pending\')')
        row=db.execute('SELECT payload FROM ai58_state WHERE id=1').fetchone()
        self.m=json.loads(row[0]) if row else dict(w=[0.]*DIM,n=0,up=0,audit_n=0,bs=0.,base_bs=0.,correct=0,base_correct=0)
        db.commit()
    @staticmethod
    def clip(x): return max(-1.,min(1.,x))
    def features(self,s):
        rows=self.db.execute('SELECT start,o,c,volume,buy,sell,book_imb,usable FROM bars WHERE start<=? ORDER BY start DESC LIMIT 4',(s,)).fetchall()
        if len(rows)!=4 or any(r[0]!=s-i*STEP or r[7]!=1 or r[6] is None or r[1]<=0 or r[2]<=0 or r[3]<=0 for i,r in enumerate(rows)): return None
        r=rows[0]; avg=sum(x[3] for x in rows[1:])/3
        x=[1., self.clip((r[4]-r[5])/r[3]),self.clip(r[6]), self.clip(math.log(r[2]/r[1])/.005),self.clip(math.log(r[2]/rows[1][2])/.005),self.clip(math.log(r[2]/rows[3][2])/.01),self.clip(math.log(r[3]/avg)/2)]
        return (r[2],x) if all(math.isfinite(a) for a in x) else None
    def prob(self,x):
        z=max(-12.,min(12.,sum(a*b for a,b in zip(self.m['w'],x))))
        return 1/(1+math.exp(-z))
    def step(self,s):
        # Caller commits this together with the new bar. No historical replay.
        m=self.m
        for a,t,origin,raw,p,base,audit in self.db.execute('SELECT start,target,origin,features,p,base,audit FROM ai58_forecasts WHERE outcome=\'pending\' AND target<=?',(s,)).fetchall():
            path=self.db.execute('SELECT start,c,usable FROM bars WHERE start>? AND start<=? ORDER BY start',(a,t)).fetchall()
            if len(path)!=HORIZON or any(r[0]!=a+(i+1)*STEP or r[2]!=1 for i,r in enumerate(path)):
                self.db.execute("UPDATE ai58_forecasts SET outcome='gap' WHERE start=?",(a,)); continue
            y=int(path[-1][1]>origin); x=json.loads(raw)
            # score the originally recorded forecast, before learning its label
            if audit:
                m['audit_n']+=1; m['bs']+=(p-y)**2; m['base_bs']+=(base-y)**2
                m['correct']+=int((p>=.5)==bool(y)); m['base_correct']+=int((base>=.5)==bool(y))
            current=self.prob(x); lr=.08/math.sqrt(1+m['n']/500)
            m['w']=[max(-8.,min(8.,w+lr*((y-current)*v-(0.001*w if i else 0.)))) for i,(w,v) in enumerate(zip(m['w'],x))]
            m['n']+=1; m['up']+=y
            self.db.execute("UPDATE ai58_forecasts SET outcome='settled',actual=? WHERE start=?",(y,a))
        if not self.db.execute("SELECT 1 FROM ai58_forecasts WHERE outcome='pending' LIMIT 1").fetchone():
            f=self.features(s)
            if f:
                origin,x=f; p=self.prob(x); base=(m['up']+1)/(m['n']+2)
                self.db.execute('INSERT OR IGNORE INTO ai58_forecasts(start,target,origin,features,p,base,audit) VALUES (?,?,?,?,?,?,?)',(s,s+HORIZON*STEP,origin,json.dumps(x),p,base,int(m['n']>=MIN_TRAIN)))
        self.db.execute('INSERT OR REPLACE INTO ai58_state VALUES(1,?)',(json.dumps(m),))
    def state(self):
        m=self.m; n=m['audit_n']; b=m['bs']/n if n else None; bb=m['base_bs']/n if n else None
        ready=m['n']>=MIN_TRAIN and n>=MIN_AUDIT and b<bb
        f=self.db.execute("SELECT start,target,p FROM ai58_forecasts WHERE outcome='pending' ORDER BY start DESC LIMIT 1").fetchone()
        # Timestamp is bar START; close occurs STEP later. Never show stale output.
        fresh=bool(f and now()<f[1]+STEP and now()>=f[0]+STEP)
        gaps=self.db.execute("SELECT count(*) FROM ai58_forecasts WHERE outcome='gap'").fetchone()[0]
        return dict(train=m['n'],audit=n,min_train=MIN_TRAIN,min_audit=MIN_AUDIT,brier=b,baseline_brier=bb,accuracy=m['correct']/n if n else None,baseline_accuracy=m['base_correct']/n if n else None,gaps=gaps,ready=ready,p_up=f[2] if ready and fresh else None,target=f[1]+STEP if ready and fresh else None,status='비교 검증 통과 (연구용)' if ready else '기준 모델 미통과' if n>=MIN_AUDIT else '학습/검증 데이터 수집 중')

class Flow510:
    def __init__(self,db,kind):
        self.kind=kind
        self.dim=5 if kind=="price" else 14
        self.db=db
        db.execute(f'CREATE TABLE IF NOT EXISTS ai510_{self.kind}_state (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL)')
        db.execute(f'CREATE TABLE IF NOT EXISTS ai510_{self.kind}_forecasts (start INTEGER PRIMARY KEY, target INTEGER NOT NULL, origin REAL NOT NULL, features TEXT NOT NULL, p REAL NOT NULL, base REAL NOT NULL, audit INTEGER NOT NULL, actual INTEGER, outcome TEXT NOT NULL DEFAULT \'pending\')')
        row=db.execute(f'SELECT payload FROM ai510_{self.kind}_state WHERE id=1').fetchone()
        self.m=json.loads(row[0]) if row else dict(w=[0.]*self.dim,n=0,up=0,audit_n=0,bs=0.,base_bs=0.,correct=0,base_correct=0)
        db.commit()
    @staticmethod
    def clip(x): return max(-1.,min(1.,x))
    def features(self,s):
        rows=self.db.execute('SELECT b.start,b.o,b.c,b.volume,b.buy,b.sell,b.book_imb,b.usable,x.large_buy,x.large_sell,x.large_n FROM bars b LEFT JOIN flow510_bars x ON b.start=x.start WHERE b.start<=? ORDER BY b.start DESC LIMIT 12',(s,)).fetchall()
        if len(rows)!=12 or any(r[0]!=s-i*STEP or r[7]!=1 or r[6] is None or r[8] is None or r[1]<=0 or r[2]<=0 or r[3]<=0 for i,r in enumerate(rows)): return None
        r=rows[0]; clip=self.clip
        ret=lambda k:clip(math.log(r[2]/rows[k-1][1])/.015)
        imb=lambda k:clip(sum(a[4]-a[5] for a in rows[:k])/sum(a[3] for a in rows[:k]))
        x=[1.,clip(math.log(r[2]/r[1])/.005),ret(4),ret(12),clip(math.log(r[3]/(sum(a[3] for a in rows[1:])/11))/2)]
        if self.kind=='flow':
            x += [imb(1),imb(4),imb(12),clip(r[6]),clip(sum(a[6] for a in rows[:4])/4),clip((r[8]-r[9])/r[3]),clip((r[8]+r[9])/r[3]),clip(imb(4)-ret(4)),clip(imb(12)-ret(12))]
        return (r[2],x) if all(math.isfinite(a) for a in x) else None
    def prob(self,x):
        z=max(-12.,min(12.,sum(a*b for a,b in zip(self.m['w'],x))))
        return 1/(1+math.exp(-z))
    def step(self,s):
        # Caller commits this together with the new bar. No historical replay.
        m=self.m
        for a,t,origin,raw,p,base,audit in self.db.execute(f'SELECT start,target,origin,features,p,base,audit FROM ai510_{self.kind}_forecasts WHERE outcome=\'pending\' AND target<=?',(s,)).fetchall():
            path=self.db.execute('SELECT start,c,usable FROM bars WHERE start>? AND start<=? ORDER BY start',(a,t)).fetchall()
            if len(path)!=HORIZON or any(r[0]!=a+(i+1)*STEP or r[2]!=1 for i,r in enumerate(path)):
                self.db.execute(f"UPDATE ai510_{self.kind}_forecasts SET outcome='gap' WHERE start=?",(a,)); continue
            y=int(path[-1][1]>origin); x=json.loads(raw)
            # score the originally recorded forecast, before learning its label
            if audit:
                m['audit_n']+=1; m['bs']+=(p-y)**2; m['base_bs']+=(base-y)**2
                m['correct']+=int((p>=.5)==bool(y)); m['base_correct']+=int((base>=.5)==bool(y))
            current=self.prob(x); lr=.08/math.sqrt(1+m['n']/500)
            m['w']=[max(-8.,min(8.,w+lr*((y-current)*v-(0.001*w if i else 0.)))) for i,(w,v) in enumerate(zip(m['w'],x))]
            m['n']+=1; m['up']+=y
            self.db.execute(f"UPDATE ai510_{self.kind}_forecasts SET outcome='settled',actual=? WHERE start=?",(y,a))
        if not self.db.execute(f"SELECT 1 FROM ai510_{self.kind}_forecasts WHERE outcome='pending' LIMIT 1").fetchone():
            f=self.features(s)
            if f:
                origin,x=f; p=self.prob(x); base=(m['up']+1)/(m['n']+2)
                self.db.execute(f'INSERT OR IGNORE INTO ai510_{self.kind}_forecasts(start,target,origin,features,p,base,audit) VALUES (?,?,?,?,?,?,?)',(s,s+HORIZON*STEP,origin,json.dumps(x),p,base,int(m['n']>=MIN_TRAIN)))
        self.db.execute(f'INSERT OR REPLACE INTO ai510_{self.kind}_state VALUES(1,?)',(json.dumps(m),))
    def state(self):
        m=self.m; n=m['audit_n']; b=m['bs']/n if n else None; bb=m['base_bs']/n if n else None
        ready=m['n']>=MIN_TRAIN and n>=MIN_AUDIT and b<bb
        f=self.db.execute(f"SELECT start,target,p FROM ai510_{self.kind}_forecasts WHERE outcome='pending' ORDER BY start DESC LIMIT 1").fetchone()
        # Timestamp is bar START; close occurs STEP later. Never show stale output.
        fresh=bool(f and now()<f[1]+STEP and now()>=f[0]+STEP)
        gaps=self.db.execute(f"SELECT count(*) FROM ai510_{self.kind}_forecasts WHERE outcome='gap'").fetchone()[0]
        return dict(train=m['n'],audit=n,min_train=MIN_TRAIN,min_audit=MIN_AUDIT,brier=b,baseline_brier=bb,accuracy=m['correct']/n if n else None,baseline_accuracy=m['base_correct']/n if n else None,gaps=gaps,ready=ready,p_up=f[2] if ready and fresh else None,target=f[1]+STEP if ready and fresh else None,status='비교 검증 통과 (연구용)' if ready else '기준 모델 미통과' if n>=MIN_AUDIT else '학습/검증 데이터 수집 중')

# V5.11–19: independent depth/derivatives and causal multi-horizon learners.
DEPTH=f'orderbook.50.{SYMBOL}'; TICKER=f'tickers.{SYMBOL}'; LIQ=f'allLiquidation.{SYMBOL}'
TOPICS += [DEPTH,TICKER,LIQ] + [f'kline.{tf}.{SYMBOL}' for tf in (5,15,60,240)]
HORIZONS=(5,10,20,60)

def finite(v):
    x=float(v)
    if not math.isfinite(x): raise ValueError('nonfinite market data')
    return x

def clip519(x): return max(-1.,min(1.,x))

def depthbar(): return dict(samples={},bid_drop=0.,ask_drop=0.,long_liq=0.,short_liq=0.,liq_n=0,reset=False)

class Depth519:
    def __init__(self,db):
        self.db=db
        db.execute('''CREATE TABLE IF NOT EXISTS depth519_bars(start INTEGER PRIMARY KEY, samples INTEGER, imb5 REAL, imb20 REAL, imb50 REAL, bid50 REAL, ask50 REAL, bid_wall REAL, ask_wall REAL, bid_wall_qty REAL, ask_wall_qty REAL, bid_drop REAL, ask_drop REAL, oi REAL, funding REAL, long_liq REAL, short_liq REAL, liq_n INTEGER, usable INTEGER, reason TEXT)''')
        self.reset()
    def reset(self):
        self.bids={}; self.asks={}; self.u=None; self.seq=None; self.ts=0; self.ticker={}; self.ticker_ts=0; self.live={}; self.bars={}; self.liq_seen=OrderedDict(); self.last_sample=-1
    def feed(self,m,t,start):
        topic=m.get('topic'); d=m.get('data'); ts=int(m.get('cts',m.get('ts',t)))
        if abs(ts-t)>60000: return
        if topic==TICKER:
            if m.get('type')=='snapshot': self.ticker={}
            self.ticker.update({k:finite(d[k]) for k in ('openInterest','fundingRate','markPrice') if d.get(k) not in (None,'')}); self.ticker_ts=ts
        elif topic==LIQ:
            # No unique liquidation ID: dedup identical packets, not individual events.
            key=(m.get('ts'),json.dumps(d,sort_keys=True))
            if key in self.liq_seen: return
            self.liq_seen[key]=None
            if len(self.liq_seen)>10000: self.liq_seen.popitem(last=False)
            for v in d:
                dt=int(v['T']); qty=finite(v['v']); side=v['S']
                if dt<start or abs(dt-t)>60000 or qty<=0 or side not in ('Buy','Sell'): continue
                a=self.bars.setdefault(bucket(dt),depthbar()); a['long_liq' if side=='Buy' else 'short_liq']+=qty; a['liq_n']+=1
        elif topic==DEPTH:
            typ=m.get('type'); u=int(d['u']); seq=int(d['seq']); snapshot=typ=='snapshot' or u==1
            if not snapshot and (self.u is None or u<=self.u or seq<self.seq): return
            if typ not in ('snapshot','delta'): return
            a=self.bars.setdefault(bucket(ts),depthbar()) if ts>=start else depthbar()
            if snapshot:
                if self.u is not None: a['reset']=True
                self.bids={}; self.asks={}
            # Only count reductions at prices remaining within the visible depth.
            # These include fills, cancels and amendments; no cancellation claim.
            for side,book,drop in (('b',self.bids,'bid_drop'),('a',self.asks,'ask_drop')):
                old=book.copy() if not snapshot else {}
                for p,q in d.get(side,[]):
                    p,q=finite(p),finite(q)
                    if p<=0 or q<0: raise ValueError('invalid depth')
                    if q==0: book.pop(p,None)
                    else: book[p]=q
                prices=sorted(book,reverse=side=='b')[:50]
                for p in list(book):
                    if p not in prices: del book[p]
                if prices and old:
                    edge=prices[-1]
                    a[drop]+=sum(max(0.,q-book.get(p,0.)) for p,q in old.items() if (p>edge if side=='b' else p<edge))
            self.u=u; self.seq=seq; self.ts=ts
            if not self.bids or not self.asks or max(self.bids)>=min(self.asks):
                a['reset']=True; self.live={}; self.u=None; self.seq=None; return
            # Snapshot metrics at most once per event-time second; raw deltas not persisted.
            if ts//1000<=self.last_sample: return
            self.last_sample=ts//1000
            b=sorted(self.bids.items(),reverse=True); q=sorted(self.asks.items())
            def imb(k):
                x=sum(v for _,v in b[:k]); y=sum(v for _,v in q[:k]); return (x-y)/(x+y) if x+y else 0.
            bw=max(b,key=lambda z:z[1]); aw=max(q,key=lambda z:z[1]); cluster=lambda rows: max((rows[i:i+5] for i in range(max(1,len(rows)-4))),key=lambda chunk:sum(v for _,v in chunk)); bc=cluster(b); ac=cluster(q); ticker=self.ticker if 0<=ts-self.ticker_ts<=10000 else {}
            self.live=dict(ts=ts,imb5=imb(5),imb20=imb(20),imb50=imb(50),bid50=sum(self.bids.values()),ask50=sum(self.asks.values()),bid_wall=bw[0],ask_wall=aw[0],bid_wall_qty=bw[1],ask_wall_qty=aw[1],oi=ticker.get('openInterest'),funding=ticker.get('fundingRate'),bid_levels=len(b),ask_levels=len(q),bid_zone=[min(p for p,_ in bc),max(p for p,_ in bc),sum(v for _,v in bc)],ask_zone=[min(p for p,_ in ac),max(p for p,_ in ac),sum(v for _,v in ac)])
            if ts>=start: a['samples'][ts//1000]=self.live.copy()
    def settle(self,s,base_ok):
        a=self.bars.pop(s,depthbar()); ss=sorted(a['samples'].items()); samples=[v for _,v in ss]; n=len(samples); last=samples[-1] if n else {}
        reason=[]
        if not base_ok: reason.append('base_quality')
        if n<120 or not n or ss[0][0]>s//1000+5 or ss[-1][0]<(s+STEP)//1000-6 or any(b[0]-a[0]>10 for a,b in zip(ss,ss[1:])): reason.append('depth_sparse')
        if a['reset']: reason.append('depth_reset')
        if any(v['bid_levels']<50 or v['ask_levels']<50 for v in samples): reason.append('depth_levels')
        if last.get('oi') is None or last.get('funding') is None: reason.append('ticker_missing')
        avg=lambda k:sum(v[k] for v in samples)/n if n else None
        self.db.execute('INSERT OR IGNORE INTO depth519_bars VALUES('+','.join('?'*20)+')',(s,n,avg('imb5'),avg('imb20'),avg('imb50'),*[last.get(k) for k in ('bid50','ask50','bid_wall','ask_wall','bid_wall_qty','ask_wall_qty')],a['bid_drop'],a['ask_drop'],last.get('oi'),last.get('funding'),a['long_liq'],a['short_liq'],a['liq_n'],int(not reason),','.join(reason) or 'checks_passed'))
    def prune(self,t):
        for s in list(self.bars):
            if s<t-3*STEP: del self.bars[s]
    def state(self,t):
        a=self.bars.get(bucket(t),depthbar()); live=self.live.copy() if self.live and 0<=t-self.live['ts']<10000 else {}
        if 0<=t-self.ticker_ts<10000: live.update(oi=self.ticker.get('openInterest'),funding=self.ticker.get('fundingRate'))
        n,u=self.db.execute('SELECT count(*),coalesce(sum(usable),0) FROM depth519_bars').fetchone()
        return dict(live=live,stored=n,usable=u,**{k:a[k] for k in ('bid_drop','ask_drop','long_liq','short_liq','liq_n')})

class Path519:
    # Each horizon has one pending forecast; all candidates see identical origins/labels.
    # Direction logistic and clipped log-return regression, scored before learning.
    names=('price','flow','depth'); dims=(5,14,22)
    def __init__(self,db,flow):
        self.db=db; self.flow=flow
        db.execute('CREATE TABLE IF NOT EXISTS path519_state(h INTEGER PRIMARY KEY,payload TEXT NOT NULL)')
        db.execute("CREATE TABLE IF NOT EXISTS path519_forecasts(start INTEGER,h INTEGER,target INTEGER,origin REAL,features TEXT,probs TEXT,returns TEXT,baseline REAL,audit INTEGER,actual REAL,outcome TEXT DEFAULT 'pending',PRIMARY KEY(start,h))")
        self.models={}
        for h in HORIZONS:
            row=db.execute('SELECT payload FROM path519_state WHERE h=?',(h,)).fetchone()
            self.models[h]=json.loads(row[0]) if row else dict(n=0,up=0,audit=0,w=[[0.]*d for d in self.dims],r=[[0.]*d for d in self.dims],bs=[0.]*4,mae=[0.]*4,correct=[0]*4,recent=[])
    def features(self,s):
        f=self.flow.features(s)
        if f is None: return None
        origin,x=f
        rr=self.db.execute('SELECT start,imb5,imb20,imb50,bid_drop,ask_drop,oi,funding,long_liq,short_liq,usable FROM depth519_bars WHERE start<=? ORDER BY start DESC LIMIT 4',(s,)).fetchall()
        if len(rr)!=4 or any(r[0]!=s-i*STEP or r[-1]!=1 or r[6] is None or r[6]<=0 for i,r in enumerate(rr)): return None
        r=rr[0]; v=self.db.execute('SELECT volume FROM bars WHERE start=?',(s,)).fetchone()[0]
        extras=[r[1],r[2],r[3],clip519((r[4]-r[5])/max(v,1)),clip519(math.log(r[6]/rr[-1][6])/.01),clip519(r[7]/.001),clip519((r[9]-r[8])/max(v,1)),clip519((r[9]+r[8])/max(v,1))]
        if not all(math.isfinite(a) for a in extras): return None
        return origin,[x[:5],x,x+extras]
    @staticmethod
    def predict(m,xs):
        p=[1/(1+math.exp(-max(-12.,min(12.,sum(a*b for a,b in zip(w,x)))))) for w,x in zip(m['w'],xs)]
        r=[clip519(sum(a*b for a,b in zip(w,x)))*.03 for w,x in zip(m['r'],xs)]
        return p,r
    def step(self,s):
        f=None
        for h,m in self.models.items():
            for a,t,origin,raw,pr,ret,base,audit in self.db.execute("SELECT start,target,origin,features,probs,returns,baseline,audit FROM path519_forecasts WHERE h=? AND outcome='pending' AND target<=?",(h,s)).fetchall():
                path=self.db.execute('SELECT start,c,usable FROM bars WHERE start>? AND start<=? ORDER BY start',(a,t)).fetchall()
                if len(path)!=h or any(r[0]!=a+(i+1)*STEP or r[2]!=1 for i,r in enumerate(path)):
                    self.db.execute("UPDATE path519_forecasts SET outcome='gap' WHERE start=? AND h=?",(a,h)); continue
                actual=math.log(path[-1][1]/origin); y=int(actual>0); xs=json.loads(raw); pp=json.loads(pr)+[base]; rs=json.loads(ret)+[0.]
                if audit:
                    bs=[(p-y)**2 for p in pp]; mae=[abs(p-actual) for p in rs]; hit=[int((p>=.5)==bool(y)) for p in pp]
                    m['audit']+=1
                    for k,vals in [('bs',bs),('mae',mae),('correct',hit)]: m[k]=[a+b for a,b in zip(m[k],vals)]
                    m['recent']=(m['recent']+[[bs,mae,hit]])[-50:]
                cp,cr=self.predict(m,xs); lr=.08/math.sqrt(1+m['n']/500)
                for i,x in enumerate(xs):
                    m['w'][i]=[max(-8.,min(8.,w+lr*((y-cp[i])*v-.001*w))) for w,v in zip(m['w'][i],x)]
                    err=clip519(actual/.03)-cr[i]/.03
                    m['r'][i]=[max(-2.,min(2.,w+lr*.25*(err*v-.001*w))) for w,v in zip(m['r'][i],x)]
                m['n']+=1; m['up']+=y
                self.db.execute("UPDATE path519_forecasts SET outcome='settled',actual=? WHERE start=? AND h=?",(actual,a,h))
            if not self.db.execute("SELECT 1 FROM path519_forecasts WHERE h=? AND outcome='pending'",(h,)).fetchone():
                if f is None: f=self.features(s)
                if f:
                    origin,xs=f; p,r=self.predict(m,xs); base=(m['up']+1)/(m['n']+2)
                    self.db.execute('INSERT OR IGNORE INTO path519_forecasts(start,h,target,origin,features,probs,returns,baseline,audit) VALUES(?,?,?,?,?,?,?,?,?)',(s,h,s+h*STEP,origin,json.dumps(xs),json.dumps(p),json.dumps(r),base,int(m['n']>=MIN_TRAIN)))
            self.db.execute('INSERT OR REPLACE INTO path519_state VALUES(?,?)',(h,json.dumps(m)))
    def state(self,t,connected):
        out=[]
        for h,m in self.models.items():
            n=m['audit']; rec=m['recent']; bs=[v/n if n else None for v in m['bs']]; mae=[v/n if n else None for v in m['mae']]; acc=[v/n if n else None for v in m['correct']]
            rb=[sum(x[0][i] for x in rec)/len(rec) for i in range(4)] if rec else [None]*4
            rm=[sum(x[1][i] for x in rec)/len(rec) for i in range(4)] if rec else [None]*4
            # Compare both all-time and recent 50 against naive baseline; selection is research-only.
            good=[i for i in range(3) if n>=MIN_AUDIT and len(rec)>=50 and bs[i]<bs[3] and rb[i]<rb[3] and acc[i]>=acc[3]]
            paths=[i for i in range(3) if n>=MIN_AUDIT and len(rec)>=50 and mae[i]<mae[3] and rm[i]<rm[3]]
            winner=min(good,key=lambda i:rb[i]) if good else None; pw=min(paths,key=lambda i:rm[i]) if paths else None
            row=self.db.execute("SELECT start,target,origin,probs,returns FROM path519_forecasts WHERE h=? AND outcome='pending' ORDER BY start DESC LIMIT 1",(h,)).fetchone()
            fresh=bool(connected and row and row[0]+STEP<=t<row[1]+STEP)
            # Display frozen forecast, not a forecast re-anchored to current price.
            out.append(dict(h=h,train=m['n'],audit=n,brier=bs,mae=mae,accuracy=acc,recent_brier=rb,winner=self.names[winner] if winner is not None else None,path_winner=self.names[pw] if pw is not None else None,p_up=json.loads(row[3])[winner] if fresh and winner is not None else None,price=row[2]*math.exp(json.loads(row[4])[pw]) if fresh and pw is not None else None,origin=row[2] if fresh else None,start=row[0]+STEP if fresh else None,target=row[1]+STEP if fresh else None))
        return out

class Notify519:
    def __init__(self,db):
        self.db=db; self.token=os.getenv('TELEGRAM_BOT_TOKEN',''); self.chat=os.getenv('TELEGRAM_CHAT_ID',''); self.research=os.getenv('TELEGRAM_RESEARCH','0')=='1'; self.enabled=bool(re.fullmatch(r'\d+:[A-Za-z0-9_-]+',self.token) and re.fullmatch(r'-?\d+',self.chat))
        db.execute("CREATE TABLE IF NOT EXISTS notify519(id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER, kind TEXT, body TEXT, status TEXT DEFAULT 'pending', attempts INTEGER DEFAULT 0, next_at INTEGER DEFAULT 0)")
        db.execute('CREATE TABLE IF NOT EXISTS tv519_context(id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER, text TEXT, context TEXT)')
    def enqueue(self,kind,body):
        if self.enabled: return self.db.execute('INSERT INTO notify519(at,kind,body) VALUES(?,?,?)',(now(),kind,body[:3500])).lastrowid
    def state(self):
        counts=dict(self.db.execute('SELECT status,count(*) FROM notify519 GROUP BY status').fetchall()); return dict(enabled=self.enabled,research=self.research,counts=counts)
    async def run(self):
        if not self.enabled: return
        async with ClientSession() as session:
            while True:
                t=now(); self.db.execute("UPDATE notify519 SET status='expired' WHERE status='pending' AND (at<? OR (kind IN ('a_confirm567','exit560','a567_plan') AND at<?))",(t-300000,t-30000)); self.db.commit()
                if self.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='exit567_events'").fetchone():
                    self.db.execute("UPDATE notify519 SET status='expired' WHERE kind='exit560' AND status='pending' AND EXISTS (SELECT 1 FROM exit567_events e JOIN independent567 i ON i.start=e.start WHERE e.notification=notify519.id AND i.status!='open')");self.db.commit()
                row=self.db.execute("SELECT id,body,attempts FROM notify519 WHERE status='pending' AND next_at<=? ORDER BY id LIMIT 1",(t,)).fetchone()
                if not row: await asyncio.sleep(2); continue
                i,body,a=row; ok=False; wait=15
                try:
                    async with session.post('https://api.telegram.org/bot'+self.token+'/sendMessage',json={'chat_id':self.chat,'text':body},timeout=10) as r:
                        j=await r.json(); ok=r.status==200 and j.get('ok') is True; wait=max(15,min(120,int(j.get('parameters',{}).get('retry_after',15))))
                except (Exception,) : pass # Never expose URL/token or response body in logs.
                self.db.execute('UPDATE notify519 SET status=?,attempts=?,next_at=? WHERE id=?',('sent' if ok else 'failed' if a>=2 else 'pending',a+1,now()+wait*1000,i)); self.db.commit()
                await asyncio.sleep(2)

# V5.30: paper-only decisions, causal feature memory and observed depth history.
TP530=.00395; SL530=.0025; COST530=.00095; HOLD530=120
MIN_TP567=.00295
BE567=(SL530+COST530)/(TP530+SL530)
OFFSETS530=(0.0005,0.001,0.0015)
class Research530:
    names=('short','medium','long'); rates=(.12,.04,.012); dim=34
    def __init__(self,c):
        self.c=c; self.db=c.db
        self.db.executescript('''CREATE TABLE IF NOT EXISTS paper567(id INTEGER PRIMARY KEY, event TEXT NOT NULL, strategy TEXT NOT NULL, source TEXT, at INTEGER, side INTEGER, ref REAL, due INTEGER, limit_px REAL, entry REAL, entered INTEGER, last_bar INTEGER, status TEXT, exit_px REAL, ended INTEGER, net REAL, UNIQUE(event,strategy));
        CREATE INDEX IF NOT EXISTS paper567_active ON paper567(status,strategy);
        CREATE TABLE IF NOT EXISTS memory567(event TEXT PRIMARY KEY, at INTEGER, source TEXT, side INTEGER, x TEXT, tv_p REAL, probs TEXT, pick INTEGER, accepted INTEGER, audit INTEGER, outcome INTEGER, net REAL, ended INTEGER);
        CREATE TABLE IF NOT EXISTS model567(id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT);
        CREATE TABLE IF NOT EXISTS heat530(at INTEGER PRIMARY KEY, mid REAL, lo REAL, hi REAL, levels TEXT);''')
        row=self.db.execute('SELECT payload FROM model567 WHERE id=1').fetchone()
        self.m=json.loads(row[0]) if row else dict(n=0,w=[[0.]*self.dim for _ in self.names])
        self.heat_last=self.db.execute("SELECT max(at) FROM heat530").fetchone()[0]
    def heat(self,t):
        d=self.c.depth519; at=t//60000*60000
        if not self.c.acks or not d.bids or not d.asks or not 0<=t-d.ts<=3000 or len(d.bids)<50 or len(d.asks)<50: return
        if self.heat_last is not None and at<=self.heat_last: return
        levels={}
        for book,side in ((d.bids,0),(d.asks,1)):
            for p,q in book.items():
                k=math.floor(p/5)*5; a=levels.setdefault(k,[0.,0.]); a[side]+=q
        self.db.execute('INSERT OR IGNORE INTO heat530 VALUES(?,?,?,?,?)',(at,(max(d.bids)+min(d.asks))/2,min(d.bids),max(d.asks),json.dumps([[k,*v] for k,v in sorted(levels.items())])))
        self.db.execute('DELETE FROM heat530 WHERE at<?',(at-7*86400000,)); self.db.commit(); self.heat_last=at
    def features(self,t,side,p):
        # All sources are observed before the alert. Missing inputs use explicit masks.
        s=self.db.execute('SELECT max(start) FROM bars WHERE start+?<=?',(STEP,t)).fetchone()[0]
        ff=self.c.flow510.features(s) if s is not None and t-(s+STEP)<2*STEP else None
        dd=self.c.path519.features(s) if ff else None
        x=[1.,side,(p-.5)*2, float(ff is not None),float(dd is not None)]
        vals=dd[1][2][1:] if dd else ff[1][1:]+[0.]*8 if ff else [0.]*21
        paths=self.c.path519.state(t,self.c.connected and self.c.acks and 0<=t-self.c.last<30000)
        pathx=[v for r in paths for v in (0. if r["p_up"] is None else (r["p_up"]-.5)*2, float(r["p_up"] is not None))]
        return x+[clip519(v) for v in vals]+pathx
    def probs(self,x):
        return [1/(1+math.exp(-max(-12,min(12,sum(a*b for a,b in zip(w,x)))))) for w in self.m['w']]
    def comparison(self):
        # Frozen forecasts, identical TV candidate outcomes; last 500 audited cases.
        rows=self.db.execute("SELECT tv_p,probs,outcome,net,accepted,pick FROM memory567 WHERE audit=1 AND outcome IS NOT NULL AND json_extract(x,'$[3]')=1 ORDER BY ended DESC LIMIT 500").fetchall()
        n=len(rows); out=[]; recent=rows[:50]
        for i in range(3):
            pp=[(r[0],json.loads(r[1])[i],r[2],r[3]) for r in rows]; rr=pp[:50]
            chosen=[r for r in pp if r[1]>=.70]; rc=[r for r in rr if r[1]>=.70]
            avg=lambda a,j:sum(v[j] for v in a)/len(a) if a else None
            bs=lambda a,j:sum((v[j]-v[2])**2 for v in a)/len(a) if a else None
            b=bs(pp,1); base=bs(pp,0); rb=bs(rr,1); rbase=bs(rr,0)
            ok=n>=100 and len(chosen)>=max(40,math.ceil(.7*n)) and len(rc)>=35 and b<base and rb<rbase and avg(chosen,2)>=avg(pp,2) and avg(chosen,3)>=avg(pp,3) and avg(rc,3)>=avg(rr,3) and avg(chosen,3)>0 and avg(rc,3)>0 and avg(chosen,2)>BE567
            out.append(dict(name=self.names[i],n=n,kept=len(chosen),brier=b,base_brier=base,recent_brier=rb,win=avg(chosen,2),net=avg(chosen,3),ready=bool(ok)))
        return out
    def add(self,event,strategy,source,t,side,ref,limit=None):
        if strategy!='TV_train' and self.db.execute("SELECT 1 FROM paper567 WHERE strategy=? AND status IN ('waiting','open')",(strategy,)).fetchone(): return False
        # Strictly future full bar, not the already elapsed signal candle.
        due=bucket(t)+STEP
        return bool(self.db.execute('INSERT OR IGNORE INTO paper567(event,strategy,source,at,side,ref,due,limit_px,status) VALUES(?,?,?,?,?,?,?,?,?)',(event,strategy,source,t,side,ref,due,limit,'waiting')).rowcount)
    def receive(self,raw,t):
        b=re.fullmatch(r'V4\.27 (LONG|SHORT) \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| ([0-9.]+) \| P ([0-9.]+)% \| ([^\r\n]{1,80})',raw)
        a=re.fullmatch(r'(반전|추세) (롱|숏) \| AI TP 선도달 확률 추정 ([0-9.]+)% \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| 신호가 ([0-9.]+) \| TP ([0-9.]+)% SL ([0-9.]+)% \| ROI567',raw)
        try:
            if b: side=1 if b[1]=='LONG' else -1; ref=finite(b[3]); p=finite(b[4])/100; source='A_relay' if b[5]=='A 기본 대체' else 'B_verified'
            elif a and abs(float(a[6])-TP530*100)<1e-9 and abs(float(a[7])-SL530*100)<1e-9: side=1 if a[2]=='롱' else -1; ref=finite(a[5]); p=finite(a[3])/100; source='A_direct'
            else: return None
        except ValueError: return None
        if not (ref>0 and BE567<p<=1): return None
        event=f'{source}:{bucket(t)}:{side}'
        self.add(event,source,source,t,side,ref)
        # One pooled baseline to avoid overlapping labels or duplicated A relay/direct signals.
        # Keep the original nonoverlapping pool for audit; additional signals train only.
        if self.db.execute('SELECT 1 FROM memory567 WHERE at>=? AND at<? AND side=?',(bucket(t),bucket(t)+STEP,side)).fetchone(): return dict(source=source,decision='동일 봉 방향 중복')
        pooled=self.add(event,'TV_pool',source,t,side,ref)
        if not pooled:
            if self.db.execute("SELECT count(*) FROM paper567 WHERE strategy='TV_train' AND status IN ('waiting','open')").fetchone()[0]>=120: return dict(source=source,decision='병렬 학습 한도')
            x=self.features(t,side,p)
            if x[3]!=1: return dict(source=source,decision='병렬 학습 정상 수급 대기')
            if not self.add(event,'TV_train',source,t,side,ref): return dict(source=source,decision='중복 후보')
            self.db.execute('INSERT INTO memory567 VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL)',(event,t,source,side,json.dumps(x),p,json.dumps(self.probs(x)),-1,0,0))
            return dict(source=source,decision='병렬 연구 학습 후보')
        x=self.features(t,side,p); pp=self.probs(x); stats=self.comparison(); choices=[i for i,v in enumerate(stats) if v['ready']]
        pick=min(choices,key=lambda i:stats[i]['recent_brier']) if choices else -1
        accepted=pick>=0 and pp[pick]>=.70 and self.m.get('effective_n',self.m['n'])>=200 and x[3]==1 and self.c.connected and self.c.acks and 0<=t-self.c.last<30000
        self.db.execute('INSERT INTO memory567 VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL)',(event,t,source,side,json.dumps(x),p,json.dumps(pp),pick,int(accepted),int(self.m.get('effective_n',self.m['n'])>=200)))
        if accepted: self.add(event,'integrated',source,t,side,ref)
        if not self.db.execute("SELECT 1 FROM paper567 WHERE strategy LIKE 'limit_%' AND status IN ('waiting','open')").fetchone():
            self.add(event,'limit_market',source,t,side,ref)
            for off in OFFSETS530: self.add(event,f'limit_{off*10000:.0f}bp',source,t,side,ref,ref*(1-side*off))
        return dict(source=source,decision='통합 모의 후보' if accepted else '통합 검증 대기/보류',p=pp[pick] if pick>=0 else None,model=self.names[pick] if pick>=0 else None)
    def settle(self,s):
        row=price_bar(self.db,s)
        if not row: return
        o,h,l,c,usable=row
        for id,event,strategy,side,due,limit,entry,entered,last,status in self.db.execute("SELECT id,event,strategy,side,due,limit_px,entry,entered,last_bar,status FROM paper567 WHERE status IN ('waiting','open') AND due<=?",(s,)).fetchall():
            if last is not None and s<=last: continue
            reason=None; px=None; net=None; new_entry=False
            if not usable or (last is None and s!=due) or (last is not None and s!=last+STEP): reason='gap'
            elif status=='waiting':
                if limit is None or (l<limit if side==1 else h>limit):
                    entry=o if limit is None else limit; entered=s; status='open'; new_entry=True
                elif s>=due+4*STEP: reason='unfilled'
            if status=='open' and reason is None:
                tp=entry*(1+side*TP530); sl=entry*(1-side*SL530)
                stop=l<=sl if side==1 else h>=sl; target=h>=tp if side==1 else l<=tp
                # Stop first if both; limit fill bar cannot take profit unless later bar.
                if stop: reason='SL'; px=min(sl,o) if side==1 else max(sl,o)
                elif target and not(new_entry and limit is not None): reason='TP'; px=tp
                elif s>=entered+(HOLD530-1)*STEP: reason='timeout'; px=c
                if px is not None: net=side*(px/entry-1)-COST530
            self.db.execute('UPDATE paper567 SET entry=?,entered=?,last_bar=?,status=?,exit_px=?,ended=?,net=? WHERE id=?',(entry,entered,s,reason or status,px,s+STEP if reason else None,net,id))
            if strategy in ('TV_pool','TV_train') and reason:
                if net is not None:
                    mem=self.db.execute('SELECT x FROM memory567 WHERE event=? AND outcome IS NULL',(event,)).fetchone()
                    if mem:
                        y=int(reason=='TP'); x=json.loads(mem[0]); pp=self.probs(x)
                        # Discount overlapping training labels; never count them as independent audit.
                        weight=1.
                        if strategy=='TV_train':
                            overlap=self.db.execute("SELECT count(*) FROM paper567 WHERE strategy IN ('TV_pool','TV_train') AND due<=? AND (ended IS NULL OR ended>?)",(s,due)).fetchone()[0]
                            weight=1./max(1,overlap)
                        for i,lr in enumerate(self.rates): self.m['w'][i]=[max(-8,min(8,w+lr*weight*((y-pp[i])*v-.001*w))) for w,v in zip(self.m['w'][i],x)]
                        self.m['n']+=1; self.m['effective_n']=self.m.get('effective_n',self.m['n']-1)+weight; self.db.execute('UPDATE memory567 SET outcome=?,net=?,ended=? WHERE event=?',(y,net,s+STEP,event)); self.db.execute('INSERT OR REPLACE INTO model567 VALUES(1,?)',(json.dumps(self.m),))
                else: self.db.execute('UPDATE memory567 SET ended=? WHERE event=?',(s+STEP,event))
    def external(self,t,s):
        if not self.c.connected or not self.c.acks or not 0<=t-self.c.last<30000: return
        r=self.c.path519.state(t,True)[0]
        if r['start']!=s+STEP or r['p_up'] is None or max(r['p_up'],1-r['p_up'])<.70: return
        side=1 if r['p_up']>=.5 else -1
        self.add(f'ext:{s}','external','external',t,side,r['origin'])
    def state(self,t):
        stats={}
        for strategy in ('A_direct','A_relay','B_verified','TV_pool','external','integrated','limit_market','limit_5bp','limit_10bp','limit_15bp'):
            rows=self.db.execute('SELECT status,net,entry,ended FROM paper567 WHERE strategy=? ORDER BY ended,id',(strategy,)).fetchall(); valid=[r[1] for r in rows if r[1] is not None]; counts={k:sum(r[0]==k for r in rows) for k in ('waiting','open','TP','SL','timeout','gap','unfilled')}
            eq=peak=dd=0.; streak=maxstreak=0
            for v in valid:
                eq+=v; peak=max(peak,eq); dd=max(dd,peak-eq); streak=streak+1 if v<=0 else 0; maxstreak=max(maxstreak,streak)
            resolved=len(valid)+counts['unfilled']; stats[strategy]=dict(n=len(rows),settled=len(valid),win=sum(v>0 for v in valid)/len(valid) if valid else None,avg=sum(valid)/len(valid) if valid else None,net=eq,drawdown=dd,max_loss_streak=maxstreak,fill=len(valid)/resolved if resolved else None,per_intent=eq/resolved if resolved else None,**counts)
        # Only compare fully resolved common intents; do not silently drop missed fills.
        groups={}
        for event,k,status,net in self.db.execute("SELECT event,strategy,status,net FROM paper567 WHERE strategy LIKE 'limit_%'"):
            groups.setdefault(event,{})[k]=(status,net)
        paired=[g for g in groups.values() if len(g)==4 and all(st=='unfilled' or v is not None for st,v in g.values())]
        lc={}
        for k in ('limit_market','limit_5bp','limit_10bp','limit_15bp'):
            vals=[g[k][1] for g in paired]; filled=[v for v in vals if v is not None]; n=len(vals)
            lc[k]=dict(n=n,fill=len(filled)/n if n else None,win=sum(v>0 for v in filled)/len(filled) if filled else None,net=sum(filled)/n if n else None)
        eligible=[k for k,v in lc.items() if k!='limit_market' and v['n']>=40 and v['fill']>=.5 and v['net']>lc['limit_market']['net'] and v['win'] is not None and v['win']>=lc['limit_market']['win']]
        limit_pick=max(eligible,key=lambda k:lc[k]['net']) if eligible else None
        heat=self.db.execute('SELECT at,mid,lo,hi,levels FROM heat530 ORDER BY at DESC LIMIT 90').fetchall()
        memory={}
        for key,duration in [('24h',86400000),('30d',30*86400000),('all',None)]:
            n,w,loss=self.db.execute('SELECT count(*),coalesce(sum(outcome),0),coalesce(sum(1-outcome),0) FROM memory567 WHERE outcome IS NOT NULL AND (? IS NULL OR ended>=?)',(duration,t-duration if duration else 0)).fetchone(); memory[key]=dict(n=n,win=w,loss=loss)
        failure=self.db.execute("SELECT source,side,CASE WHEN json_extract(x,'$[3]')=0 THEN 'missing' WHEN json_extract(x,'$[6]')>.15 THEN 'up' WHEN json_extract(x,'$[6]')<-.15 THEN 'down' ELSE 'flat' END AS regime,count(*),sum(outcome) FROM memory567 WHERE outcome IS NOT NULL GROUP BY source,side,regime").fetchall()
        recent=self.db.execute('SELECT strategy,source,side,at,entry,status,net FROM paper567 ORDER BY id DESC LIMIT 15').fetchall()
        last=self.db.execute('SELECT at,source,probs,pick,accepted FROM memory567 ORDER BY at DESC LIMIT 1').fetchone()
        lr=self.db.execute("SELECT at,side,ref FROM paper567 WHERE strategy='limit_market' ORDER BY id DESC LIMIT 1").fetchone()
        limit_levels=dict(at=lr[0],side=lr[1],ref=lr[2],prices={f'limit_{off*10000:.0f}bp':lr[2]*(1-lr[1]*off) for off in OFFSETS530},expires=bucket(lr[0])+6*STEP) if lr else None
        return dict(stats=stats,limit_compare=lc,limit_pick=limit_pick,limit_levels=limit_levels,heat=[[a,m,l,h,json.loads(v)] for a,m,l,h,v in reversed(heat)],memory=memory,models=self.comparison(),trained=self.m['n'],effective_n=self.m.get('effective_n',self.m['n']),parallel=self.db.execute("SELECT count(*),coalesce(sum(status IN ('waiting','open')),0),coalesce(sum(status='gap'),0),coalesce(sum(net IS NOT NULL),0) FROM paper567 WHERE strategy='TV_train'").fetchone(),failure=failure,recent=recent,last=dict(at=last[0],source=last[1],probs=json.loads(last[2]),pick=last[3],accepted=bool(last[4])) if last else None)

# Shared, causal feature contract for historical archives and live Bybit bars.
import math
PRE_STEP=180000
PRE_HORIZONS=(5,10,20,60)
PRE_SCHEMA='bybit-btcusdt-trades-3m-v1'
PRE_DIMS={'price':5,'flow':12}

def pre_clip(x): return max(-1.,min(1.,x))
def pre_features(rows):
    # chronological tuples: start,o,c,volume,buy,sell,large_buy,large_sell,usable
    if len(rows)!=12: return None
    for i,r in enumerate(rows):
        if len(r)!=9 or r[0]!=rows[0][0]+i*PRE_STEP or r[8]!=1: return None
        if not all(math.isfinite(v) for v in r[1:8]) or min(r[1:4])<=0 or min(r[4:8])<0: return None
        if abs(r[4]+r[5]-r[3])>max(1e-5,r[3]*.001) or r[6]>r[4]+1e-5 or r[7]>r[5]+1e-5: return None
    r=rows[-1]; clip=pre_clip
    ret=lambda k:clip(math.log(r[2]/rows[-k][1])/.015)
    imb=lambda k:clip(sum(a[4]-a[5] for a in rows[-k:])/sum(a[3] for a in rows[-k:]))
    x=[1.,clip(math.log(r[2]/r[1])/.005),ret(4),ret(12),clip(math.log(r[3]/(sum(a[3] for a in rows[:-1])/11))/2)]
    flow=x+[imb(1),imb(4),imb(12),clip((r[6]-r[7])/r[3]),clip((r[6]+r[7])/r[3]),clip(imb(4)-ret(4)),clip(imb(12)-ret(12))]
    return {'price':x,'flow':flow}

def pre_prob(w,x):
    z=max(-35.,min(35.,sum(a*b for a,b in zip(w,x))))
    return 1/(1+math.exp(-z))

# Independent frozen pretrained model. Existing online models untouched.
import hashlib
class Pretrained533:
    def __init__(self,db):
        self.db=db
        db.executescript('''CREATE TABLE IF NOT EXISTS pre533_models (id TEXT PRIMARY KEY, imported INTEGER NOT NULL, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pre533_active (id INTEGER PRIMARY KEY CHECK(id=1), model TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pre533_forecasts (model TEXT NOT NULL,h INTEGER NOT NULL,start INTEGER NOT NULL,target INTEGER NOT NULL,origin REAL NOT NULL,p REAL NOT NULL,baseline REAL NOT NULL,actual INTEGER,outcome TEXT NOT NULL DEFAULT 'pending', PRIMARY KEY(model,h,start));''')
        db.commit()
    def active(self):
        r=self.db.execute('SELECT m.id,m.imported,m.payload FROM pre533_models m JOIN pre533_active a ON m.id=a.model WHERE a.id=1').fetchone()
        return (r[0],r[1],json.loads(r[2])) if r else None
    def install(self,p,t):
        def integer(v): return type(v) is int
        def number(v): return type(v) in (int,float) and math.isfinite(v)
        if not isinstance(p,dict) or p.get('schema')!=PRE_SCHEMA or p.get('exchange')!='BYBIT' or p.get('symbol')!='BTCUSDT': raise ValueError('모델 형식/거래소 불일치')
        start,end=p.get('start'),p.get('end'); days=p.get('days')
        if not all(integer(v) for v in (start,end,days)) or not 14<=days<=90 or start<=0 or end-start!=days*86400000 or start%86400000 or end>t: raise ValueError('학습 기간 오류')
        models=p.get('models')
        if not isinstance(models,list) or len(models)!=4 or any(not isinstance(m,dict) for m in models) or sorted(m.get('h',0) for m in models)!=list(PRE_HORIZONS): raise ValueError('예측 기간 오류')
        clean=[]
        for m in models:
            kind=m.get('kind'); w=m.get('w'); base=m.get('base'); train=m.get('train'); valid=m.get('validation'); test=m.get('test')
            if kind not in PRE_DIMS or not isinstance(w,list) or len(w)!=PRE_DIMS[kind] or not all(number(x) and abs(x)<=100 for x in w) or not number(base) or not 0<base<1 or not integer(train) or train<200: raise ValueError('가중치/표본 오류')
            def check(q):
                if not isinstance(q,dict) or not integer(q.get('n')) or q['n']<20: raise ValueError('검증 표본 부족')
                for k in ('brier','base_brier','accuracy','base_accuracy'):
                    if not number(q.get(k)) or not 0<=q[k]<=1: raise ValueError('검증 지표 오류')
                return {k:q[k] for k in ('n','brier','base_brier','accuracy','base_accuracy')}
            valid,test=check(valid),check(test)
            passed=all(q['brier']<q['base_brier'] and q['accuracy']>=q['base_accuracy'] for q in (valid,test))
            clean.append(dict(h=m['h'],kind=kind,w=w,base=base,train=train,validation=valid,test=test,passed=passed))
        cleanp=dict(schema=PRE_SCHEMA,exchange='BYBIT',symbol='BTCUSDT',start=start,end=end,days=days,models=sorted(clean,key=lambda m:m['h']))
        raw=json.dumps(cleanp,sort_keys=True,separators=(',',':'),allow_nan=False); ident=hashlib.sha256(raw.encode()).hexdigest()
        previous=self.active()
        if previous and previous[0]==ident: return {'ok':True,'unchanged':True,'passed':sum(m['passed'] for m in clean)}
        if self.db.execute('SELECT 1 FROM pre533_models WHERE id=?',(ident,)).fetchone(): return {'ok':True,'unchanged':True,'passed':sum(m['passed'] for m in clean)}
        if previous and end<previous[2]['end']: raise ValueError('기존 모델보다 오래된 종료일입니다')
        self.db.execute('INSERT INTO pre533_models VALUES(?,?,?)',(ident,t,raw))
        self.db.execute('INSERT OR REPLACE INTO pre533_active VALUES(1,?)',(ident,)); self.db.commit()
        return {'ok':True,'unchanged':False,'passed':sum(m['passed'] for m in clean)}
    def selected(self):
        # Latest imported bundle is the challenger. Retain the newest historical
        # pass for each horizon; scores from different test periods are not ranked.
        active=self.active()
        if not active:return [],None
        ident,imported,p=active
        chosen={m['h']:(ident,imported,p,m,'current') for m in p['models'] if m['passed']}
        missing=set(PRE_HORIZONS)-set(chosen)
        for mid,at,raw in self.db.execute('SELECT id,imported,payload FROM pre533_models WHERE id<>? ORDER BY imported DESC,rowid DESC',(ident,)):
            if not missing:break
            old=json.loads(raw)
            for m in old['models']:
                if m['h'] in missing and m['passed']:
                    chosen[m['h']]=(mid,at,old,m,'retained');missing.remove(m['h'])
        selected=[]
        for m in p['models']:
            h=m['h']
            if h in chosen:selected.append(chosen[h])
            if not m['passed']:selected.append((ident,imported,p,m,'challenger'))
        return selected,active
    def step(self,s):
        selected,active=self.selected()
        if not active:return
        for model,h,start,target,origin in self.db.execute("SELECT model,h,start,target,origin FROM pre533_forecasts WHERE outcome='pending' AND target<=?",(s,)).fetchall():
            rows=self.db.execute('SELECT start,c,usable FROM bars WHERE start>? AND start<=? ORDER BY start',(start,target)).fetchall()
            ok=len(rows)==h and all(r[0]==start+(i+1)*PRE_STEP and r[2]==1 for i,r in enumerate(rows))
            self.db.execute('UPDATE pre533_forecasts SET outcome=?,actual=? WHERE model=? AND h=? AND start=?',('settled' if ok else 'gap',int(rows[-1][1]>origin) if ok else None,model,h,start))
        rows=self.db.execute('SELECT b.start,b.o,b.c,b.volume,b.buy,b.sell,f.large_buy,f.large_sell,b.usable FROM bars b JOIN flow510_bars f ON f.start=b.start WHERE b.start<=? ORDER BY b.start DESC LIMIT 12',(s,)).fetchall()[::-1]
        if not rows or rows[-1][0]!=s:return
        x=pre_features(rows)
        if x is None:return
        for ident,imported,p,m,role in selected:
            if s+PRE_STEP<max(imported,p['end']):continue
            h=m['h']
            if self.db.execute("SELECT 1 FROM pre533_forecasts WHERE model=? AND h=? AND outcome='pending'",(ident,h)).fetchone():continue
            self.db.execute('INSERT OR IGNORE INTO pre533_forecasts(model,h,start,target,origin,p,baseline) VALUES(?,?,?,?,?,?,?)',(ident,h,s,s+h*PRE_STEP,rows[-1][2],pre_prob(m['w'],x[m['kind']]),m['base']))
    def state(self,t,connected):
        selected,active=self.selected()
        if not active:return {'installed':False,'models':[]}
        _,imported,p=active; out=[]
        for ident,at,bundle,m,role in selected:
            h=m['h']; n,b,bb,acc,ba=self.db.execute("SELECT count(*),avg((p-actual)*(p-actual)),avg((baseline-actual)*(baseline-actual)),avg((p>=.5)=actual),avg((baseline>=.5)=actual) FROM pre533_forecasts WHERE model=? AND h=? AND outcome='settled'",(ident,h)).fetchone()
            recent=self.db.execute("SELECT p,baseline,actual FROM pre533_forecasts WHERE model=? AND h=? AND outcome='settled' ORDER BY start DESC LIMIT 50",(ident,h)).fetchall()
            rb=sum((x-y)**2-(base-y)**2 for x,base,y in recent)/len(recent) if recent else None
            ready=bool(m['passed'] and n>=100 and len(recent)==50 and b<bb and acc>=ba and rb<0)
            r=self.db.execute("SELECT start,target,p FROM pre533_forecasts WHERE model=? AND h=? AND outcome='pending' ORDER BY start DESC LIMIT 1",(ident,h)).fetchone()
            fresh=bool(connected and r and r[0]+PRE_STEP<=t<r[1]+PRE_STEP)
            out.append(dict(h=h,kind=m['kind'],train=m['train'],validation=m['validation'],test=m['test'],passed=m['passed'],audit=n,brier=b,base_brier=bb,accuracy=acc,ready=ready,p_up=r[2] if fresh and m['passed'] else None,research_p_up=r[2] if fresh and not m['passed'] else None,target=r[1]+PRE_STEP if fresh else None,role=role,days=bundle['days'],end=bundle['end']))
        return dict(installed=True,days=p['days'],start=p['start'],end=p['end'],imported=imported,models=out)

# Shared portable inference and chronological outcomes (no third-party runtime).
import math, struct
S545=180000
SCHEMA545='smartmoney-bybit-advanced-v1'
TASKS545=['dir5','dir10','dir20','dir60','long','short']+[f'{s}_{k}{b}' for s in ('long','short') for b in (5,10,15) for k in ('fill','win')]
D545=20

def sig545(z):return 1/(1+math.exp(-max(-35.,min(35.,z))))
def f32545(x):return struct.unpack('f',struct.pack('f',x))[0]
def features545(rows):
    # start,open,high,low,close,volume,buy,sell,large_buy,large_sell,usable
    if len(rows)!=12:return None
    for i,r in enumerate(rows):
        if len(r)!=11 or r[0]!=rows[0][0]+i*S545 or r[10]!=1 or not all(math.isfinite(v) for v in r[1:10]):return None
        o,h,l,c,v,b,a,lb,la=r[1:10]
        if min(o,h,l,c,v)<=0 or h<max(o,c) or l>min(o,c) or min(b,a,lb,la)<0 or abs(b+a-v)>max(1e-5,v*.001) or lb>b+1e-5 or la>a+1e-5:return None
    p=pre_features([(r[0],r[1],r[4],r[5],r[6],r[7],r[8],r[9],r[10]) for r in rows])
    if p is None:return None
    o,h,l,c,v=rows[-1][1:6]; clip=lambda x:max(-1.,min(1.,x)); ranges=[math.log(r[2]/r[3]) for r in rows]; vol=sum(ranges)/12
    trend=math.log(c/rows[0][1]); regime=3 if vol>.004 else 1 if trend>.004 else 2 if trend<-.004 else 0
    x=p['flow']+[clip(math.log(h/l)/.01),clip((c-l)/max(h-l,1e-9)*2-1),clip(vol/.01),clip(math.log(c/max(r[2] for r in rows))/.02),clip(math.log(c/min(r[3] for r in rows))/.02),clip(sum(1 if r[4]>r[1] else -1 for r in rows)/12),clip(math.log(rows[-1][5]/rows[-2][5])/3),regime/3]
    return x,regime

def raw545(m,x,regime):
    typ=m['type']
    if typ=='linear':return sig545(m['bias']+sum(a*b for a,b in zip(m['w'],x)))
    if typ=='regime':return raw545(m['experts'][regime],x,regime)
    if typ=='regime_mix':return sum(a*raw545(b,x,regime) for a,b in zip(m['weights'][regime],m['members']))
    if typ=='ensemble':return sum(raw545(a,x,regime) for a in m['members'])/len(m['members'])
    if typ=='mlp':
        for i,(w,b) in enumerate(zip(m['weights'],m['biases'])):
            x=[q+sum(v*row[j] for v,row in zip(x,w)) for j,q in enumerate(b)]
            if i<len(m['weights'])-1:x=[max(0.,v) for v in x]
        return sig545(x[0])
    if typ=='trees':
        if m['float32']:x=[f32545(v) for v in x]
        z=m['bias']
        for tree in m['trees']:
            n=tree
            while isinstance(n,list):
                j,t,strict,a,b=n;n=a if (x[j]<t if strict else x[j]<=t) else b
            z+=n*m['scale']
        return sig545(z)
    if typ=='oblivious':
        x=[f32545(v) for v in x];z=0.
        for splits,leaves in m['trees']:
            k=sum((1<<i) for i,(j,t) in enumerate(splits) if x[j]>t);z+=leaves[k]
        return sig545(m['bias']+m['scale']*z)
    raise ValueError('unknown model')
def roi562_calibrated(p,c):
    p=max(1e-8,min(1-1e-8,p))
    return sig545(c['slope']*math.log(p/(1-p))+c['intercept'])
def pred545(m,x,r):
    p=raw545(m['model'],x,r)
    if 'calibration' in m:return roi562_calibrated(p,m['calibration'])
    return m['shrink']*p+(1-m['shrink'])*m['base']
def horizon545(task):return int(task[3:]) if task.startswith('dir') else 126 if '_' in task else 121

def trade545(path,side,offset=0):
    # path starts at signal bar +2 (known before entry); index 0 is eligible open.
    # Offset anchored at signal close, supplied separately as path[-1] for limit.
    ref=path[-1] if offset else None; bars=path[:-1] if offset else path
    if offset:
        price=ref*(1-side*offset/10000); hit=None
        for i,r in enumerate(bars[:5]):
            if (r[3]<price if side==1 else r[2]>price):hit=i;break
        if hit is None:return 0.,0
        start=hit
    else:price=bars[0][1];start=0
    tp=price*(1+side*.0015);sl=price*(1-side*.0045)
    for i,r in enumerate(bars[start:start+120]):
        o,h,l,c=r[1:5]
        if (l<=sl if side==1 else h>=sl):return side*((min(o,sl) if side==1 else max(o,sl))/price-1)-.00095,1
        if (not offset or i>0) and (h>=tp if side==1 else l<=tp):return side*(tp/price-1)-.00095,1
    return side*(bars[start+119][4]/price-1)-.00095,1

def outcome545(task,origin,path):
    if task.startswith('dir'):return int(path[-1][4]>origin),None
    side=1 if task.startswith('long') else -1
    if '_' not in task:
        net,fill=trade545(path[1:],side);return int(net>0),net
    suffix=task.split('_')[1];net,fill=trade545(path[1:]+[origin],side,int(suffix[-2:]) if suffix[-2:].isdigit() else int(suffix[-1]))
    return (fill if suffix.startswith('fill') else int(net>0)),net

# Advanced models stored independently; import only bounded numeric JSON, not executable objects.
class Advanced545:
    def __init__(self,db):
        self.db=db; self.cache={}; self.selection=None
        db.executescript('''CREATE TABLE IF NOT EXISTS adv545_models(id TEXT PRIMARY KEY, imported INTEGER NOT NULL, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS adv545_forecasts(model TEXT NOT NULL,task TEXT NOT NULL,start INTEGER NOT NULL,target INTEGER NOT NULL,origin REAL NOT NULL,p REAL NOT NULL,base REAL NOT NULL,regime INTEGER NOT NULL,actual INTEGER,net REAL,outcome TEXT NOT NULL DEFAULT 'pending',PRIMARY KEY(model,task,start));
CREATE TABLE IF NOT EXISTS adv545_adjust(model TEXT NOT NULL,task TEXT NOT NULL,bias REAL NOT NULL,n INTEGER NOT NULL,PRIMARY KEY(model,task));
CREATE TABLE IF NOT EXISTS adv545_adjusted(model TEXT NOT NULL,task TEXT NOT NULL,start INTEGER NOT NULL,p REAL NOT NULL,PRIMARY KEY(model,task,start));''')
        db.commit()
    @staticmethod
    def validate_model(m,depth=0):
        def num(v):return type(v) in (int,float) and math.isfinite(v) and abs(v)<=1000
        def req(q):
            if not q:raise ValueError('모델 수치 또는 구조 오류')
        def tree(n,d=0):
            req(d<=8)
            if num(n):return
            req(isinstance(n,list) and len(n)==5 and type(n[0]) is int and 0<=n[0]<D545 and num(n[1]) and type(n[2]) is bool)
            tree(n[3],d+1);tree(n[4],d+1)
        req(depth<=2 and isinstance(m,dict)); typ=m.get('type')
        if typ=='linear':req(num(m['bias']) and len(m['w'])==D545 and all(num(v) for v in m['w']))
        elif typ=='mlp':
            req(len(m['weights'])==len(m['biases']) and 1<=len(m['weights'])<=4);size=D545
            for w,b in zip(m['weights'],m['biases']):
                req(1<=len(b)<=64 and len(w)==size and all(num(v) for v in b) and all(len(r)==len(b) and all(num(v) for v in r) for r in w));size=len(b)
            req(size==1)
        elif typ=='trees':
            req(num(m['bias']) and num(m['scale']) and type(m['float32']) is bool and 1<=len(m['trees'])<=100)
            for n in m['trees']:tree(n)
        elif typ=='oblivious':
            req(num(m['bias']) and num(m['scale']) and 1<=len(m['trees'])<=100)
            for splits,leaves in m['trees']:
                req(len(splits)<=8 and len(leaves)==2**len(splits) and all(num(v) for v in leaves))
                for j,t in splits:req(type(j) is int and 0<=j<D545 and num(t))
        elif typ=='regime_mix':
            arr=m['members'];req(2<=len(arr)<=4 and len(m['weights'])==4)
            for w in m['weights']:req(len(w)==len(arr) and all(num(v) and 0<=v<=1 for v in w) and abs(sum(w)-1)<1e-6)
            for a in arr:Advanced545.validate_model(a,depth+1)
        elif typ in ('regime','ensemble'):
            arr=m['experts'] if typ=='regime' else m['members'];req(len(arr)==4)
            for a in arr:Advanced545.validate_model(a,depth+1)
        else:raise ValueError('지원하지 않는 모델')
    def install(self,p,t):
        def req(q):
            if not q:raise ValueError('학습 파일 형식/검증 수치 오류')
        def num(x):return type(x) in (int,float) and math.isfinite(x)
        req(isinstance(p,dict) and p.get('schema')==SCHEMA545 and p.get('exchange')=='BYBIT' and p.get('symbol')=='BTCUSDT')
        a,b=p['start'],p['end'];req(type(a) is int and type(b) is int and 0<a<b<=t and a%86400000==0 and (b-a)%86400000==0 and 14<=(b-a)//86400000<=365)
        ms=p['models'];req(isinstance(ms,list) and 1<=len(ms)<=len(TASKS545));seen=set();clean=[]
        for m in ms:
            task=m['task'];req(task in TASKS545 and task not in seen);seen.add(task)
            req(m['name'] in ('logistic','LightGBM','XGBoost','CatBoost','MLP','Regime','Ensemble') and type(m['train']) is int and m['train']>=200 and num(m['base']) and 0<m['base']<1 and num(m['shrink']) and 0<=m['shrink']<=1)
            self.validate_model(m['model']);q={k:m[k] for k in ('task','name','model','base','shrink','train','validation','test')}
            for k in ('validation','test'):
                v=q[k];req(type(v['n']) is int and v['n']>=20 and all(num(v[j]) and 0<=v[j]<=1 for j in ('brier','base_brier','accuracy','base_accuracy')));q[k]={j:v[j] for j in ('n','brier','base_brier','accuracy','base_accuracy')}
            q['passed']=all(v['n']>=30 and v['brier']<v['base_brier'] and v['accuracy']>=v['base_accuracy'] for v in (q['validation'],q['test']))
            if task in ('long','short') or '_win' in task:
                pol=m.get('policy') or {};th=pol.get('threshold');req(th is None or num(th) and .7<=th<=.95);vpol=dict(threshold=th,validation=None,test=None)
                if th is not None:
                    for k in ('validation','test'):
                        v=pol[k];req(type(v['n']) is int and 0<=v['n']<=q[k]['n']);req((v['n']==0 and v['net'] is None and v['win'] is None) or (v['n']>0 and num(v['net']) and abs(v['net'])<=1 and num(v['win']) and 0<=v['win']<=1));vpol[k]={j:v[j] for j in ('n','net','win')}
                q['policy']=vpol;q['policy_passed']=bool(th is not None and q['passed'] and all(v['n']>=20 and v['net']>0 for v in (vpol['validation'],vpol['test'])))
            clean.append(q)
        payload=dict(schema=SCHEMA545,exchange='BYBIT',symbol='BTCUSDT',start=a,end=b,models=sorted(clean,key=lambda m:m['task']))
        raw=json.dumps(payload,sort_keys=True,separators=(',',':'),allow_nan=False);ident=hashlib.sha256(raw.encode()).hexdigest();added=self.db.execute('INSERT OR IGNORE INTO adv545_models VALUES(?,?,?)',(ident,t,raw)).rowcount;self.db.commit();self.cache.clear();self.selection=None
        return dict(ok=True,unchanged=not bool(added),passed=sum(m['passed'] for m in clean),total=len(clean))
    def selected(self):
        # Newest challenger and last historical pass per task; separate audits.
        if self.selection is not None:return self.selection
        newest={};passed={};result=[]
        for mid,at,raw in self.db.execute('SELECT id,imported,payload FROM adv545_models ORDER BY imported DESC,rowid DESC'):
            if mid not in self.cache:self.cache[mid]=json.loads(raw)
            p=self.cache[mid]
            for m in p['models']:
                task=m['task'];r=(mid,at,p,m)
                if task not in newest:newest[task]=r
                if m['passed'] and task not in passed:passed[task]=r
            if len(newest)==len(passed)==len(TASKS545):break
        for task in TASKS545:
            if task in passed:result.append((*passed[task],'historical_pass'))
            if task in newest and (task not in passed or newest[task][0]!=passed[task][0]):result.append((*newest[task],'challenger'))
        self.selection=result
        return result
    def bars(self,a,b):
        return self.db.execute('SELECT b.start,b.o,b.h,b.l,b.c,b.volume,b.buy,b.sell,f.large_buy,f.large_sell,b.usable FROM bars b JOIN flow510_bars f ON f.start=b.start WHERE b.start>=? AND b.start<=? ORDER BY b.start',(a,b)).fetchall()
    def adjust(self,mid,task,p):
        r=self.db.execute('SELECT bias,n FROM adv545_adjust WHERE model=? AND task=?',(mid,task)).fetchone();bias,n=r if r else (0.,0)
        p=max(1e-6,min(1-1e-6,p));return sig545(math.log(p/(1-p))+bias),bias,n
    def step(self,s,t):
        for mid,task,start,target,origin in self.db.execute("SELECT model,task,start,target,origin FROM adv545_forecasts WHERE outcome='pending' AND target<=?",(s,)).fetchall():
            path=self.bars(start+S545,target);h=horizon545(task)
            ok=len(path)==h and all(r[0]==start+(i+1)*S545 and r[10]==1 for i,r in enumerate(path))
            y,net=outcome545(task,origin,path) if ok else (None,None)
            self.db.execute('UPDATE adv545_forecasts SET actual=?,net=?,outcome=? WHERE model=? AND task=? AND start=?',(y,net,'settled' if ok else 'gap',mid,task,start))
            if ok:
                a=self.db.execute('SELECT p FROM adv545_adjusted WHERE model=? AND task=? AND start=?',(mid,task,start)).fetchone()
                if a:
                    _,bias,n=self.adjust(mid,task,.5)
                    # Score the stored probability first; only then update intercept.
                    bias=max(-2.,min(2.,bias+.08/math.sqrt(1+n/200)*(y-a[0]-.01*bias)))
                    self.db.execute('INSERT OR REPLACE INTO adv545_adjust VALUES(?,?,?,?)',(mid,task,bias,n+1))
        selected=self.selected()
        if not selected or t>=s+2*S545:return
        rows=self.bars(s-11*S545,s);f=features545(rows)
        if f is None:return
        x,r=f
        for mid,at,p,m,role in selected:
            if s+S545<max(at,p['end']):continue
            task=m['task'];h=horizon545(task)
            if self.db.execute("SELECT 1 FROM adv545_forecasts WHERE model=? AND task=? AND outcome='pending'",(mid,task)).fetchone():continue
            probability=pred545(m,x,r)
            self.db.execute('INSERT OR IGNORE INTO adv545_forecasts(model,task,start,target,origin,p,base,regime) VALUES(?,?,?,?,?,?,?,?)',(mid,task,s,s+h*S545,rows[-1][4],probability,m['base'],r))
            self.db.execute('INSERT OR IGNORE INTO adv545_adjusted VALUES(?,?,?,?)',(mid,task,s,self.adjust(mid,task,probability)[0]))
    def state(self,t,connected):
        selected=self.selected();out=[]
        # Read-only shadow forecasts, independent of non-overlapping audit cohort.
        s=self.db.execute('SELECT max(start) FROM bars').fetchone()[0];rows=self.bars(s-11*S545,s) if s is not None else [];f=features545(rows)
        fresh=connected and f is not None and s+S545<=t<s+2*S545
        for mid,at,p,m,role in selected:
            task=m['task'];n,b,bb,a,ba=self.db.execute("SELECT count(*),avg((p-actual)*(p-actual)),avg((base-actual)*(base-actual)),avg((p>=.5)=actual),avg((base>=.5)=actual) FROM adv545_forecasts WHERE model=? AND task=? AND outcome='settled'",(mid,task)).fetchone()
            recent=self.db.execute("SELECT p,base,actual FROM adv545_forecasts WHERE model=? AND task=? AND outcome='settled' ORDER BY start DESC LIMIT 50",(mid,task)).fetchall(); rb=sum((p-y)**2-(q-y)**2 for p,q,y in recent)/len(recent) if recent else None
            ready=bool(m['passed'] and n>=100 and len(recent)==50 and b<bb and a>=ba and rb<0)
            pol=m.get('policy') or {};th=pol.get('threshold');pn,pnet=self.db.execute("SELECT count(*),avg(net) FROM adv545_forecasts WHERE model=? AND task=? AND outcome='settled' AND p>=?",(mid,task,th if th is not None else 2)).fetchone()
            # Drift flag is evidence only; no silent promotion or retraining.
            prob=pred545(m,*f) if fresh and s+S545>=max(at,p['end']) else None
            an,ab,fb=self.db.execute("SELECT count(*),avg((a.p-f.actual)*(a.p-f.actual)),avg((f.p-f.actual)*(f.p-f.actual)) FROM adv545_adjusted a JOIN adv545_forecasts f ON a.model=f.model AND a.task=f.task AND a.start=f.start WHERE a.model=? AND a.task=? AND f.outcome='settled'",(mid,task)).fetchone()
            ap=self.adjust(mid,task,prob)[0] if prob is not None else None
            out.append(dict(adapt_n=an,adapt_brier=ab,adapt_frozen_brier=fb,adapt_p=ap,task=task,name=m['name'],role=role,train=m['train'],days=(p['end']-p['start'])//86400000,passed=m['passed'],test=m['test'],audit=n,brier=b,base_brier=bb,accuracy=a,ready=ready,p=prob,regime=f[1] if prob is not None else None,origin_time=s+S545 if prob is not None else None,policy_passed=m.get('policy_passed',False),threshold=th,policy_n=pn,policy_net=pnet,policy=pol,drift=bool(len(recent)==50 and rb>=0)))
        return dict(models=out,installed=bool(out))

# V5.46: causal, paired paper risk-policy learning. No exchange orders.
class Risk546:
    policies=('fixed','protect','volatility','trail')
    def __init__(self,c):
        self.c=c; self.db=c.db
        self.db.executescript('''CREATE TABLE IF NOT EXISTS risk567_events(event TEXT PRIMARY KEY, at INTEGER, side INTEGER, ref REAL, due INTEGER, regime TEXT, atr REAL, selected TEXT);
        CREATE TABLE IF NOT EXISTS risk567_trades(event TEXT, policy TEXT, entry REAL, entered INTEGER, last_bar INTEGER, status TEXT NOT NULL, tp REAL, sl REAL, pending_sl REAL, effective INTEGER, ended INTEGER, net REAL, PRIMARY KEY(event,policy));
        CREATE INDEX IF NOT EXISTS risk567_active ON risk567_trades(status);
        CREATE TABLE IF NOT EXISTS risk567_moves(id INTEGER PRIMARY KEY, event TEXT, policy TEXT, observed INTEGER, effective INTEGER, old_sl REAL, new_sl REAL);''')
    def context(self,t):
        rows=self.db.execute('SELECT start,h,l,c,usable FROM bars WHERE start+?<=? ORDER BY start DESC LIMIT 15',(STEP,t)).fetchall()[::-1]
        if len(rows)!=15 or not all(r[4] and r[0]==rows[0][0]+i*STEP for i,r in enumerate(rows)) or t-rows[-1][0]-STEP>2*STEP:return None,'unknown'
        atr=sum(max(b[1]-b[2],abs(b[1]-a[3]),abs(b[2]-a[3])) for a,b in zip(rows,rows[1:]))/14/rows[-1][3]
        return atr,'high' if atr>=.003 else 'low' if atr<.0015 else 'normal'
    def comparison(self):
        # Same signal/entry, fully resolved nonoverlapping cohorts; gaps never counted as wins.
        rr=self.db.execute('SELECT e.event,e.regime,t.policy,t.net FROM risk567_events e JOIN risk567_trades t USING(event) WHERE e.event IN (SELECT event FROM risk567_trades GROUP BY event HAVING count(*)=4 AND count(net)=4) ORDER BY e.at DESC,t.policy').fetchall()
        groups={}
        for event,reg,k,v in rr: groups.setdefault(event,{'regime':reg})[k]=v
        paired=list(groups.values())[:500]
        def metrics(rows,k):
            vals=[r[k] for r in rows]; n=len(vals)
            if not n:return dict(n=0,win=None,avg=None,dd=None)
            eq=peak=dd=0.
            for v in reversed(vals): eq+=v;peak=max(eq,peak);dd=max(dd,peak-eq)
            return dict(n=n,win=sum(v>0 for v in vals)/n,avg=sum(vals)/n,dd=dd)
        out=[];base=metrics(paired,'fixed');rb=metrics(paired[:50],'fixed')
        for k in self.policies:
            m=metrics(paired,k);recent=metrics(paired[:50],k)
            ready=k!='fixed' and m['n']>=100 and m['win']>=base['win'] and m['avg']>max(0.,base['avg']) and m['dd']<=base['dd'] and recent['win']>=rb['win'] and recent['avg']>max(0.,rb['avg'])
            out.append(dict(policy=k,**m,recent=recent,ready=bool(ready)))
        return out,paired
    def choose(self,regime):
        stats,paired=self.comparison();eligible=[m for m in stats if m['ready']]
        if not eligible:return 'fixed'
        sub=[r for r in paired if r['regime']==regime]
        if len(sub)>=40 and regime!='unknown':
            eligible=[m for m in eligible if sum(r[m['policy']]>0 for r in sub)>=sum(r['fixed']>0 for r in sub) and sum(r[m['policy']] for r in sub)>max(0.,sum(r['fixed'] for r in sub))]
            if not eligible:return 'fixed'
            return max(eligible,key=lambda m:(sum(r[m['policy']]>0 for r in sub),sum(r[m['policy']] for r in sub)))['policy']
        return max(eligible,key=lambda m:(m['win'],m['avg']))['policy']
    def receive(self,raw,t,decision):
        if not decision:return
        if self.db.execute("SELECT 1 FROM risk567_trades WHERE status IN ('waiting','open') LIMIT 1").fetchone():return
        b=re.fullmatch(r'V4\.27 (LONG|SHORT) \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| ([0-9.]+) \| P ([0-9.]+)% \| [^\r\n]{1,80}',raw)
        a=re.fullmatch(r'(반전|추세) (롱|숏) \| AI TP 선도달 확률 추정 ([0-9.]+)% \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| 신호가 ([0-9.]+) \| TP ([0-9.]+)% SL ([0-9.]+)% \| ROI567',raw)
        try:
            if b:side=1 if b[1]=='LONG' else -1;ref=float(b[3]);p=float(b[4])/100
            elif a:side=1 if a[2]=='롱' else -1;ref=float(a[5]);p=float(a[3])/100
            else:return
            if not math.isfinite(ref) or ref<=0 or not 0<=p<=1:return
        except ValueError:return
        atr,reg=self.context(t);event=f'{bucket(t)}:{side}';selected=self.choose(reg) if atr is not None else 'fixed'
        if not self.db.execute('INSERT OR IGNORE INTO risk567_events VALUES(?,?,?,?,?,?,?,?)',(event,t,side,ref,bucket(t)+STEP,reg,atr,selected)).rowcount:return
        self.db.executemany("INSERT INTO risk567_trades(event,policy,status) VALUES(?,?,'waiting')",[(event,k) for k in self.policies])
    @staticmethod
    def distances(policy,atr):
        if policy=='fixed' or policy=='protect':return TP530,SL530
        if atr is None:return TP530,SL530
        if policy=='volatility':return max(MIN_TP567,min(.00495,atr*1.1)),max(.0015,min(.003,atr*1.4))
        return max(MIN_TP567,min(.00495,atr*1.8)),max(.0015,min(.003,atr*1.5))
    def message(self,selected,k,text):
        if selected==k and os.getenv('TELEGRAM_RISK','0')=='1':self.c.notify519.enqueue('risk',text+'\n\n모의매매 · 자동 주문 없음')
    def settle(self,s,t):
        bar=price_bar(self.db,s)
        if not bar:return
        o,h,l,c,usable=bar
        rows=self.db.execute("SELECT e.event,e.side,e.due,e.atr,e.selected,r.policy,r.entry,r.entered,r.last_bar,r.status,r.tp,r.sl,r.pending_sl,r.effective FROM risk567_events e JOIN risk567_trades r USING(event) WHERE r.status IN ('waiting','open') AND e.due<=?",(s,)).fetchall()
        for event,side,due,atr,selected,k,entry,entered,last,status,tp,sl,pending,effective in rows:
            if last is not None and s<=last:continue
            reason=None;net=None
            if not usable or s!=(due if last is None else last+STEP):reason='gap'
            else:
                if status=='waiting':
                    entry=o;entered=s;status='open';td,sd=self.distances(k,atr);tp=entry*(1+side*td);sl=entry*(1-side*sd)
                    self.message(selected,k,f'{"🟢 LONG" if side==1 else "🔴 SHORT"} · '+('복구된 TV 기존 정책 모의 진입' if t>=s+2*STEP else 'TV 기존 정책 모의 진입')+f'\nBTCUSDT\n\n진입가  {entry:,.2f}\n익절가  {tp:,.2f} ({(td-COST530)*5000:+.2f}%)\n손절가  {sl:,.2f} ({(-sd-COST530)*5000:+.2f}%)\n50배 예상 순ROI\n정책  {dict(fixed="고정",protect="수익 보호",volatility="변동성",trail="추적 손절").get(k,k)}')
                if effective is not None and s>=effective:
                    sl=pending;pending=effective=None
                stop=l<=sl if side==1 else h>=sl;target=h>=tp if side==1 else l<=tp
                if stop:reason='SL';px=min(o,sl) if side==1 else max(o,sl)
                elif target:reason='TP';px=tp
                elif s>=entered+(HOLD530-1)*STEP:reason='timeout';px=c
                if reason:
                    net=side*(px/entry-1)-COST530
                elif k in ('protect','trail') and pending is None and t<s+2*STEP:
                    # Close-only trigger; actual decision after close + ingestion delay.
                    gain=side*(c/entry-1);candidate=None
                    if gain>=.0013:candidate=entry*(1+side*(COST530+.0001))
                    if k=='trail' and atr is not None and gain>=max(.0013,atr):
                        tr=c*(1-side*max(.0007,min(.002,atr*.75)))
                        candidate=tr if candidate is None else (max(candidate,tr) if side==1 else min(candidate,tr))
                    if candidate is not None:
                        prior=pending if pending is not None else sl
                        if side*(candidate-prior)>1e-8 and side*(c-candidate)>0 and side*(tp-candidate)>0:
                            effective=bucket(t)+STEP;pending=candidate
                            self.db.execute('INSERT INTO risk567_moves(event,policy,observed,effective,old_sl,new_sl) VALUES(?,?,?,?,?,?)',(event,k,t,effective,prior,candidate))
                            self.message(selected,k,f'🛡 손절 변경 예약 · 모의\nBTCUSDT\n\n기존  {prior:,.2f}\n변경  {candidate:,.2f}\n50배 예상 순ROI  {(side*(candidate/entry-1)-COST530)*5000:+.2f}%\n다음 전체 봉부터 적용')
            if reason:
                pending=effective=None
                self.message(selected,k,f'{dict(TP="✅ 익절",SL="🛑 손절",timeout="시간 종료",gap="평가 제외").get(reason,reason)} · 모의 종료\nBTCUSDT {"LONG" if side==1 else "SHORT"}\n\n'+(f'50배 순ROI  {net*5000:+.2f}%\n가격 기준 순손익  {net*100:+.3f}%\n수수료·슬리피지 반영' if net is not None else '데이터 공백으로 평가 제외'))
            self.db.execute('UPDATE risk567_trades SET entry=?,entered=?,last_bar=?,status=?,tp=?,sl=?,pending_sl=?,effective=?,ended=?,net=? WHERE event=? AND policy=?',(entry,entered,s,reason or status,tp,sl,pending,effective,s+STEP if reason else None,net,event,k))
    def state(self,t):
        stats,paired=self.comparison()
        e=self.db.execute('SELECT event,at,side,ref,due,regime,atr,selected FROM risk567_events ORDER BY at DESC LIMIT 1').fetchone()
        recent=None
        if e:
            rr=self.db.execute('SELECT policy,entry,status,tp,sl,pending_sl,effective,net FROM risk567_trades WHERE event=? ORDER BY policy',(e[0],)).fetchall()
            recent=dict(at=e[1],side=e[2],ref=e[3],due=e[4],regime=e[5],atr=e[6],selected=e[7],policies=[dict(zip(('policy','entry','status','tp','sl','pending_sl','effective','net'),r)) for r in rr])
        return dict(stats=stats,paired=len(paired),minimum=100,recent=recent,gaps=self.db.execute("SELECT count(DISTINCT event) FROM risk567_trades WHERE status='gap'").fetchone()[0],telegram=os.getenv('TELEGRAM_RISK','0')=='1' and self.c.notify519.enabled)


# V5.47: independent A-signal confirmation, research only. No exchange orders.
A547=re.compile(r'(반전|추세) (롱|숏) \| AI TP 선도달 확률 추정 ([0-9.]+)% \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| 신호가 ([0-9.]+) \| TP ([0-9.]+)% SL ([0-9.]+)% \| ROI567')
def format_tv_alert(raw, agreement, p=None, decision=None, confirmed=False):
    a=A547.fullmatch(raw)
    b=re.fullmatch(r'V4\.27 (LONG|SHORT) \| ([^|]+) \| ([0-9.]+) \| P ([^|]+)% \| (.+)',raw)
    if not (a or b):return 'TradingView · 이전/미인식 연구 신호'
    side=(1 if a[2]=='롱' else -1) if a else (1 if b[1]=='LONG' else -1)
    ref=float(a[5] if a else b[3]);prob=float(a[3] if a else b[4]);tr,sr=TP530,SL530
    lines=[('🟢 LONG' if side==1 else '🔴 SHORT')+' · '+('A 외부 방향 확인' if confirmed else 'A ROI15' if a else 'B ROI15'),
           'BTCUSDT · 3분봉 · 50배 · 모의 연구',f'신호 기준가 {ref:,.2f}',
           f'TP 선도달 추정 {prob:.1f}% (보장 아님)', '',
           f'익절가 {ref*(1+side*tr):,.2f} / 가격 +방향 {tr*100:.3f}%',
           f'손절가 {ref*(1-side*sr):,.2f} / 가격 역방향 {sr*100:.3f}%',
           f'50배 비용 차감 예상 순ROI: TP {(tr-COST530)*5000:+.2f}% / SL {(-sr-COST530)*5000:+.2f}%',
           '실제 진입가 기준 재계산 필요 · 비용 0.095% 가정']
    if agreement:lines.append(agreement)
    if p is not None:lines.append(f'외부 15분 상승 확률 {p*100:.1f}% (TP 확률 아님)')
    if decision:lines.append('연구 판단 '+str(decision))
    lines.append('자동 주문 없음 · 갭/조기종료/시간종료 결과는 목표와 다를 수 있음')
    return '\n'.join(lines)

class Confirm547:
    def __init__(self,c):
        self.c=c;self.db=c.db
        self.enabled=os.getenv('TELEGRAM_A_CONFIRM','1')=='1'
        self.strict=os.getenv('A_CONFIRM_STRICT','0')=='1'
        self.raw=os.getenv('TELEGRAM_A_RAW','0')=='1';self.braw=os.getenv('TELEGRAM_B_RAW','1')=='1'
        self.db.execute('''CREATE TABLE IF NOT EXISTS confirm567(close INTEGER,side INTEGER,at INTEGER,ref REAL,raw TEXT,status TEXT,reason TEXT,detail TEXT,decided INTEGER,PRIMARY KEY(close,side))''')
        self.db.execute('CREATE TABLE IF NOT EXISTS confirm567_delivery(close INTEGER,side INTEGER,notify INTEGER,PRIMARY KEY(close,side))')
    def receive(self,raw,t):
        m=A547.fullmatch(raw)
        if not m:return False
        try:p,ref,tp,sl=map(float,(m[3],m[5],m[6],m[7]))
        except ValueError:return False
        if not all(math.isfinite(x) for x in (p,ref,tp,sl)) or not (0<=p<=100 and ref>0 and abs(tp-TP530*100)<1e-9 and abs(sl-SL530*100)<1e-9 and p/100>BE567):return False
        close=bucket(t);side=1 if m[2]=='롱' else -1
        status='pending' if self.enabled and t-close<=60000 else 'held'
        reason='확정봉 대기' if status=='pending' else '기능 꺼짐' if not self.enabled else '수신 시각 지연/불명확'
        self.db.execute('INSERT OR IGNORE INTO confirm567 VALUES(?,?,?,?,?,?,?,?,?)',(close,side,t,ref,raw,status,reason,'{}',None if status=='pending' else t))
        return True
    def candidates(self,t,rows):
        # Latest exact signal candle only. Never count an unverified challenger.
        c=self.c;out={};f=features545(rows)
        if f is None:return []
        s=rows[-1][0];close=s+STEP
        for m in c.adv545.state(t,True)['models']:
            if not m['task'].startswith('dir') or not m['passed'] or m['p'] is None or m['origin_time']!=close or m['drift'] or (self.strict and not m['ready']):continue
            h=int(m['task'][3:]);out[h]=dict(h=h,p=m['p'],name='V5.45 '+m['name'],ready=m['ready'])
        # Fallback to historical-pass V5.33/34 weights, re-anchored to exact candle.
        selected,_=c.pre533.selected();states=c.pre533.state(t,True)['models']
        sf=pre_features([(r[0],r[1],r[4],r[5],r[6],r[7],r[8],r[9],r[10]) for r in rows])
        for ident,at,bundle,m,role in selected:
            h=m['h'];st=next((q for q in states if q['h']==h and q['role']==role),None)
            if h in out or not m['passed'] or close<max(at,bundle['end']) or not st or (self.strict and not st['ready']):continue
            # Do not use a model with a demonstrated recent deterioration.
            recent=self.db.execute("SELECT p,baseline,actual FROM pre533_forecasts WHERE model=? AND h=? AND outcome='settled' ORDER BY start DESC LIMIT 50",(ident,h)).fetchall()
            if len(recent)==50 and sum((p-y)**2-(b-y)**2 for p,b,y in recent)>=0:continue
            out[h]=dict(h=h,p=pre_prob(m['w'],sf[m['kind']]),name='V5.33/34 '+m['kind'],ready=st['ready'])
        return list(out.values())
    def finish(self,close,side,t,status,reason,detail,body=None):
        # Same SQLite transaction for decision and notification enqueue.
        if self.db.execute("UPDATE confirm567 SET status=?,reason=?,detail=?,decided=? WHERE close=? AND side=? AND status='pending'",(status,reason,json.dumps(detail,ensure_ascii=False),t,close,side)).rowcount and body:
            nid=self.c.notify519.enqueue('a_confirm567',body)
            if nid is not None:self.db.execute('INSERT OR IGNORE INTO confirm567_delivery VALUES(?,?,?)',(close,side,nid))
    def process(self,t):
        c=self.c
        for close,side,at,ref,raw in self.db.execute("SELECT close,side,at,ref,raw FROM confirm567 WHERE status='pending' ORDER BY close").fetchall():
            def finish(status,reason,detail=None,body=None):self.finish(close,side,t,status,reason,detail or {},body)
            if not self.enabled:finish('held','기능 꺼짐');continue
            if t>=close+90000:finish('held','확정봉/실시간 데이터 대기 시간 초과');continue
            if t<close+15000:continue
            if not (c.connected and c.acks and 0<=t-c.last<30000):continue
            s=close-STEP;rows=c.adv545.bars(s-11*STEP,s)
            if not rows or rows[-1][0]!=s:continue
            if features545(rows) is None:finish('held','연속 정상 12봉 부족/품질 미통과');continue
            if abs(rows[-1][4]/ref-1)>.0005:finish('held','A 신호가와 바이비트 확정 종가 불일치');continue
            px=c.live.get('price');ts=c.live.get('trade_ts',0)
            if not isinstance(px,(int,float)) or not math.isfinite(px) or px<=0 or not 0<=t-ts<15000:continue
            if abs(px/ref-1)>.001:finish('held','신호가 대비 현재가 0.10% 초과 이동',dict(price=px));continue
            models=self.candidates(t,rows)
            imb=sum(r[6]-r[7] for r in rows[-4:])/sum(r[5] for r in rows[-4:])
            detail=dict(models=models,imb=imb,price=px,strict=self.strict)
            if not models:finish('held','사용 가능한 검증 모델 없음',detail);continue
            support=[m for m in models if (m['p'] if side==1 else 1-m['p'])>=.55]
            oppose=[m for m in models if (m['p'] if side==1 else 1-m['p'])<=.45]
            if oppose or not support:finish('held','외부 AI 방향 불일치 또는 확률 부족',detail);continue
            if side*imb<.02:finish('held','최근 12분 체결 수급 불일치/약함',detail);continue
            if not c.notify519.enabled:finish('held','텔레그램 설정 없음',detail);continue
            mode='실시간 비교 통과' if all(m['ready'] for m in support) else '과거 비교 통과 · 실시간 검증 중'
            lines=[format_tv_alert(raw,mode,confirmed=True)]
            lines += [f"{m['h']*3}분 {'상승' if side==1 else '비상승'} 확률 {(m['p'] if side==1 else 1-m['p'])*100:.1f}% · {m['name']}" for m in support]
            lines += [f'12분 수급  {imb*100:+.1f}%\n현재가  {px:,.2f}', '\n방향 예측 · 익절 확률 아님 · 자동 주문 없음']
            finish('queued','외부 방향 및 수급 일치 · 전송 대기열 등록',detail,'\n'.join(lines))
        self.c.audit548.safe(self.c.audit548.capture,t); self.db.commit()
    def state(self):
        counts=dict(self.db.execute('SELECT status,count(*) FROM confirm567 GROUP BY status'))
        r=self.db.execute('SELECT close,side,at,ref,status,reason,detail,decided FROM confirm567 ORDER BY at DESC LIMIT 1').fetchone()
        latest=dict(zip(('close','side','at','ref','status','reason','detail','decided'),r)) if r else None
        if latest:latest['detail']=json.loads(latest['detail'])
        return dict(enabled=self.enabled,strict=self.strict,raw=self.raw,counts=counts,latest=latest,delivery=dict(self.db.execute('SELECT n.status,count(*) FROM confirm567_delivery d JOIN notify519 n ON n.id=d.notify GROUP BY n.status')))
    async def run(self):
        while True:
            try:self.process(now())
            except Exception:
                self.db.rollback()
                # Retain pending decision for retry, without leaking secrets.
            await asyncio.sleep(2)

# V5.48: matched A-only paper audit. No changes to live filter or orders.
class Audit548:
    # All policies share one delayed entry. Stop first when both levels hit.
    policies={'fixed':(.00395,.0025),'balanced':(.00295,.0025),'tight':(.00295,.0015),'wide_tp':(.00495,.003)}
    filters={'current':(.55,.02),'p60':(.60,.02),'p65':(.65,.02),'flow5':(.55,.05),'flow10':(.55,.10)}
    def __init__(self,c):
        self.db=c.db
        self.db.executescript('''CREATE TABLE IF NOT EXISTS audit567_events(close INTEGER,side INTEGER,at INTEGER,decided INTEGER,due INTEGER,ref REAL,decision TEXT,reason TEXT,support REAL,opposition REAL,flow REAL,eligible INTEGER,cohort INTEGER, PRIMARY KEY(close,side));
        CREATE TABLE IF NOT EXISTS audit567_trades(close INTEGER,side INTEGER,policy TEXT,status TEXT,entry REAL,last_bar INTEGER,exit REAL,ended INTEGER,net REAL,observed INTEGER,PRIMARY KEY(close,side,policy));
        CREATE INDEX IF NOT EXISTS audit567_active ON audit567_trades(status);''')
        # Only prospective decisions from installation. Do not relabel old history.
        self.db.execute('CREATE TABLE IF NOT EXISTS audit567_meta(id INTEGER PRIMARY KEY CHECK(id=1),installed INTEGER)')
        self.db.execute('INSERT OR IGNORE INTO audit567_meta VALUES(1,?)',(now(),))
        self.db.execute('''CREATE TABLE IF NOT EXISTS audit567_choices(close INTEGER,side INTEGER,chosen_at INTEGER,filter TEXT,accepted INTEGER,policy TEXT,train_filter INTEGER,train_risk INTEGER,PRIMARY KEY(close,side))''')
        self.error=None
        self.installed=self.db.execute('SELECT installed FROM audit567_meta').fetchone()[0]
    def safe(self,fn,*args):
        self.db.execute('SAVEPOINT audit567_work')
        try:
            fn(*args);self.db.execute('RELEASE audit567_work');self.error=None
        except Exception as e:
            self.db.execute('ROLLBACK TO audit567_work');self.db.execute('RELEASE audit567_work');self.error=type(e).__name__
    def capture(self,t=None):
        if t is None:t=now()
        rows=self.db.execute('''SELECT c.close,c.side,c.at,c.decided,c.ref,c.status,c.reason,c.detail FROM confirm567 c LEFT JOIN audit567_events a ON a.close=c.close AND a.side=c.side WHERE a.close IS NULL AND c.status!='pending' AND c.at>=? ORDER BY c.decided,c.close,c.side''',(self.installed,)).fetchall()
        for close,side,at,decided,ref,status,reason,detail in rows:
            d=json.loads(detail);ps=[m['p'] if side==1 else 1-m['p'] for m in d.get('models',[])];flow=d.get('imb');flow=side*flow if flow is not None else None
            due=close+STEP
            eligible=bool(ps and flow is not None and decided is not None and decided<due)
            # Exclude overlapping holding windows from independent comparison, but record all outcomes.
            prior=self.db.execute('SELECT MAX(due) FROM audit567_events WHERE cohort=1').fetchone()[0]
            cohort=int((prior is None or due>=prior+HOLD530*STEP) and decided is not None and decided<due)
            self.db.execute('INSERT INTO audit567_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(close,side,at,decided,due,ref,status,reason,max(ps) if ps else None,min(ps) if ps else None,flow,int(eligible),cohort))
            self.db.executemany('INSERT INTO audit567_trades(close,side,policy,status) VALUES(?,?,?,?)',[(close,side,k,'waiting' if decided is not None and decided<due else 'late') for k in self.policies])
            # Freeze shadow selection only if captured before the common entry.
            if eligible and decided<=t<due:
                f,k,nf,nr=self.choose(decided)
                row=(close,side,status,max(ps),min(ps),flow,1,cohort,None)
                self.db.execute('INSERT INTO audit567_choices VALUES(?,?,?,?,?,?,?,?)',(close,side,t,f,int(self.accepts(f,row)),k,nf,nr))
    def choose(self,t):
        # Use only genuinely observed, resolved, non-overlapping prior cases.
        rr=self.db.execute("""SELECT e.close,e.side,e.decision,e.support,e.opposition,e.flow,e.eligible,e.cohort,t.net FROM audit567_events e JOIN audit567_trades t USING(close,side) WHERE e.cohort=1 AND e.eligible=1 AND t.policy='fixed' AND t.net IS NOT NULL AND t.observed<=? AND t.ended<=? ORDER BY e.due DESC,e.side LIMIT 300""",(t,t)).fetchall()
        f='current';k='fixed'
        if len(rr)>=100:
            def picked(name,rows):return [r[8] for r in rows if self.accepts(name,r)]
            b=picked('current',rr);br=picked('current',rr[:50]);options=[]
            for name in self.filters:
                if name=='current':continue
                vals=picked(name,rr);recent=picked(name,rr[:50]);v=self.metrics(vals);r=self.metrics(recent);bm=self.metrics(b);rb=self.metrics(br)
                if len(b)>=30 and len(br)>=10 and len(vals)>=max(30,math.ceil(.4*len(b))) and len(recent)>=10 and v['win']>=bm['win'] and v['avg']>max(0.,bm['avg']) and v['total']>max(0.,bm['total']) and r['win']>=rb['win'] and r['avg']>max(0.,rb['avg']):options.append((v['win'],v['avg'],name))
            if options:f=max(options)[2]
        pairs=self.db.execute("""SELECT e.close,e.side,e.decision,e.support,e.opposition,e.flow,e.eligible,e.cohort,t.policy,t.net FROM audit567_events e JOIN audit567_trades t USING(close,side) WHERE e.cohort=1 AND e.eligible=1 AND (e.close,e.side) IN (SELECT close,side FROM audit567_trades WHERE net IS NOT NULL AND observed<=? AND ended<=? GROUP BY close,side HAVING count(*)=4) ORDER BY e.due DESC,e.side,t.policy""",(t,t)).fetchall()
        groups={}
        for r in pairs:
            if self.accepts(f,r):groups.setdefault((r[0],r[1]),{})[r[8]]=r[9]
        g=list(groups.values())[:300];nr=len(g)
        if nr>=100:
            bm=self.metrics([r['fixed'] for r in g]);rb=self.metrics([r['fixed'] for r in g[:50]]);options=[]
            for name in self.policies:
                if name=='fixed':continue
                v=self.metrics([r[name] for r in g]);recent=self.metrics([r[name] for r in g[:50]])
                if v['win']>=bm['win'] and v['avg']>max(0.,bm['avg']) and recent['win']>=rb['win'] and recent['avg']>max(0.,rb['avg']):options.append((v['win'],v['avg'],name))
            if options:k=max(options)[2]
        return f,k,len(rr),nr
    def settle(self,s,t=None):
        if t is None:t=now()
        self.capture(t)
        b=price_bar(self.db,s)
        if not b:return
        o,h,l,c,u=b
        rows=self.db.execute("SELECT e.close,e.side,e.due,t.policy,t.status,t.entry,t.last_bar FROM audit567_events e JOIN audit567_trades t USING(close,side) WHERE t.status IN ('waiting','open') AND e.due<=?",(s,)).fetchall()
        for close,side,due,k,status,entry,last in rows:
            if last is not None and s<=last:continue
            reason=None;px=None;net=None
            if not u or s!=(due if last is None else last+STEP) or not all(math.isfinite(v) and v>0 for v in (o,h,l,c)) or not l<=min(o,c)<=max(o,c)<=h:reason='gap'
            else:
                if entry is None:entry=o
                td,sd=self.policies[k];tp=entry*(1+side*td);sl=entry*(1-side*sd)
                if (l<=sl if side==1 else h>=sl):reason='SL';px=min(o,sl) if side==1 else max(o,sl)
                elif (h>=tp if side==1 else l<=tp):reason='TP';px=tp
                elif s>=due+(HOLD530-1)*STEP:reason='timeout';px=c
                if px is not None:net=side*(px/entry-1)-COST530
            self.db.execute('UPDATE audit567_trades SET status=?,entry=?,last_bar=?,exit=?,ended=?,net=?,observed=? WHERE close=? AND side=? AND policy=?',(reason or 'open',entry,s,px,s+STEP if reason else None,net,t if reason else None,close,side,k))
    @staticmethod
    def metrics(vals):
        n=len(vals)
        return dict(n=n,win=sum(x>0 for x in vals)/n if n else None,avg=sum(vals)/n if n else None,total=sum(vals))
    @classmethod
    def accepts(cls,k,r):
        p,f=cls.filters[k]
        return bool(r[6] and r[3]>=p and r[4]>.45 and r[5]>=f)
    def state(self):
        rows=self.db.execute('''SELECT e.close,e.side,e.decision,e.support,e.opposition,e.flow,e.eligible,e.cohort,t.net FROM audit567_events e JOIN audit567_trades t USING(close,side) WHERE t.policy='fixed' AND t.net IS NOT NULL ORDER BY e.due,e.side''').fetchall()
        independent=[r for r in rows if r[7]]
        filters=[]
        # Research comparisons only; no automatic promotion from reused test results.
        for k in self.filters:
            pool=[r for r in independent if r[6]]
            chosen=[r for r in pool if self.accepts(k,r)]
            filters.append(dict(name=k,**self.metrics([r[8] for r in chosen]),coverage=len(chosen)/len(pool) if pool else None))
        paired=self.db.execute('''SELECT t.policy,t.net FROM audit567_trades t JOIN audit567_events e USING(close,side) WHERE e.cohort=1 AND (t.close,t.side) IN (SELECT close,side FROM audit567_trades GROUP BY close,side HAVING count(net)=4) ORDER BY e.due,e.side''').fetchall()
        shadow=self.db.execute("""SELECT x.filter,x.accepted,x.policy,x.train_filter,x.train_risk,e.close,e.side,t.net,b.net FROM audit567_choices x JOIN audit567_events e USING(close,side) JOIN audit567_trades t ON t.close=x.close AND t.side=x.side AND t.policy=x.policy JOIN audit567_trades b ON b.close=x.close AND b.side=x.side AND b.policy='fixed' WHERE e.cohort=1 AND t.net IS NOT NULL AND b.net IS NOT NULL ORDER BY e.due""").fetchall()
        latest=self.db.execute('SELECT filter,accepted,policy,train_filter,train_risk FROM audit567_choices ORDER BY chosen_at DESC,close DESC LIMIT 1').fetchone()
        shadow_state=dict(n=len(shadow),accepted=self.metrics([r[7] for r in shadow if r[1]]),same_entries_fixed=self.metrics([r[8] for r in shadow if r[1]]),latest=dict(zip(('filter','accepted','policy','train_filter','train_risk'),latest)) if latest else None)
        return dict(error=self.error,shadow=shadow_state,installed=self.installed,all=self.metrics([r[8] for r in rows]),passed=self.metrics([r[8] for r in rows if r[2]=='queued']),held=self.metrics([r[8] for r in rows if r[2]=='held']),independent=len(independent),independent_passed=self.metrics([r[8] for r in independent if r[2]=='queued']),filters=filters,policies=[dict(name=k,tp=v[0],sl=v[1],**self.metrics([n for p,n in paired if p==k])) for k,v in self.policies.items()],status=dict(self.db.execute("SELECT status,count(*) FROM audit567_trades WHERE policy='fixed' GROUP BY status")),minimum=100)

ROI_SCHEMA='smartmoney-bybit-tp-first-v1'
ROI_POLICIES={'roi10_sl15':(.00295,.0015),'roi10_sl25':(.00295,.0025),'roi15_sl25':(.00395,.0025),'roi20_sl30':(.00495,.003)}
ROI_H=120
ROI_COST=.00095
ROI_TASKS=[f'{side}:{k}' for side in ('LONG','SHORT') for k in ROI_POLICIES]
def roi_exit(path,side,policy):
    tr,sr=ROI_POLICIES[policy];e=path[0][0];tp=e*(1+side*tr);sl=e*(1-side*sr)
    for j,(o,h,l,c) in enumerate(path):
        if (l<=sl if side==1 else h>=sl):
            px=min(o,sl) if side==1 else max(o,sl)
            return 0,side*(px/e-1)-ROI_COST,j
        if (h>=tp if side==1 else l<=tp):return 1,side*(tp/e-1)-ROI_COST,j
    return 0,side*(path[-1][3]/e-1)-ROI_COST,len(path)-1

def roi_outcome(path,side,policy):
    return roi_exit(path,side,policy)[:2]

def roi_pass(m):
    return m['threshold'] is not None and all(m[k]['n']>=30 and m[k]['brier']+ (1e-8 if 'calibration' in m else 0)<m[k]['base_brier'] and m[k]['selected_n']>=20 and m[k]['net']>0 and m[k]['tp_rate']>(ROI_POLICIES[m['task'].split(':')[1]][1]+ROI_COST)/sum(ROI_POLICIES[m['task'].split(':')[1]]) for k in ('validation','test'))

class Roi554:
    def __init__(self,c):
        self.c=c;self.db=c.db;self.bundle=None;self.imported=0;self.ident='';self.research=None;self.research_id='';self.research_at=0
        self.db.executescript('''CREATE TABLE IF NOT EXISTS roi554_models(id TEXT PRIMARY KEY, imported INTEGER, payload TEXT);
CREATE TABLE IF NOT EXISTS roi562_research(id TEXT PRIMARY KEY, imported INTEGER, payload TEXT);
CREATE TABLE IF NOT EXISTS roi554_audit(model TEXT,task TEXT,start INTEGER,p REAL,base REAL,y INTEGER,net REAL,status TEXT,PRIMARY KEY(model,task,start));''')
        research=self.db.execute('SELECT id,imported,payload FROM roi562_research ORDER BY imported DESC,rowid DESC LIMIT 1').fetchone()
        if research:self.research_id,self.research_at=research[:2];self.research=json.loads(research[2])
        rows=self.db.execute('SELECT id,imported,payload FROM roi554_models ORDER BY imported DESC,rowid DESC').fetchall()
        for r in rows:
            q=json.loads(r[2])
            if self.bundle is None or any(m['passed'] for m in q['models']):
                self.ident,self.imported=r[:2];self.bundle=q
            if any(m['passed'] for m in q['models']):break
    def install(self,p,t,research=False):
        def req(q):
            if not q:raise ValueError('V5.54 모델 형식 또는 검증 수치 오류')
        def num(v):return type(v) in (int,float) and math.isfinite(v)
        req(isinstance(p,dict) and p.get('schema')==ROI_SCHEMA and p.get('exchange')=='BYBIT' and p.get('symbol')=='BTCUSDT')
        a,b=p['start'],p['end'];req(type(a) is int and type(b) is int and 0<a<b<=t and a%86400000==0 and (b-a)%86400000==0 and 14<=(b-a)//86400000<=365)
        req(isinstance(p['models'],list) and 1<=len(p['models'])<=8);seen=set();out=[]
        for m in p['models']:
            req(m['task'] in ROI_TASKS and m['task'] not in seen);seen.add(m['task'])
            req(m['name'] in ('logistic','LightGBM','XGBoost','CatBoost','MLP','boost_stumps','regime_mix') and type(m['train']) is int and m['train']>=200 and num(m['base']) and 0<m['base']<1 and num(m['shrink']) and 0<=m['shrink']<=1)
            Advanced545.validate_model(m['model']);th=m['threshold'];req(th is None or num(th) and .49<=th<=.95)
            q={k:m[k] for k in ('task','name','train','base','shrink','model','threshold')}
            if 'calibration' in m:
                cal=m['calibration'];req(isinstance(cal,dict) and num(cal.get('slope')) and 0<=cal['slope']<=2 and num(cal.get('intercept')) and abs(cal['intercept'])<=80)
                q['calibration']={k:cal[k] for k in ('slope','intercept')}
            for k in ('validation','test'):
                v=m[k];req(type(v['n']) is int and v['n']>=20 and type(v['selected_n']) is int and 0<=v['selected_n']<=v['n'] and all(num(v[j]) and 0<=v[j]<=1 for j in ('brier','base_brier')))
                req((v['selected_n']==0 and v['net'] is None and v['tp_rate'] is None) or (v['selected_n']>0 and num(v['net']) and abs(v['net'])<=1 and num(v['tp_rate']) and 0<=v['tp_rate']<=1))
                q[k]={j:v[j] for j in ('n','selected_n','brier','base_brier','net','tp_rate')}
            q['passed']=roi_pass(q);out.append(q)
        payload=dict(schema=ROI_SCHEMA,exchange='BYBIT',symbol='BTCUSDT',start=a,end=b,models=out)
        raw=json.dumps(payload,sort_keys=True,separators=(',',':'),allow_nan=False);ident=hashlib.sha256(raw.encode()).hexdigest()
        if research:
            ident='research562:'+ident
            self.db.execute('INSERT OR IGNORE INTO roi562_research VALUES(?,?,?)',(ident,t,raw));self.db.commit()
            self.research=payload;self.research_id=ident;self.research_at=self.db.execute('SELECT imported FROM roi562_research WHERE id=?',(ident,)).fetchone()[0]
            return dict(ok=True,passed=sum(m['passed'] for m in out),total=len(out))
        self.db.execute('INSERT OR IGNORE INTO roi554_models VALUES(?,?,?)',(ident,t,raw));self.db.commit()
        # Preserve previously passing models when a new upload fails all gates.
        if not self.bundle or any(m['passed'] for m in out) or not any(m['passed'] for m in self.bundle['models']):
            self.bundle=payload;self.ident=ident;self.imported=self.db.execute('SELECT imported FROM roi554_models WHERE id=?',(ident,)).fetchone()[0]
        return dict(ok=True,passed=sum(m['passed'] for m in out),total=len(out))
    def features(self,s):
        rows=self.db.execute("SELECT b.start,b.o,b.h,b.l,b.c,b.volume,b.buy,b.sell,f.large_buy,f.large_sell,b.reason FROM bars b JOIN flow510_bars f ON f.start=b.start WHERE b.start BETWEEN ? AND ? ORDER BY b.start",(s-11*STEP,s)).fetchall()
        # Orderbook sampling is irrelevant to trade-only features. Partial/recovered/volume-mismatched flow is not valid.
        rows=[(*r[:-1],int(set(r[-1].split(','))<= {'checks_passed','book_sparse'})) for r in rows]
        return features545(rows)
    def predict(self,s):
        if not self.bundle or s+STEP<max(self.imported,self.bundle['end']):return []
        f=self.features(s)
        if f is None:return []
        return [(m,pred545(m,*f)) for m in self.bundle['models']]
    def step(self,s,t):
        for mid,task,a in self.db.execute("SELECT model,task,start FROM roi554_audit WHERE model LIKE 'research562:%' AND status='pending' AND start+?<=?",(2*STEP,s)).fetchall():
            path=[];status='pending';y=net=None
            for k in range(a+2*STEP,min(s,a+(ROI_H+1)*STEP)+STEP,STEP):
                v=price_bar(self.db,k)
                if not v or not v[4]:status='gap';break
                path.append(v[:4]);side=1 if task.startswith('LONG') else -1;policy=task.split(':')[1];tr,sr=ROI_POLICIES[policy];e=path[0][0]
                o,h,l,c=v[:4]
                hit=(l<=e*(1-sr) or h>=e*(1+tr)) if side==1 else (h>=e*(1+sr) or l<=e*(1-tr))
                if hit or len(path)==ROI_H:y,net=roi_outcome(path,side,policy);status='settled';break
            if status!='pending':self.db.execute('UPDATE roi554_audit SET y=?,net=?,status=? WHERE model=? AND task=? AND start=?',(y,net,status,mid,task,a))
        for mid,task,a in self.db.execute("SELECT model,task,start FROM roi554_audit WHERE model NOT LIKE 'research562:%' AND status='pending' AND start+?<=?",((ROI_H+1)*STEP,s)).fetchall():
            rows=self.db.execute('SELECT start FROM bars WHERE start BETWEEN ? AND ? ORDER BY start',(a+2*STEP,a+(ROI_H+1)*STEP)).fetchall()
            path=[price_bar(self.db,r[0]) for r in rows];valid=len(path)==ROI_H and all(r[0]==a+(i+2)*STEP and v and v[4] for i,(r,v) in enumerate(zip(rows,path)))
            y,net=roi_outcome([v[:4] for v in path],1 if task.startswith('LONG') else -1,task.split(':')[1]) if valid else (None,None)
            self.db.execute('UPDATE roi554_audit SET y=?,net=?,status=? WHERE model=? AND task=? AND start=?',(y,net,'settled' if valid else 'gap',mid,task,a))
        if not self.c.connected or not self.c.acks or not 0<=t-self.c.last<30000 or not s+STEP<=t<s+2*STEP:return
        if self.research and s+STEP>=max(self.research_at,self.research['end']):
            f=self.features(s)
            if f is not None:
                for m in self.research['models']:
                    if self.db.execute("SELECT 1 FROM roi554_audit WHERE model=? AND task=? AND (status='pending' OR start>?)",(self.research_id,m['task'],s-5*STEP)).fetchone():continue
                    self.db.execute("INSERT OR IGNORE INTO roi554_audit VALUES(?,?,?,?,?,NULL,NULL,'pending')",(self.research_id,m['task'],s,pred545(m,*f),m['base']))
        for m,p in self.predict(s):
            if self.db.execute('SELECT 1 FROM roi554_audit WHERE model=? AND task=? AND start>?',(self.ident,m['task'],s-(ROI_H+13)*STEP)).fetchone():continue
            self.db.execute("INSERT OR IGNORE INTO roi554_audit VALUES(?,?,?,?,?,NULL,NULL,'pending')",(self.ident,m['task'],s,p,m['base']))
    def state(self,t):
        ps={m['task']:p for m,p in self.predict(bucket(t)-STEP)} if self.c.connected and self.c.acks and 0<=t-self.c.last<30000 else {}
        out=[]
        for m in (self.bundle or {}).get('models',[]):
            n,b,bb=self.db.execute("SELECT count(*),avg((p-y)*(p-y)),avg((base-y)*(base-y)) FROM roi554_audit WHERE model=? AND task=? AND status='settled'",(self.ident,m['task'])).fetchone()
            out.append({**{k:m[k] for k in ('task','name','train','passed','threshold','test')},'p':ps.get(m['task']),'audit_n':n,'audit_brier':b,'audit_base':bb})
        research=[]
        for m in (self.research or {}).get('models',[]):
            n,b,bb,win,net=self.db.execute("SELECT count(*),avg((p-y)*(p-y)),avg((base-y)*(base-y)),avg(y),avg(net) FROM roi554_audit WHERE model=? AND task=? AND status='settled'",(self.research_id,m['task'])).fetchone()
            research.append(dict(task=m['task'],name=m['name'],n=n,brier=b,base_brier=bb,tp_rate=win,net=net))
        return dict(models=out,research=research,days=((self.bundle['end']-self.bundle['start'])//86400000 if self.bundle else 0))

class Independent551:
    # Separate research cohort; never consumes TradingView events or places orders.
    policies={"roi10_sl15":(.00295,.0015),"roi10_sl25":(.00295,.0025),"roi15_sl25":(.00395,.0025),"roi20_sl30":(.00495,.003)}
    def __init__(self,c):
        self.c=c; self.db=c.db
        self.enabled=os.getenv('TELEGRAM_AI_INDEPENDENT','1')=='1';self.wait_reason='첫 확정봉 대기';self.last_scan=None
        self.db.execute('''CREATE TABLE IF NOT EXISTS independent567(start INTEGER PRIMARY KEY, side INTEGER, p REAL, source TEXT, ref REAL, due INTEGER, entry REAL, tp REAL, sl REAL, last_bar INTEGER, status TEXT, net REAL)''')
        self.db.execute("CREATE TABLE IF NOT EXISTS independent567_policy(start INTEGER, policy TEXT, tp_rate REAL, sl_rate REAL, entry REAL, last_bar INTEGER, status TEXT DEFAULT 'waiting', net REAL, PRIMARY KEY(start,policy))")
        self.db.execute("CREATE TABLE IF NOT EXISTS independent567_pick(start INTEGER PRIMARY KEY, policy TEXT)")
    def pick(self):
        # Only fully settled common cohorts; no future data or legacy trades.
        rows=self.db.execute("SELECT policy,count(*),avg(net),avg(net>0) FROM independent567_policy WHERE start IN (SELECT start FROM independent567_policy GROUP BY start HAVING count(net)=?) GROUP BY policy",(len(self.policies),)).fetchall()
        eligible=[r for r in rows if r[1]>=100 and r[2]>0]
        return max(eligible,key=lambda r:(r[3],r[2]))[0] if eligible else 'roi10_sl25'
    def settle_policies(self,s,o,h,l,c,usable):
        rows=self.db.execute("SELECT p.start,p.policy,p.tp_rate,p.sl_rate,p.entry,p.last_bar,p.status,i.side,i.due FROM independent567_policy p JOIN independent567 i ON i.start=p.start WHERE p.status IN ('waiting','open') AND i.due<=?",(s,)).fetchall()
        for a,k,tr,sr,e,last,status,side,due in rows:
            if last is not None and s<=last:continue
            net=None
            if not usable or s!=(due if last is None else last+STEP):status='gap'
            else:
                if status=='waiting':e=o;status='open'
                tp=e*(1+side*tr);sl=e*(1-side*sr)
                if (l<=sl if side==1 else h>=sl):status='SL';px=min(o,sl) if side==1 else max(o,sl)
                elif (h>=tp if side==1 else l<=tp):status='TP';px=tp
                elif s>=due+(HOLD530-1)*STEP:status='timeout';px=c
                if status!='open':net=side*(px/e-1)-COST530
            self.db.execute('UPDATE independent567_policy SET entry=?,last_bar=?,status=?,net=? WHERE start=? AND policy=?',(e,s,status,net,a,k))
    def send(self,text):
        if self.enabled:self.c.notify519.enqueue('independent567',text+'\n\n연구용 모의매매 · 자동 주문 없음')
    def live_policy_ok(self,roi,m):
        rows=self.db.execute("SELECT p,base,y,net FROM roi554_audit WHERE model=? AND task=? AND status='settled' ORDER BY start DESC LIMIT 100",(roi.ident,m['task'])).fetchall()
        if len(rows)<50:return True # explicit historical-pass research, not live validation
        chosen=[r for r in rows if r[0]>=m['threshold']]
        tr,sr=ROI_POLICIES[m['task'].split(':')[1]]
        return bool(len(chosen)>=10 and sum((p-y)**2 for p,b,y,net in rows)<sum((b-y)**2 for p,b,y,net in rows) and sum(r[3] for r in chosen)>0 and sum(r[2] for r in chosen)/len(chosen)>(sr+ROI_COST)/(tr+sr))
    def step(self,s,t):
        bar=price_bar(self.db,s)
        if not bar:return
        o,h,l,c,usable=bar
        self.settle_policies(s,o,h,l,c,usable)
        self.c.trend565.settle(s,bar)
        self.last_scan=t
        for a,side,p,source,ref,due,entry,tp,sl,last,status,net in self.db.execute("SELECT * FROM independent567 WHERE status IN ('waiting','open') AND due<=?",(s,)).fetchall():
            if last is not None and s<=last:continue
            if not usable or s!=(due if last is None else last+STEP):status='gap'
            else:
                if status=='waiting':
                    pick=self.db.execute('SELECT policy FROM independent567_pick WHERE start=?',(a,)).fetchone()
                    tr,sr=self.policies[pick[0]] if pick else (TP530,SL530)
                    entry=o;tp=entry*(1+side*tr);sl=entry*(1-side*sr);status='open'
                if (l<=sl if side==1 else h>=sl):status='SL';px=min(o,sl) if side==1 else max(o,sl)
                elif (h>=tp if side==1 else l<=tp):status='TP';px=tp
                elif s>=due+(HOLD530-1)*STEP:status='timeout';px=c
                if status in ('SL','TP','timeout'):net=side*(px/entry-1)-COST530
            self.db.execute('UPDATE independent567 SET entry=?,tp=?,sl=?,last_bar=?,status=?,net=? WHERE start=?',(entry,tp,sl,s,status,net,a))
            fusion=self.db.execute("SELECT status FROM fusion892 WHERE engine='independent' AND start=? AND side=?",(a,side)).fetchone()
            if status!='open' and (not fusion or fusion[0] in ('research_agree','verified_agree')):self.send(f'AI 독립 · {status}\nBTCUSDT {"LONG" if side==1 else "SHORT"}\n'+(f'모의 진입가 {entry:,.2f}\n50배 순ROI {net*5000:+.2f}%' if net is not None else '데이터 공백 · 평가 제외'))
        if not self.c.connected or not self.c.acks or t-self.c.last>=30000 or not s+STEP<=t<s+2*STEP:self.wait_reason='정상 실시간 수급 입력 대기';return
        if self.db.execute("SELECT 1 FROM independent567_policy WHERE status IN ('waiting','open')").fetchone():self.wait_reason="정책 비교 진행 중";return
        if self.db.execute("SELECT 1 FROM independent567 WHERE status IN ('waiting','open') OR start>?",(s-5*STEP,)).fetchone():self.wait_reason="진행 중 또는 재진입 대기";return
        roi=self.c.roi554; passed=bool(roi.bundle and any(m['passed'] for m in roi.bundle['models']));chosen=None
        if passed:
            predictions=roi.predict(s)
            if not predictions:self.wait_reason='TP 확률 모델 · 연속 정상 체결봉 대기';return
            candidates=[(m,p) for m,p in predictions if m['passed'] and p>=m['threshold'] and p>(ROI_POLICIES[m['task'].split(':')[1]][1]+ROI_COST)/sum(ROI_POLICIES[m['task'].split(':')[1]])]
            candidates=[(m,p) for m,p in candidates if self.live_policy_ok(roi,m)]
            if not candidates:self.wait_reason='TP 확률 모델 · 기준 미충족 또는 최근 검증 악화';return
            m,p=max(candidates,key=lambda v:(v[1],v[0]['validation']['net']));side=1 if m['task'].startswith('LONG') else -1;chosen=m['task'].split(':')[1]
            source='TP 우선 도달 · '+m['name']+' · 과거 검증 / 실시간 연구'
        else:
            self.wait_reason='검증된 TP 선도달 모델 대기 · 방향 예측만으로 진입하지 않음';return
        ref=self.c.live.get('price');ts=self.c.live.get('trade_ts',0)
        if not ref or not 0<=t-ts<=15000 or abs(ref/c-1)>.001:self.wait_reason="실시간 가격 신선도 또는 가격 이탈";return
        due=bucket(t)+STEP
        policy=chosen or self.pick()
        ctx=self.c.trend565.context(s+STEP,side,self.c.a561.context(s,t,side))
        self.c.trend565.observe(s,side,policy,due,ctx)
        if not ctx['allowed']:self.wait_reason='상위 추세 역방향 · 구조·수급 반전 미확인';return
        source+=' · '+ctx['label']
        if not self.db.execute("INSERT OR IGNORE INTO independent567(start,side,p,source,ref,due,status) VALUES(?,?,?,?,?,?,'waiting')",(s,side,p,source,ref,due)).rowcount:return
        fusion_status,fusion_ok,direction_score=self.c.fusion892.record('independent',s,t,side,True)
        self.wait_reason='AI 방향 일치 · 독립 연구 후보' if fusion_status in ('research_agree','verified_agree') else 'AI 방향 보류 · 비교 후보만 등록';policy=chosen or self.pick();tr,sr=self.policies[policy]
        self.db.execute('INSERT INTO independent567_pick VALUES(?,?)',(s,policy))
        self.db.executemany('INSERT INTO independent567_policy(start,policy,tp_rate,sl_rate) VALUES(?,?,?,?)',[(s,k,*v) for k,v in self.policies.items()])
        if fusion_status not in ('research_agree','verified_agree'):return
        self.send(f'AI 융합 연구용 · 방향 일치 {direction_score:.1%} (TP 확률 아님)\n{"🟢 LONG" if side==1 else "🔴 SHORT"} · AI 독립 후보\nBTCUSDT · TradingView 무관\n\n기준가 {ref:,.2f}\n예상 익절가 {ref*(1+side*tr):,.2f} ({(tr-COST530)*5000:+.2f}%)\n예상 손절가 {ref*(1-side*sr):,.2f} ({(-sr-COST530)*5000:+.2f}%)\n50배 예상 순ROI · {policy}\n{("TP 선도달 추정 %.1f%%"%(p*100)) if chosen else ("15분 방향 추정 %.1f%% · 익절 확률 아님"%(max(p,1-p)*100))}\n{source}\n다음 전체 봉 시가로 모의 평가')
    def state(self):
        n,w,avg=self.db.execute('SELECT count(net),sum(net>0),avg(net) FROM independent567').fetchone()
        return dict(wait_reason=self.wait_reason,last_scan=self.last_scan,policy_next=self.pick(),policy_stats=self.db.execute("SELECT policy,count(net),sum(net>0),avg(net) FROM independent567_policy GROUP BY policy").fetchall(),enabled=self.enabled,settled=n,wins=w or 0,avg=avg,recent=self.db.execute('SELECT start,side,p,source,ref,status,net FROM independent567 ORDER BY start DESC LIMIT 10').fetchall())

# V5.56 automatic historical trainer. Child process never touches live.sqlite3.
import datetime as dt, gzip, hashlib, sys, random, shutil, tempfile
import urllib.request, urllib.error
AUTO_DAY=86400000
AUTO_SCHEMA='v563-windows-1'
AUTO_WINDOWS=(30,60,90,180)
AUTO_TOTAL=len(AUTO_WINDOWS)*len(ROI_TASKS)
def auto_write(path,obj):
    tmp=path.with_suffix('.tmp')
    with tmp.open('w',encoding='utf-8') as f:
        json.dump(obj,f,ensure_ascii=False,allow_nan=False,separators=(',',':'));f.flush();os.fsync(f.fileno())
    os.replace(tmp,path)
def auto_read(path,default=None):
    try:return json.loads(path.read_text(encoding='utf-8'))
    except FileNotFoundError:return default

def auto_aggregate(stream,first,tmpdir,progress=lambda n:None):
    # Disk-backed unique trade IDs; bounded RAM; timestamps may be out of order.
    accum={}; n=0; ids=[]
    with tempfile.TemporaryDirectory(prefix='sm556-',dir=tmpdir) as td:
        db=sqlite3.connect(Path(td)/'ids.db')
        try:
            db.execute('PRAGMA journal_mode=OFF');db.execute('PRAGMA synchronous=OFF');db.execute('CREATE TABLE ids(id TEXT PRIMARY KEY) WITHOUT ROWID')
            def flush():
                db.executemany('INSERT INTO ids VALUES(?)',ids);db.commit();ids.clear()
            for r in csv.DictReader(stream):
                ts=float(r['timestamp']);p=float(r['price']);q=float(r['size']);side=r['side'];ident=r['trdMatchID']
                if not all(math.isfinite(v) for v in (ts,p,q)) or p<=0 or q<=0 or side not in ('Buy','Sell') or r['symbol']!='BTCUSDT' or not ident or len(ident)>128:raise ValueError('invalid historical trade')
                ms=math.floor(ts*1000+1e-5)
                if not first<=ms<first+AUTO_DAY:raise ValueError('historical UTC range mismatch')
                s=bucket(ms);key=(ts,n);buy=side=='Buy';big=p*q>=100000; a=accum.get(s)
                if a is None:a=accum[s]=[key,p,key,p,p,p,0.,0.,0.,0.,0.]
                if key<a[0]:a[0],a[1]=key,p
                if key>a[2]:a[2],a[3]=key,p
                a[4]=max(a[4],p);a[5]=min(a[5],p);a[6]+=q;a[7 if buy else 8]+=q
                if big:a[9 if buy else 10]+=q
                ids.append((ident,));n+=1
                if len(ids)>=10000:flush()
                if n%100000==0:
                    if shutil.disk_usage(td).free<128*1024**2 or n>15000000:raise ValueError('daily temporary storage/trade limit')
                    progress(n);time.sleep(.03)
            if ids:flush()
        finally:db.close()
    if sorted(accum)!=list(range(first,first+AUTO_DAY,STEP)):raise ValueError('historical candle gap')
    rows=[[s,a[1],a[4],a[5],a[3],*a[6:],1] for s,a in sorted(accum.items())]
    auto_check_day(rows,first);return rows

def auto_check_day(rows,first):
    if len(rows)!=480:raise ValueError('invalid daily checkpoint size')
    for i,r in enumerate(rows):
        if len(r)!=11 or r[0]!=first+i*STEP or r[-1]!=1 or not valid_ohlc(*r[1:5]) or not all(math.isfinite(x) and x>=0 for x in r[5:10]) or r[5]<=0 or abs(r[6]+r[7]-r[5])>max(1e-5,r[5]*.001) or r[8]>r[6]+1e-5 or r[9]>r[7]+1e-5:raise ValueError('invalid daily checkpoint')

def auto_day(root,first,progress):
    day=dt.datetime.fromtimestamp(first/1000,dt.timezone.utc).date().isoformat();path=root/'days'/f'{day}.json'
    if path.exists():
        rows=auto_read(path);auto_check_day(rows,first);return rows
    if shutil.disk_usage(root).free<64*1024**2:raise ValueError('persistent storage free space below 64 MiB')
    url=f'https://public.bybit.com/trading/BTCUSDT/BTCUSDT{day}.csv.gz'
    with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'SmartMoneyResearch/5.56'}),timeout=45) as response:
        with gzip.GzipFile(fileobj=response) as gz:
            with io.TextIOWrapper(gz,encoding='utf-8-sig',newline='') as stream:rows=auto_aggregate(stream,first,tempfile.gettempdir(),progress)
    auto_write(path,rows);return rows

def auto_group(rows,a,b,stride=1):
    group=[]
    for i in range(a+11,b-ROI_H-1,stride):
        f=features545(rows[i-11:i+1])
        if f is not None:group.append((i,*f))
    return group

def auto_groups(rows):
    N=len(rows);cuts=[0,int(N*.55),int(N*.65),int(N*.80),N]
    return [auto_group(rows,a,b,3 if g==0 else 1) for g,(a,b) in enumerate(zip(cuts,cuts[1:]))]

def auto_early_groups(rows):
    N=len(rows);cuts=[0,int(N*.40),int(N*.50),int(N*.65)]
    return [auto_group(rows,a,b,3 if g==0 else 1) for g,(a,b) in enumerate(zip(cuts,cuts[1:]))]

def auto_window_groups(rows,days):
    n=len(rows);short=AUTO_WINDOWS[0]*480;start=n-days*480
    if start<0 or n<short:raise ValueError('insufficient history for common windows')
    anchor=n-short
    cuts=[anchor+int(short*f) for f in (.40,.50,.55,.65,.80)]
    e1,e2,l1,l2,l3=cuts
    latest=[auto_group(rows,start,l1,3),auto_group(rows,l1,l2),auto_group(rows,l2,l3),auto_group(rows,l3,n)]
    early=[auto_group(rows,start,e1,3),auto_group(rows,e1,e2),auto_group(rows,e2,l2)]
    return latest,early

def auto_samples(rows,group,task,independent):
    side=1 if task.startswith('LONG') else -1;policy=task.split(':')[1];out=[];next_i=-1
    for i,x,r in group:
        if i<next_i:continue
        y,net,exit_i=roi_exit([q[1:5] for q in rows[i+2:i+ROI_H+2]],side,policy)
        out.append((x,y,net,r))
        if independent:next_i=max(i+5,i+2+exit_i)
    return tuple([a[j] for a in out] for j in range(4))

def auto_calibration(raw,y):
    # Fit only on the calibration partition, shrink slopes toward constant prior.
    base=(sum(y)+1)/(len(y)+2);logits=[math.log(max(1e-8,min(1-1e-8,p))/(1-max(1e-8,min(1-1e-8,p)))) for p in raw]
    options=[]
    for slope in (0.,.25,.5,.75,1.,1.5,2.):
        lo,hi=-60.,60.
        for _ in range(24):
            mid=(lo+hi)/2
            if sum(sig545(slope*z+mid) for z in logits)/len(logits)<base:lo=mid
            else:hi=mid
        intercept=(lo+hi)/2;loss=sum((sig545(slope*z+intercept)-v)**2 for z,v in zip(logits,y))/len(y)
        options.append((loss+.00005*slope*slope,dict(slope=slope,intercept=intercept)))
    return base,min(options,key=lambda a:a[0])[1]

def auto_metrics(g,p,th,base):
    y=g[1];sel=[i for i,v in enumerate(p) if th is not None and v>=th];n=len(sel)
    return dict(n=len(y),brier=sum((a-b)**2 for a,b in zip(p,y))/len(y),base_brier=sum((base-b)**2 for b in y)/len(y),selected_n=n,net=sum(g[2][i] for i in sel)/n if n else None,tp_rate=sum(y[i] for i in sel)/n if n else None)

def auto_reasons(q,be):
    out=[]
    if q['n']<30:out.append('전체 독립 표본 부족')
    if q['selected_n']<20:out.append('진입 표본 20개 미만')
    if q['brier']+1e-8>=q['base_brier']:out.append('Brier 기준 미개선')
    if q['net'] is None or q['net']<=0:out.append('순수익 미충족')
    if q['tp_rate'] is None or q['tp_rate']<=be:out.append('TP율 손익분기 미충족')
    return out

def auto_linear(X,Y,reg,weights=None):
    # Mini-batch logistic descent; deterministic; no numpy/sklearn dependency.
    weights=weights or [1.]*len(Y);rng=random.Random(556);w=[0.]*20;mean=(sum(y*q for y,q in zip(Y,weights))+1)/(sum(weights)+2);bias=math.log(mean/(1-mean));idx=list(range(len(Y)))
    for ep in range(24):
        rng.shuffle(idx);lr=.25/(1+ep*.08)
        for a in range(0,len(idx),128):
            batch=idx[a:a+128]; grad=[0.]*20;gb=0.
            for i in batch:
                x=X[i];e=(sig545(bias+sum(v*q for v,q in zip(w,x)))-Y[i])*weights[i];gb+=e
                for j,v in enumerate(x):grad[j]+=e*v
            bias-=lr*gb/len(batch)
            for j in range(20):w[j]-=lr*(grad[j]/len(batch)+reg*w[j])
        time.sleep(.015)
    return dict(type='linear',w=w,bias=bias)

def auto_stumps(X,Y,weights=None):
    # Histogram gradient boosting with depth-one trees, deterministic bounded fit.
    weights=weights or [1.]*len(Y);base=(sum(y*q for y,q in zip(Y,weights))+1)/(sum(weights)+2);bias=math.log(base/(1-base));z=[bias]*len(Y);trees=[]
    bins=[[min(7,max(0,int((x[j]+1)*4))) for x in X] for j in range(20)]
    for _ in range(24):
        ps=[sig545(v) for v in z];g=[(y-p)*q for y,p,q in zip(Y,ps,weights)];h=[p*(1-p)*q for p,q in zip(ps,weights)];G=sum(g);H=sum(h);best=None
        for j,b in enumerate(bins):
            gs=[0.]*8;hs=[0.]*8
            for k,a,v in zip(b,g,h):gs[k]+=a;hs[k]+=v
            a=v=0.
            for k in range(7):
                a+=gs[k];v+=hs[k];gain=a*a/(v+5)+(G-a)**2/(H-v+5)-G*G/(H+5)
                if best is None or gain>best[0]:best=(gain,j,k,a/(v+5),(G-a)/(H-v+5))
        _,j,k,left,right=best;left*=.15;right*=.15;th=(k+1)/4-1
        trees.append([j,th,True,left,right]);z=[v+(left if x[j]<th else right) for v,x in zip(z,X)]
        time.sleep(.005)
    return dict(type='trees',bias=bias,scale=1.,float32=False,trees=trees)

def auto_mlp(X,Y,weights=None):
    weights=weights or [1.]*len(Y);rng=random.Random(559);width=8;w=[[rng.uniform(-.2,.2) for _ in range(width)] for _ in range(20)];b=[0.]*width;v=[rng.uniform(-.2,.2) for _ in range(width)];base=(sum(Y)+1)/(len(Y)+2);c=math.log(base/(1-base));idx=list(range(len(Y)))
    for ep in range(12):
        rng.shuffle(idx);lr=.015/(1+ep*.1)
        for i in idx:
            x=X[i];a=[max(0.,b[j]+sum(x[k]*w[k][j] for k in range(20))) for j in range(width)];err=(sig545(c+sum(q*t for q,t in zip(a,v)))-Y[i])*weights[i];d=[err*v[j] if a[j]>0 else 0. for j in range(width)]
            c-=lr*err
            for j in range(width):v[j]-=lr*(err*a[j]+.002*v[j]);b[j]-=lr*d[j]
            for k in range(20):
                for j in range(width):w[k][j]-=lr*(d[j]*x[k]+.002*w[k][j])
        time.sleep(.01)
    return dict(type='mlp',weights=[w,[[q] for q in v]],biases=[b,[c]])

def auto_mix(members,cal):
    # Calibrate weights only on calibration partition; sparse regimes use global weights.
    X,Y,_,R=cal;pred=[[raw545(m,x,r) for x,r in zip(X,R)] for m in members]
    def weights(idx):
        loss=[sum((p[i]-Y[i])**2 for i in idx)/len(idx) for p in pred];w=[math.exp(-12*(v-min(loss))) for v in loss];return [v/sum(w) for v in w]
    global_w=weights(list(range(len(Y))));out=[]
    for r in range(4):
        idx=[i for i,k in enumerate(R) if k==r];a=weights(idx) if len(idx)>=10 else global_w;sh=len(idx)/(len(idx)+30)
        out.append([sh*v+(1-sh)*g for v,g in zip(a,global_w)])
    return dict(type='regime_mix',members=members,weights=out)

def auto_fit_task(rows,groups,task,details=None,early_groups=None,defer_test=False,recency=False):
    policy=task.split(':')[1];tr,sr=ROI_POLICIES[policy];be=(sr+ROI_COST)/(tr+sr)
    def fit(gs):
        sets=[auto_samples(rows,g,task,j>0) for j,g in enumerate(gs[:3] if defer_test else gs)]
        X,Y,_,_=sets[0];ca,va=sets[1:3]
        if len(Y)<200 or min(len(g[1]) for g in sets[1:])<20 or len(set(Y))<2:return None
        rng=random.Random(559);idx=sorted(rng.sample(range(len(Y)),min(len(Y),5000)));xx=[X[i] for i in idx];yy=[Y[i] for i in idx]
        weights=None
        if recency:
            # 60-day half-life, normalized, applied only to training loss.
            last=gs[0][-1][0];weights=[2**(-(last-gs[0][i][0])*STEP/(60*AUTO_DAY)) for i in idx];mean=sum(weights)/len(weights);weights=[w/mean for w in weights]
        models=[('logistic',auto_linear(xx,yy,reg,weights)) for reg in (.002,.02)]
        models.extend([('boost_stumps',auto_stumps(xx,yy,weights)),('MLP',auto_mlp(xx,yy,weights))]);models.append(('regime_mix',auto_mix([m for _,m in models],ca)))
        out=[]
        for name,m in models:
            pc=[raw545(m,x,r) for x,r in zip(ca[0],ca[3])];base,cal=auto_calibration(pc,ca[1]);model=dict(task=task,name=name,train=len(yy),base=base,shrink=1.,calibration=cal,model=m)
            pv=[pred545(model,x,r) for x,r in zip(va[0],va[3])];out.append((model,va,pv))
        return out,sets
    latest=fit(groups)
    early=fit(early_groups) if early_groups is not None else None
    if latest is None or (early_groups is not None and early is None):
        if details is not None:details.append(dict(name='학습 준비',reason='학습/검증 데이터 부족',selected_n=0))
        return None
    candidates,sets=latest;old=early[0] if early else None
    # Never tune on final test. Thresholds start at each policy break-even, not arbitrary 50%.
    thresholds=sorted(set([be]+[i/100 for i in range(math.ceil(be*100),96)]))
    report=[];ranked=[]
    for j,(m,g,p) in enumerate(candidates):
        prev=old[j] if old else None;opts=[]
        for th in thresholds:
            q=auto_metrics(g,p,th,m['base']);e=auto_metrics(prev[1],prev[2],th,prev[0]['base']) if prev else q
            opts.append((th,q,e))
        good=[v for v in opts if not auto_reasons(v[1],be) and not auto_reasons(v[2],be)]
        best=max(good,key=lambda v:(min(v[1]['tp_rate'],v[2]['tp_rate']),min(v[1]['net'],v[2]['net']),v[1]['selected_n'])) if good else None
        # Diagnostic threshold selected only from validation, even when no policy passes.
        diag=best or max(opts,key=lambda v:(-len(auto_reasons(v[1],be))-len(auto_reasons(v[2],be)),v[1]['selected_n'],v[1]['net'] if v[1]['net'] is not None else -1))
        th,q,e=diag;reasons=auto_reasons(q,be);early_reasons=auto_reasons(e,be)
        actual=best[0] if best else None
        v=q if best else auto_metrics(g,p,None,m['base'])
        report.append(dict(name=m['name']+(' L2='+str((.002,.02)[j]) if j<2 else ''),threshold=actual,diagnostic_threshold=th,**q,early=e,be=be,p_min=min(p),p_max=max(p),p_mean=sum(p)/len(p),slope=m['calibration']['slope'],reason=' / '.join(reasons+['이전 구간: '+x for x in early_reasons]) or '선택 검증 통과'))
        ranked.append((m,actual,v,q,e))
    j=min(range(len(ranked)),key=lambda j:(ranked[j][1] is None,-min(ranked[j][2]['tp_rate'] or 0,ranked[j][4]['tp_rate'] or 0),ranked[j][2]['brier']-ranked[j][2]['base_brier']))
    m,th,v,_,_=ranked[j]
    if defer_test:
        report[j]['window_chosen']=True
        if details is not None:details.extend(report)
        return dict(m,threshold=th,validation=v)
    te=sets[3];pt=[pred545(m,x,r) for x,r in zip(te[0],te[3])];t=auto_metrics(te,pt,th,m['base'])
    report[j]['final_test']=t;report[j]['final_reason']=' / '.join(auto_reasons(t,be)) or '최종 테스트 통과';report[j]['chosen']=True
    if details is not None:details.extend(report)
    return dict(m,threshold=th,validation=v,test=t)

def auto_select(models,x,r):
    # Match independent567 runtime selection exactly, including validation net tie-break.
    eligible=[(m,pred545(m,x,r)) for m in models if m['threshold'] is not None]
    eligible=[(m,p) for m,p in eligible if p>=m['threshold']]
    return max(eligible,key=lambda q:(q[1],q[0]['validation']['net'])) if eligible else None

def auto_policy_score(rows,group,models):
    wins=tp=0;n=0;net=0.;next_i=-1;opportunities=0
    for i,x,r in group:
        if i<next_i:continue
        opportunities+=1;selected=auto_select(models,x,r)
        if selected is None:continue
        m,p=selected;side=1 if m['task'].startswith('LONG') else -1;path=[q[1:5] for q in rows[i+2:i+ROI_H+2]]
        outcomes={k:roi_exit(path,side,k) for k in ROI_POLICIES};y,v,_=outcomes[m['task'].split(':')[1]];n+=1;tp+=y;wins+=v>0;net+=v
        next_i=max(i+5,i+2+max(z[2] for z in outcomes.values()))
    return dict(opportunities=opportunities,n=n,tp_rate=tp/n if n else None,win=wins/n if n else None,net=net/n if n else None,net_per_opportunity=net/max(1,len(group)))

def auto_promotion(candidate,incumbent=None):
    if candidate['n']<20 or candidate['net']<=0:return False
    if incumbent is None:return True
    return incumbent['n']>=20 and candidate['win']>=incumbent['win'] and candidate['net']>=incumbent['net'] and candidate['net_per_opportunity']>incumbent['net_per_opportunity']

def auto_window_rank(model,report):
    # The final test is not read here. A passing threshold outranks diagnostic-only candidates.
    r=next(q for q in report if q.get('window_chosen'))
    e=r['early'];return (model['threshold'] is not None,min(r['tp_rate'] or 0,e['tp_rate'] or 0) if model['threshold'] is not None else 0,min(r['net'] if r['net'] is not None else -1,e['net'] if e['net'] is not None else -1) if model['threshold'] is not None else 0,min(r['base_brier']-r['brier'],e['base_brier']-e['brier']))

def auto_worker(root):
    try:os.nice(10)
    except OSError:pass
    job=auto_read(root/'job.json');start,end=job['start'],job['end'];days=(end-start)//AUTO_DAY
    def status(phase,**kw):auto_write(root/'status.json',dict(job=job['id'],phase=phase,days=days,updated=now(),**kw))
    try:
        rows=[]
        for i,first in enumerate(range(start,end,AUTO_DAY)):
            date=dt.datetime.fromtimestamp(first/1000,dt.timezone.utc).date().isoformat();status('collecting',collected=i,date=date,models=0)
            rows.extend(auto_day(root,first,lambda n:status('collecting',collected=i,date=date,trades=n,models=0)))
        # One common timeline for all periods. Build one period at a time to bound memory.
        cp=root/f"{job['id']}-checkpoint.json";done=auto_read(cp,{});report_path=root/f"{job['id']}-report.json";report=auto_read(report_path,{})
        for period in AUTO_WINDOWS:
            groups,early_groups=auto_window_groups(rows,period)
            for task in ROI_TASKS:
                key=f'{period}d / {task}';status('training',collected=days,models=len(done),task=key,period=period)
                if key not in done:
                    details=[];model=auto_fit_task(rows,groups,task,details,early_groups,defer_test=True,recency=True)
                    report[key]=details;auto_write(report_path,report);done[key]=model;auto_write(cp,done)
            del groups,early_groups
        common,early=auto_window_groups(rows,AUTO_WINDOWS[0]);models=[];chosen_windows={}
        for task in ROI_TASKS:
            options=[(period,done[f'{period}d / {task}']) for period in AUTO_WINDOWS if done.get(f'{period}d / {task}') is not None]
            if not options:continue
            period,m=max(options,key=lambda v:auto_window_rank(v[1],report[f'{v[0]}d / {task}']));m=dict(m)
            te=auto_samples(rows,common[3],task,True);p=[pred545(m,x,r) for x,r in zip(te[0],te[3])];m['test']=auto_metrics(te,p,m['threshold'],m['base']);models.append(m);chosen_windows[task]=period
            r=next(q for q in report[f'{period}d / {task}'] if q.get('window_chosen'));r['chosen']=True;r['final_test']=m['test'];r['final_reason']=' / '.join(auto_reasons(m['test'],r['be'])) or '최종 테스트 통과'
        payload=dict(schema=ROI_SCHEMA,exchange='BYBIT',symbol='BTCUSDT',start=start,end=end,models=models)
        selected=[m for m in models if m['threshold'] is not None]
        val=auto_policy_score(rows,common[2],selected);test=auto_policy_score(rows,common[3],selected)
        incumbent=job.get('incumbent');old=None;test_start=end-6*AUTO_DAY;fresh=(not incumbent or incumbent['end']<=test_start) and job.get('prior_test_end',0)<=test_start
        if incumbent and fresh:old=auto_policy_score(rows,common[3],[m for m in incumbent['models'] if m['passed']])
        gate=bool(selected and all(roi_pass(m) for m in selected) and auto_promotion(val) and fresh and auto_promotion(test,old))
        comparison=dict(validation=val,test=test,incumbent=old,fresh=fresh,gate=gate,test_start=test_start,prior_test_end=job.get('prior_test_end',0),incumbent_id=job.get('incumbent_id',''),candidates=report,chosen_windows=chosen_windows,windows=list(AUTO_WINDOWS))
        auto_write(root/'result.json',dict(job=job['id'],payload=payload,comparison=comparison));status('ready',collected=days,models=AUTO_TOTAL,passed=sum(roi_pass(m) for m in models));return 0
    except Exception as e:
        restricted=isinstance(e,urllib.error.HTTPError) and e.code in (401,403,451)
        status('blocked' if restricted else 'error',error=f'{type(e).__name__}: {str(e)[:160]}');return 2

def auto_int(key,default,lo,hi):
    try:return max(lo,min(hi,int(os.getenv(key,str(default)))))
    except ValueError:return default

class Auto556:
    def __init__(self,c,folder):
        self.c=c;self.root=folder/'auto556';self.enabled=os.getenv('AUTO556','1')=='1';self.days=max(AUTO_WINDOWS);self.interval=auto_int('AUTO556_REPEAT_DAYS',1,0,365);self.proc=None;self.error=''
        c.db.execute('CREATE TABLE IF NOT EXISTS auto556_receipts(job TEXT PRIMARY KEY, at INTEGER, status TEXT, passed INTEGER,total INTEGER)');c.db.execute('CREATE TABLE IF NOT EXISTS auto562_holdouts(job TEXT PRIMARY KEY, end INTEGER)');c.db.commit()
    def state(self):
        try:
            job=auto_read(self.root/'job.json',{});s=auto_read(self.root/'status.json',{})
            if s.get('job')!=job.get('id'):s={}
            result=auto_read(self.root/'result.json',{})
            if result.get('job')==job.get('id') and 'comparison' in result:
                q=result['comparison'];s['competition']={k:v for k,v in q.items() if k!='candidates'};s['candidates']=q['candidates'];s['candidate_count']=sum(len(v) for v in q['candidates'].values())
            elif job.get('id'):
                report=auto_read(self.root/f"{job['id']}-report.json",{});s['candidates']=report;s['candidate_count']=sum(len(v) for v in report.values())
            r=self.c.db.execute('SELECT at,status,passed,total FROM auto556_receipts WHERE job=?',(job.get('id'),)).fetchone()
            if r:s.update(phase=r[1],passed=r[2],total=r[3],completed=r[0])
            return dict(s,enabled=self.enabled,configured_days=self.days,windows=list(AUTO_WINDOWS),total_tasks=AUTO_TOTAL,repeat_days=self.interval,failed_retry_days=1 if self.interval else 0,running=self.proc is not None and self.proc.returncode is None,supervisor_error=self.error)
        except Exception:return dict(enabled=self.enabled,phase='error',error='checkpoint state unavailable')
    def new_job(self,previous=None):
        end=previous['end'] if previous else (now()//AUTO_DAY-2)*AUTO_DAY;start=end-self.days*AUTO_DAY;ident=f'{AUTO_SCHEMA}-{start}-{end}'
        # Remove only this trainer's expired cache/checkpoints, never live data.
        cutoff=dt.datetime.fromtimestamp((end-367*AUTO_DAY)/1000,dt.timezone.utc).date().isoformat()
        for p in (self.root/'days').glob('????-??-??.json'):
            if p.stem<cutoff:p.unlink()
        for pattern in (f'{AUTO_SCHEMA}-*-checkpoint.json',f'{AUTO_SCHEMA}-*-report.json'):
            for p in self.root.glob(pattern):
                if p.name not in (f'{ident}-checkpoint.json',f'{ident}-report.json'):p.unlink()
        roi=self.c.roi554; incumbent=roi.bundle if roi.bundle and any(m['passed'] for m in roi.bundle['models']) else None
        prior=self.c.db.execute('SELECT max(end) FROM auto562_holdouts').fetchone()[0] or 0
        if previous and not previous['id'].startswith(AUTO_SCHEMA+'-'):
            # Previously inspected historical results are research evidence, not fresh promotion evidence.
            prior=max(prior,previous['end']);self.c.db.execute('INSERT OR IGNORE INTO auto562_holdouts VALUES(?,?)',(previous['id'],previous['end']));self.c.db.commit()
        job=dict(id=ident,start=start,end=end,created=now(),incumbent=incumbent,incumbent_id=roi.ident if incumbent else '',prior_test_end=prior);auto_write(self.root/'job.json',job);auto_write(self.root/'status.json',dict(job=ident,phase='queued',days=self.days,updated=now()));return job
    def finish(self,job,result):
        if result.get('job')!=job['id']:raise ValueError('job mismatch')
        p=result['payload'];
        if (p['start'],p['end'])!=(job['start'],job['end']):raise ValueError('result date mismatch')
        if self.c.db.execute('SELECT 1 FROM auto556_receipts WHERE job=?',(job['id'],)).fetchone():return
        count=sum(roi_pass(m) for m in p['models']);total=len(p['models']);status='no_pass'
        if total: self.c.roi554.install(p,now(),research=True)
        q=result.get('comparison',{});roi=self.c.roi554
        if q.get('fresh') and 'test_start' in q:self.c.db.execute('INSERT OR IGNORE INTO auto562_holdouts VALUES(?,?)',(job['id'],job['end']))
        if roi.bundle and any(m['passed'] for m in roi.bundle['models']) and roi.ident!=q.get('incumbent_id'):status='manual_kept'
        elif q.get('gate') and p['models']:
            res=roi.install(p,now());count=res['passed'];status='installed' if count else 'no_pass'
        elif count and not q.get('fresh',True):status='fresh_wait'
        elif count:status='challenger_kept'
        self.c.db.execute('INSERT INTO auto556_receipts VALUES(?,?,?,?,?)',(job['id'],now(),status,count,total))
        self.c.notify519.enqueue('auto556',f'AI 학습 기간 경쟁 완료 · 30/60/90/180일\n과거 검증 통과 {count}/{total}\n'+('모델 등록 · 실시간 검증 별도' if status=='installed' else '자동 교체 보류 · 기존 모델 유지')+'\n자동 주문 없음');self.c.db.commit()
    async def run(self):
        if not self.enabled:return
        try:
            await asyncio.sleep(15);self.root.mkdir(parents=True,exist_ok=True);(self.root/'days').mkdir(exist_ok=True)
            while True:
                try:
                    job=auto_read(self.root/'job.json') or self.new_job()
                    if not job['id'].startswith(AUTO_SCHEMA+'-'):job=self.new_job(job)
                    s=auto_read(self.root/'status.json',{});result=auto_read(self.root/'result.json',{})
                    r=self.c.db.execute('SELECT at,status FROM auto556_receipts WHERE job=?',(job['id'],)).fetchone()
                    if r:
                        # Failed candidates retry on a fresh daily archive, never rerun identical dates.
                        retry=1 if r[1] in ('no_pass','challenger_kept','fresh_wait') else self.interval
                        if self.interval and retry and now()-r[0]>=retry*AUTO_DAY and (now()//AUTO_DAY-2)*AUTO_DAY>job['end']:job=self.new_job();s={};result={}
                        else:await asyncio.sleep(60);continue
                    if result.get('job')==job['id']:self.finish(job,result);self.error='';continue
                    if s.get('job')==job['id'] and s.get('phase')=='blocked' and now()-s.get('updated',0)<AUTO_DAY:await asyncio.sleep(300);continue
                    if s.get('job')==job['id'] and s.get('phase')=='error' and now()-s.get('updated',0)<1800000:await asyncio.sleep(60);continue
                    self.proc=await asyncio.create_subprocess_exec(sys.executable,str(Path(__file__).resolve()),'--auto556-worker',str(self.root),stdout=asyncio.subprocess.DEVNULL,stderr=asyncio.subprocess.DEVNULL,env={k:v for k,v in os.environ.items() if k not in ('DASH_PASSWORD','WEBHOOK_TOKEN','TELEGRAM_BOT_TOKEN','TELEGRAM_CHAT_ID')})
                    code=await self.proc.wait();self.proc=None
                    if code and auto_read(self.root/'status.json',{}).get('phase') not in ('error','blocked'):auto_write(self.root/'status.json',dict(job=job['id'],phase='error',updated=now(),error=f'worker exit {code}'))
                    self.error=''
                except Exception as e:self.error=f'{type(e).__name__}: {str(e)[:120]}';await asyncio.sleep(60)
        finally:
            if self.proc and self.proc.returncode is None:
                self.proc.terminate()
                try:await asyncio.wait_for(self.proc.wait(),5)
                except asyncio.TimeoutError:self.proc.kill();await self.proc.wait()


class ExitRisk560:
    # Observational warning only. No orders or changes to existing TP/SL.
    def __init__(self,c):
        self.c=c;self.db=c.db;self.enabled=os.getenv('TELEGRAM_AI_EXIT_RISK','1')=='1'
        self.live={};self.error=''
        self.db.execute('''CREATE TABLE IF NOT EXISTS exit567_events(start INTEGER,level INTEGER,at INTEGER,price REAL,progress REAL,flow REAL,net REAL,reason TEXT,notification INTEGER,PRIMARY KEY(start,level))''')
        self.db.execute('''CREATE TABLE IF NOT EXISTS exit567_shadow(start INTEGER PRIMARY KEY,due INTEGER,status TEXT,price REAL,net REAL)''')
    def flow(self,t,due):
        s=bucket(t)-STEP
        if s<due:return None
        r=self.db.execute('SELECT buy,sell,volume,reason,o,c FROM bars WHERE start=?',(s,)).fetchone()
        if not r or set(r[3].split(','))-{'checks_passed','book_sparse'}:return None
        b,a,v,_,o,c=r
        if not all(math.isfinite(x) for x in (b,a,v,o,c)) or min(b,a)<0 or v<=0 or abs(b+a-v)>max(1e-5,v*.001) or b+a<=0 or min(o,c)<=0:return None
        return (b-a)/(b+a),c/o-1
    def scan(self,t):
        self.live={'status':'독립 모의 포지션 대기','at':t}
        rows=self.db.execute("SELECT start,side,due,entry,tp,sl,last_bar FROM independent567 WHERE status='open'").fetchall()
        if not rows:return
        px=self.c.live.get('price');ts=self.c.live.get('trade_ts',0)
        if not(self.c.connected and self.c.acks and 0<=t-self.c.last<30000 and 0<=t-ts<=5000 and ts>=self.c.start and px and math.isfinite(px) and px>0):
            self.live['status']='신선한 실시간 체결가 대기';return
        for a,side,due,e,tp,sl,last in rows:
            if last is None or last!=bucket(t)-STEP or not all(x and math.isfinite(x) and x>0 for x in (e,tp,sl)) or side not in (1,-1) or side*(e-sl)<=0 or side*(tp-e)<=0:continue
            progress=side*(e-px)/abs(e-sl);net=side*(px/e-1)-COST530
            f=self.flow(t,due);delta=f[0] if f else None
            adverse=bool(f and side*f[0]<=-.20 and side*f[1]<=-.0005)
            level=2 if progress>=.85 or (progress>=.65 and adverse) else 1 if progress>=.65 or (progress>=.35 and adverse) else 0
            reason=('손절 접근 + 반대 수급' if adverse and progress>=.35 else '손절 접근') if level else '기준 미충족'
            # Only prior confirmed, validated closes: no intrabar high/low ordering assumptions.
            peak=max([0.]+[side*(v[0]/e-1) for v in self.db.execute('SELECT b.c FROM bars b JOIN price553_confirmed p USING(start) WHERE b.start BETWEEN ? AND ?',(due,last)) if v[0] and math.isfinite(v[0])])
            move=side*(px/e-1)
            if adverse and peak>=.0015 and peak-move>=.001:
                reversal=2 if move<=.0005 else 1
                if reversal>level:level=reversal;reason='수익 되돌림 + 반대 수급'
            if side*(px-sl)<=0 or side*(px-tp)>=0:
                level=0;reason='TP/SL 기준가 도달 · 확정봉 평가 대기'
            self.live=dict(status=reason,at=t,start=a,side=side,price=px,entry=e,tp=tp,sl=sl,progress=progress,net=net,flow=delta,level=level)
            if not level:continue
            # Monotone escalation, at most one warning per level across restarts.
            if self.db.execute('SELECT 1 FROM exit567_events WHERE start=? AND level>=?',(a,level)).fetchone():continue
            with self.db:
                notification=None
                fusion=self.db.execute("SELECT status FROM fusion892 WHERE engine='independent' AND start=? AND side=?",(a,side)).fetchone()
                if self.enabled and self.c.independent567.enabled and (not fusion or fusion[0] in ('research_agree','verified_agree')):
                    notification=self.c.notify519.enqueue('exit560',f'⚠️ AI 독립 · {"위험" if level==2 else "주의"}\nBTCUSDT {"LONG" if side==1 else "SHORT"}\n\n현재가 {px:,.2f}\n모의 진입가 {e:,.2f}\n기존 손절가 {sl:,.2f}\n손절 접근도 {max(0,progress)*100:.0f}%\n50배 추정 순ROI {net*5000:+.2f}%\n{reason}\n'+(f'최근 확정봉 체결 불균형 {delta*100:+.1f}%\n' if delta is not None else '')+'규칙 기반 경고 · 손절 확률 아님\n연구용 모의매매 · TP/SL 유지 · 자동 주문 없음')
                self.db.execute('INSERT INTO exit567_events VALUES(?,?,?,?,?,?,?,?,?)',(a,level,t,px,progress,delta,net,reason,notification))
                if level==2:self.db.execute("INSERT OR IGNORE INTO exit567_shadow VALUES(?,?,'waiting',NULL,NULL)",(a,bucket(t)+STEP))
    def settle(self,s):
        # Called BEFORE independent567 settles this confirmed bar. The shadow exit is at next full bar open.
        for a,due,side,e,last,base_status in self.db.execute("SELECT x.start,x.due,i.side,i.entry,i.last_bar,i.status FROM exit567_shadow x JOIN independent567 i ON i.start=x.start WHERE x.status='waiting' AND x.due<=?",(s,)).fetchall():
            bar=price_bar(self.db,s)
            if base_status!='open':status='closed_before';px=net=None
            elif s!=due or last!=s-STEP or not bar or not bar[4] or not e:status='gap';px=net=None
            else:status='settled';px=bar[0];net=side*(px/e-1)-COST530
            self.db.execute('UPDATE exit567_shadow SET status=?,price=?,net=? WHERE start=?',(status,px,net,a))
    async def run(self):
        while True:
            try:self.scan(now());self.error=''
            except Exception as e:self.error=type(e).__name__
            await asyncio.sleep(2)
    def state(self):
        n,shadow,base,better=self.db.execute("SELECT count(*),avg(x.net),avg(i.net),avg(x.net>i.net) FROM exit567_shadow x JOIN independent567 i ON i.start=x.start WHERE x.status='settled' AND i.net IS NOT NULL").fetchone()
        return dict(enabled=self.enabled and self.c.independent567.enabled,live=self.live,error=self.error,counts=dict(self.db.execute('SELECT level,count(*) FROM exit567_events GROUP BY level')),comparison=dict(n=n,shadow=shadow,base=base,better=better),shadow_status=dict(self.db.execute('SELECT status,count(*) FROM exit567_shadow GROUP BY status')),recent=self.db.execute('SELECT e.start,e.level,e.at,e.reason,e.net,n.status FROM exit567_events e LEFT JOIN notify519 n ON n.id=e.notification ORDER BY e.at DESC LIMIT 10').fetchall())

class APlan561:
    """A-only prospective TP/SL plan. Never changes Pine, existing paper trades or orders."""
    policies={'original':None, **ROI_POLICIES}
    def __init__(self,c):
        self.c=c; self.db=c.db; self.enabled=os.getenv('TELEGRAM_A_PLAN','1')=='1'; self.error=''
        self.db.executescript('''CREATE TABLE IF NOT EXISTS a567_plans(close INTEGER,side INTEGER,at INTEGER,ref REAL,original_tp REAL,original_sl REAL,status TEXT,reason TEXT,decided INTEGER,due INTEGER,price REAL,policy TEXT,detail TEXT,notification INTEGER,cohort INTEGER,PRIMARY KEY(close,side));
CREATE TABLE IF NOT EXISTS a567_trades(close INTEGER,side INTEGER,policy TEXT,tr REAL,sr REAL,entry REAL,last_bar INTEGER,status TEXT,net REAL,PRIMARY KEY(close,side,policy));
CREATE INDEX IF NOT EXISTS a567_active ON a567_trades(status);''')
    def receive(self,raw,t):
        m=A547.fullmatch(raw)
        if not m:return
        self.db.execute("INSERT OR IGNORE INTO a567_plans(close,side,at,ref,original_tp,original_sl,status,reason,detail) VALUES(?,?,?,?,?,?,'pending','확정봉 대기','{}')",(bucket(t),1 if m[2]=='롱' else -1,t,float(m[5]),float(m[6])/100,float(m[7])/100))
    def context(self,s,t,side):
        # Use only the signal's confirmed candle and contiguous older candles. Never substitute a newer candle.
        prices=[]
        for k in range(s,s-12*STEP,-STEP):
            r=price_bar(self.db,k)
            if not r or not r[4]:break
            prices.append(r[:4])
        if not prices:return None
        prices.reverse(); cp=prices[-1][3]
        ranges=[max(b[1]-b[2],abs(b[1]-a[3]),abs(b[2]-a[3])) for a,b in zip(prices,prices[1:])]
        atr=(sum(ranges)/len(ranges) if ranges else prices[-1][1]-prices[-1][2])/cp
        rows=self.db.execute('SELECT b.start,b.o,b.h,b.l,b.c,b.volume,b.buy,b.sell,f.large_buy,f.large_sell,b.reason FROM bars b JOIN flow510_bars f USING(start) WHERE b.start BETWEEN ? AND ? ORDER BY b.start',(s-11*STEP,s)).fetchall()
        flow=[]
        for i,r in enumerate(reversed(rows)):
            k,o,h,l,cl,v,buy,sell,lb,ls,reason=r
            if k!=s-i*STEP or not set(reason.split(','))<={'checks_passed','book_sparse'}:break
            if not valid_ohlc(o,h,l,cl) or not all(x is not None and math.isfinite(x) for x in (v,buy,sell,lb,ls)) or v<=0 or min(buy,sell,lb,ls)<0 or abs(buy+sell-v)>max(1e-5,v*.001) or lb>buy+1e-5 or ls>sell+1e-5:break
            flow.append((*r[:-1],1))
        flow.reverse(); n=len(flow); f=features545(flow) if n==12 else None
        vol=dv=whale=flow12=flow36=ret=None
        if n>=4:
            vol=sum(r[5] for r in flow[-4:]); dv=sum(r[6]-r[7] for r in flow[-4:]); whale=sum(r[8]-r[9] for r in flow[-4:])/vol
            flow12=dv/vol;ret=flow[-1][4]/flow[-4][1]-1
        if f is not None:flow36=sum(r[6]-r[7] for r in flow)/sum(r[5] for r in flow)
        d=self.c.depth519.live; book=None; wall=None; oi=None; funding=None; oi_change=None
        if d and 0<=t-d.get('ts',-1)<=10000 and min(d.get('bid_levels',0),d.get('ask_levels',0))>=50:
            v=d.get('imb20'); book=v if isinstance(v,(int,float)) and math.isfinite(v) and abs(v)<=1 else None
            px=self.c.live.get('price'); w=d.get('ask_wall' if side==1 else 'bid_wall'); qty=d.get('ask_wall_qty' if side==1 else 'bid_wall_qty'); total=d.get('ask50' if side==1 else 'bid50')
            if all(isinstance(x,(int,float)) and math.isfinite(x) and x>0 for x in (px,w,qty,total)) and side*(w/px-1)>0 and qty/total>=.20:wall=side*(w/px-1)
        ticker=self.c.depth519.ticker
        if 0<=t-self.c.depth519.ticker_ts<=10000:
            v=ticker.get('openInterest'); oi=v if isinstance(v,(int,float)) and math.isfinite(v) and v>0 else None
            v=ticker.get('fundingRate'); funding=v if isinstance(v,(int,float)) and math.isfinite(v) else None
        old=self.db.execute('SELECT oi FROM depth519_bars WHERE start=? AND usable=1',(s-4*STEP,)).fetchone()
        if oi is not None and old and old[0] and math.isfinite(old[0]) and old[0]>0:oi_change=oi/old[0]-1
        # Missing measurements are None, not neutral zeros. Score only actually observed evidence.
        score=0
        for value,limit in ((flow12,.05),(flow36,.05),(whale,.02),(book,.15)):
            if value is not None:score+=1 if side*value>=limit else -1 if side*value<=-limit else 0
        if oi_change is not None and oi_change>=.002 and ret is not None and dv is not None:
            score+=1 if side*ret>0 and side*dv>0 else -1 if side*ret<0 and side*dv<0 else 0
        if funding is not None and side*funding>=.0005:score-=1
        if ret is not None and dv is not None and side*ret>0 and side*dv<0:score-=1
        tier='flow36' if f is not None else 'flow12' if n>=4 else 'price'
        return dict(tier=tier,price_bars=len(prices),flow_bars=n,atr_kind='ATR' if ranges else '단일 봉 범위',atr_bars=len(ranges),flow12=flow12,cvd12=dv,flow36=flow36,whale=whale,atr=atr,regime=f[1] if f else None,book=book,wall=wall,oi=oi,oi_change=oi_change,funding=funding,score=score,close_price=cp)
    def choose(self,s,side,ctx):
        # A-specific outcome model is not yet trained: reuse historical market models, explicitly labeled transfer.
        # Risk/flow overlays only restrict candidates, never invent calibrated probability.
        allowed=set(ROI_POLICIES)
        trend=self.c.trend565.context(s+STEP,side,ctx);ctx['trend565']=trend
        if not trend['allowed']:return None,'상위 강한 추세 역방향 · 반전 미확인',None,None
        if trend['full'] and trend['strategy']!='trend':allowed-={'roi15_sl25','roi20_sl30'}
        if ctx.get('tier')!='flow36' or ctx['score']<2:allowed-={'roi15_sl25','roi20_sl30'}
        if ctx['atr']>.002:allowed.discard('roi10_sl15')
        if ctx['wall'] is not None:
            # Visible orderbook walls are short-lived; only restrict extended targets.
            if ctx['wall']<.00295:allowed-={'roi15_sl25','roi20_sl30'}
        # Do not interpret opposing measured flow as missing flow. A original is still delivered.
        if ctx.get('tier')=='flow12' and side*ctx['flow12']<=-.10 and ctx['score']<=-2:
            return None,'12분 수급 강한 역방향 · 임시 TP/SL 보류',None,None
        candidates=[]; roi=self.c.roi554
        for m,p in (roi.predict(s) if ctx.get('tier')=='flow36' else []):
            if not m['task'].startswith('LONG:' if side==1 else 'SHORT:'):continue
            k=m['task'].split(':')[1];tr,sr=ROI_POLICIES[k]
            if k not in allowed or not m['passed'] or not math.isfinite(p) or p<m['threshold'] or p<=(sr+ROI_COST)/(tr+sr):continue
            n,delta=self.db.execute("SELECT count(*),avg((p-y)*(p-y)-(base-y)*(base-y)) FROM (SELECT p,y,base FROM roi554_audit WHERE model=? AND task=? AND status='settled' ORDER BY start DESC LIMIT 50)",(roi.ident,m['task'])).fetchone()
            if n>=50 and delta>=0:continue
            candidates.append((k,p,m['name'],p*tr-(1-p)*sr-ROI_COST))
        if candidates:
            k,p,name,_=max(candidates,key=lambda x:(x[1],x[3]));ctx['tier']='model';return k,'과거 검증 시장 모델 · A 전용 검증 전',p,name
        return None,'검증된 TP 확률/기대수익 조건 미충족 · 진입 보류',None,None
    def finish(self,close,side,t,status,reason,ctx=None,px=None,k=None,p=None,model=None):
        r=self.db.execute('SELECT at,ref,original_tp,original_sl FROM a567_plans WHERE close=? AND side=? AND status=\'pending\'',(close,side)).fetchone()
        if not r:return
        at,ref,ot,os_=r; detail=dict(ctx or {},p=p,model=model); due=bucket(t)+STEP if k else None
        # Independent evaluation cohort: reserve the full 120-bar window even if TP/SL closes early.
        cohort=int(bool(k) and not self.db.execute('SELECT 1 FROM a567_plans WHERE cohort=1 AND due>?',(due-ROI_H*STEP,)).fetchone()) if k else 0
        nid=None
        if self.enabled:
            head=f'{"🟢 LONG" if side==1 else "🔴 SHORT"} · A AI TP/SL\nBTCUSDT · 50배\n\n'
            if k:
                tr,sr=ROI_POLICIES[k]
                fmt=lambda v,m=100,d=1: '미확보' if v is None else f'{v*m:+.{d}f}%'
                cvd='미확보' if ctx['cvd12'] is None else f"{ctx['cvd12']:+.2f} BTC"
                text=head+f'분석 기준가  {px:,.2f}\n익절가  {px*(1+side*tr):,.2f} ({(tr-ROI_COST)*5000:+.2f}%)\n손절가  {px*(1-side*sr):,.2f} ({(-sr-ROI_COST)*5000:+.2f}%)\n가격 TP {tr*100:.3f}% / SL {sr*100:.3f}%\n\n'
                text+=f"{reason}\n가격봉 {ctx['price_bars']}/12 · 정상 수급봉 {ctx['flow_bars']}/12\n12분 CVD {cvd} · 수급 {fmt(ctx['flow12'])}\n36분 수급 {fmt(ctx['flow36'])} · 대량체결 {fmt(ctx['whale'])}\n{ctx['atr_kind']} {ctx['atr']*100:.3f}% · 호가 {fmt(ctx['book'])}\nOI 변화 {fmt(ctx['oi_change'],100,2)}\n"
                text+=(f'TP 선도달 추정 {p*100:.1f}% · {model}\n' if p is not None else '익절 확률 미산출\n')+'\n비용 차감 예상 순ROI · 다음 전체 봉 모의 평가\n자동 주문 없음'
            else:text=head+f'자동 TP/SL 보류\n{reason}\nA 원본 가격 TP {ot*100:.3f}% / SL {os_*100:.3f}%\n원본 참고용 · AI 검증 아님 · 자동 주문 없음'
            trend=(ctx or {}).get('trend565')
            if trend:text+='\n상위 추세 · '+trend['label']
            nid=self.c.notify519.enqueue('a567_plan',text)
        self.db.execute('UPDATE a567_plans SET status=?,reason=?,decided=?,due=?,price=?,policy=?,detail=?,notification=?,cohort=? WHERE close=? AND side=?',(status,reason,t,due,px,k,json.dumps(detail,ensure_ascii=False,allow_nan=False),nid,cohort,close,side))
        if k:
            self.db.executemany("INSERT INTO a567_trades(close,side,policy,tr,sr,status) VALUES(?,?,?,?,?,'waiting')",[(close,side,j,*(v if v is not None else (ot,os_))) for j,v in self.policies.items()])
    def process(self,t):
        c=self.c
        for close,side,at,ref in self.db.execute("SELECT close,side,at,ref FROM a567_plans WHERE status='pending' ORDER BY close,side").fetchall():
            def pending(reason,ctx=None):
                self.db.execute("UPDATE a567_plans SET reason=?,detail=? WHERE close=? AND side=? AND status='pending'",(reason,json.dumps(ctx or {},ensure_ascii=False,allow_nan=False),close,side))
            if at-close>60000:self.finish(close,side,t,'held','A 신호 수신 지연 · 분석 보류');continue
            if t>=close+90000:
                prev=self.db.execute('SELECT reason,detail FROM a567_plans WHERE close=? AND side=?',(close,side)).fetchone()
                self.finish(close,side,t,'held','분석 시간 초과 · '+prev[0],json.loads(prev[1] or '{}'));continue
            if t<close+15000:continue
            if not (c.connected and c.acks and 0<=t-c.last<30000):pending('실시간 연결 대기');continue
            px=c.live.get('price');ts=c.live.get('trade_ts',0)
            if not isinstance(px,(int,float)) or not math.isfinite(px) or px<=0 or not 0<=t-ts<15000:pending('최신 체결가 대기');continue
            ctx=self.context(close-STEP,t,side)
            if ctx is None:pending('신호 확정 가격봉 대기');continue
            if abs(ctx['close_price']/ref-1)>.0005 or abs(px/ref-1)>.001:self.finish(close,side,t,'held','A 신호가 불일치 또는 현재가 이탈',ctx);continue
            # Full flow can answer immediately; partial input gets a short grace period, then a single provisional plan.
            if ctx['tier']!='flow36' and t<close+30000:pending('추가 수급 대기 · 가격 기반 분석 가능',ctx);continue
            k,reason,p,model=self.choose(close-STEP,side,ctx)
            self.finish(close,side,t,'planned' if k else 'held',reason,ctx,px,k,p,model)
    def safe(self,fn,*args):
        self.db.execute('SAVEPOINT a567_work')
        try:fn(*args);self.db.execute('RELEASE a567_work');self.error=''
        except Exception as e:self.db.execute('ROLLBACK TO a567_work');self.db.execute('RELEASE a567_work');self.error=type(e).__name__
    async def run(self):
        while True:
            self.safe(self.process,now());self.db.commit();await asyncio.sleep(2)
    def settle(self,s):
        bar=price_bar(self.db,s)
        if not bar:return
        o,h,l,c,ok=bar
        for close,side,k,tr,sr,e,last,status,due,chosen in self.db.execute("SELECT a.close,a.side,a.policy,a.tr,a.sr,a.entry,a.last_bar,a.status,p.due,p.policy FROM a567_trades a JOIN a567_plans p USING(close,side) WHERE a.status IN ('waiting','open') AND p.due<=?",(s,)).fetchall():
            if last is not None and s<=last:continue
            net=None
            if not ok or s!=(due if last is None else last+STEP):status='gap'
            else:
                if status=='waiting':e=o;status='open'
                tp=e*(1+side*tr);sl=e*(1-side*sr)
                if (l<=sl if side==1 else h>=sl):status='SL';px=min(o,sl) if side==1 else max(o,sl)
                elif (h>=tp if side==1 else l<=tp):status='TP';px=tp
                elif s>=due+(ROI_H-1)*STEP:status='timeout';px=c
                if status!='open':net=side*(px/e-1)-ROI_COST
            self.db.execute('UPDATE a567_trades SET entry=?,last_bar=?,status=?,net=? WHERE close=? AND side=? AND policy=?',(e,s,status,net,close,side,k))
            if k==chosen and status!='open' and self.enabled:
                self.c.notify519.enqueue('a567_result',f'A AI · 모의 종료 {status}\nBTCUSDT {"LONG" if side==1 else "SHORT"}\n'+(f'50배 순ROI {net*5000:+.2f}%' if net is not None else '가격 공백 · 평가 제외')+'\n자동 주문 없음')
    def state(self):
        q=self.db.execute('SELECT close,side,at,ref,status,reason,decided,due,price,policy,detail,notification FROM a567_plans ORDER BY at DESC LIMIT 1').fetchone()
        latest=dict(zip(('close','side','at','ref','status','reason','decided','due','price','policy','detail','notification'),q)) if q else None
        if latest:
            latest['detail']=json.loads(latest['detail']); k=latest['policy']
            delivery=self.db.execute('SELECT status FROM notify519 WHERE id=?',(latest['notification'],)).fetchone();latest['delivery']=delivery[0] if delivery else None
            if k:
                tr,sr=ROI_POLICIES[k];latest.update(tp=latest['price']*(1+latest['side']*tr),sl=latest['price']*(1-latest['side']*sr),tp_roi=(tr-ROI_COST)*50,sl_roi=(-sr-ROI_COST)*50)
        paired=self.db.execute('''SELECT count(*),avg(a.net>0),avg(b.net>0),avg(a.net),avg(b.net) FROM a567_plans p JOIN a567_trades a ON a.close=p.close AND a.side=p.side AND a.policy=p.policy JOIN a567_trades b ON b.close=p.close AND b.side=p.side AND b.policy='original' WHERE p.cohort=1 AND a.net IS NOT NULL AND b.net IS NOT NULL''').fetchone()
        return dict(enabled=self.enabled,error=self.error,latest=latest,counts=dict(self.db.execute('SELECT status,count(*) FROM a567_plans GROUP BY status')),comparison=dict(zip(('n','ai_win','original_win','ai_net','original_net'),paired)))

# V5.65: separate confirmed multi-timeframe price context and prospective comparison.
TREND_TFS=(3,5,15,60,240)
CHART_TFS=(1,3,5,15,60,240)
TOPICS.append(f'kline.1.{SYMBOL}')

def ema565(values,n):
    a=2/(n+1); out=[values[0]]
    for v in values[1:]:out.append(out[-1]+a*(v-out[-1]))
    return out

def adx565(rows,n=14):
    tr=[];plus=[];minus=[]
    for a,b in zip(rows,rows[1:]):
        up=b[2]-a[2];dn=a[3]-b[3]
        tr.append(max(b[2]-b[3],abs(b[2]-a[4]),abs(b[3]-a[4])))
        plus.append(up if up>max(dn,0) else 0.);minus.append(dn if dn>max(up,0) else 0.)
    if len(tr)<2*n:return None
    ts,ps,ms=map(lambda x:sum(x[:n]),(tr,plus,minus));dx=[]
    for i in range(n-1,len(tr)):
        if i>=n:ts=ts-ts/n+tr[i];ps=ps-ps/n+plus[i];ms=ms-ms/n+minus[i]
        dx.append(100*abs(ps-ms)/(ps+ms) if ts>0 and ps+ms>0 else 0.)
    v=sum(dx[:n])/n
    for d in dx[n:]:v=(v*(n-1)+d)/n
    return v

def trend_features565(rows):
    if len(rows)<220:return None
    closes=[r[4] for r in rows];p=closes[-1];e20,e50,e200=[ema565(closes,n) for n in (20,50,200)]
    slope=e50[-1]/e50[-6]-1;adx=adx565(rows)
    direction=1 if e20[-1]>e50[-1]>e200[-1] and slope>0 else -1 if e20[-1]<e50[-1]<e200[-1] and slope<0 else 0
    highs=[];lows=[]
    # Pivots must already be confirmed BEFORE the last candle. Strict highs/lows avoid ties.
    for i in range(max(2,len(rows)-80),len(rows)-3):
        r=rows[i];neighbors=rows[i-2:i]+rows[i+1:i+3]
        if all(r[2]>x[2] for x in neighbors):highs.append(r[2])
        if all(r[3]<x[3] for x in neighbors):lows.append(r[3])
    structure=0
    if len(highs)>=2 and len(lows)>=2:
        structure=1 if highs[-1]>highs[-2] and lows[-1]>lows[-2] else -1 if highs[-1]<highs[-2] and lows[-1]<lows[-2] else 0
    bos=1 if highs and closes[-2]<=highs[-1]<p else -1 if lows and closes[-2]>=lows[-1]>p else 0
    choch=bos if bos and structure==-bos else 0
    vr=rows[-20:];vol=sum(r[5] for r in vr);vwap=sum(r[6] for r in vr)/vol if vol>0 else None
    oldvol=sum(r[5] for r in rows[-21:-1])/20
    return dict(close_at=rows[-1][0],direction=direction,adx=adx,ema20=e20[-1],ema50=e50[-1],ema200=e200[-1],slope=slope,structure=structure,bos=bos,choch=choch,vwap_gap=p/vwap-1 if vwap and vwap>0 else None,volume_ratio=rows[-1][5]/oldvol if oldvol>0 else None,ret=p/closes[-5]-1,ema_turn=1 if p>e20[-1] and closes[-2]<=e20[-2] else -1 if p<e20[-1] and closes[-2]>=e20[-2] else 0)

class Trend565:
    def __init__(self,c):
        self.c=c;self.db=c.db;self.errors={};self.attempt={};self.rest_block_until=0;self.live_candles={}
        self.db.executescript('''CREATE TABLE IF NOT EXISTS trend565_bars(tf INTEGER,start INTEGER,o REAL,h REAL,l REAL,c REAL,v REAL,turnover REAL,PRIMARY KEY(tf,start));
CREATE TABLE IF NOT EXISTS trend567_shadow(start INTEGER PRIMARY KEY,side INTEGER,policy TEXT,allowed INTEGER,strategy TEXT,detail TEXT,due INTEGER,entry REAL,last_bar INTEGER,status TEXT,net REAL);''')
    def ingest(self,tf,payload,t):
        if tf not in CHART_TFS or payload.get('retCode')!=0:raise ValueError('REST trend response')
        r=payload['result'];step=tf*60000
        if r.get('symbol')!=SYMBOL or r.get('category')!='linear':raise ValueError('trend market mismatch')
        seen=set();out=[]
        for k in r['list']:
            a=int(k[0]);o,h,l,c,v,q=map(float,k[1:7])
            if a%step or a+step+5000>t:continue
            if a in seen or not valid_ohlc(o,h,l,c) or not all(math.isfinite(x) and x>=0 for x in (v,q)) or (v>0 and not l*.999<=q/v<=h*1.001):raise ValueError('invalid trend candle')
            seen.add(a);out.append((tf,a,o,h,l,c,v,q))
        if not out:raise ValueError('no closed trend candles')
        self.db.executemany('INSERT OR REPLACE INTO trend565_bars VALUES(?,?,?,?,?,?,?,?)',out)
        self.db.execute('DELETE FROM trend565_bars WHERE tf=? AND start<?',(tf,max(seen)-400*step));self.db.commit()
    def websocket(self,tf,k,t):
        try:
            a=int(k['start']);step=tf*60000
            o,h,l,c,v,q=map(float,(k['open'],k['high'],k['low'],k['close'],k['volume'],k['turnover']))
            if a%step or a>t+5000 or (k.get('confirm') is True and a+step>t+5000) or not valid_ohlc(o,h,l,c) or not all(math.isfinite(x) and x>=0 for x in (v,q)) or (v>0 and not l*.999<=q/v<=h*1.001):return
            if k.get('confirm') is not True:
                if a==t//step*step:self.live_candles[tf]=[a,o,h,l,c,v,False]
                return
            if self.live_candles.get(tf,[a+step])[0]<=a:self.live_candles.pop(tf,None)
            self.db.execute('INSERT OR REPLACE INTO trend565_bars VALUES(?,?,?,?,?,?,?,?)',(tf,a,o,h,l,c,v,q))
            self.db.execute('DELETE FROM trend565_bars WHERE tf=? AND start<?',(tf,a-400*step))
            self.db.commit()
        except (KeyError,ValueError,TypeError,OverflowError):return
    def aggregate(self,tf,t):
        if tf==1:return
        step=tf*60000;last=(t-5000)//step*step-step
        for base in (1,3,5,15,60):
            if base>=tf or tf%base:continue
            bs=base*60000
            rows=self.db.execute('SELECT start,o,h,l,c,v,turnover FROM trend565_bars WHERE tf=? AND start>=? AND start<? ORDER BY start',(base,last-349*step,last+step)).fetchall()
            groups={}
            for row in rows:groups.setdefault(row[0]//step*step,[]).append(row)
            out=[]
            for a,g in groups.items():
                if len(g)!=tf//base or any(row[0]!=a+i*bs for i,row in enumerate(g)):continue
                out.append((tf,a,g[0][1],max(x[2] for x in g),min(x[3] for x in g),g[-1][4],sum(x[5] for x in g),sum(x[6] for x in g)))
            self.db.executemany('INSERT OR IGNORE INTO trend565_bars VALUES(?,?,?,?,?,?,?,?)',out)
        self.db.commit()
    def diagnostics610(self,t):
        out={}
        for tf in CHART_TFS:
            step=tf*60000;last=(t-5000)//step*step-step
            rows=self.db.execute('SELECT start FROM trend565_bars WHERE tf=? AND start<=? ORDER BY start DESC LIMIT 350',(tf,last)).fetchall()
            n=0
            for (a,) in rows:
                if a!=last-n*step:break
                n+=1
            out[str(tf)]=dict(contiguous=n,total=len(rows),required=220,last=rows[0][0] if rows else None,error=self.errors.get(str(tf),'') or (self.errors.get('REST','') if t<self.rest_block_until else ''),next_rest=max(self.rest_block_until,self.attempt.get(tf,0)+60000))
        return out
    def chart610(self,t):
        out={}
        for tf in CHART_TFS:
            step=tf*60000;cut=t//step*step
            rows=self.db.execute('SELECT start,o,h,l,c,v FROM trend565_bars WHERE tf=? AND start<? ORDER BY start DESC LIMIT 350',(tf,cut)).fetchall()
            data={r[0]:[*r,True] for r in rows}
            if tf==3:
                for r in self.db.execute('SELECT b.start,b.o,b.h,b.l,b.c,b.volume FROM bars b WHERE b.start<? AND (b.usable=1 OR EXISTS (SELECT 1 FROM price553_confirmed p WHERE p.start=b.start)) ORDER BY b.start DESC LIMIT 350',(cut,)):
                    if valid_ohlc(*r[1:5]):data.setdefault(r[0],[*r,True])
            live=self.live_candles.get(tf)
            if self.c.connected and self.c.acks and 0<=t-self.c.last<30000 and live and live[0]==cut:data[cut]=live
            out[str(tf)]=sorted(data.values(),key=lambda r:r[0])[-350:]
        return out
    def frame(self,tf,cut):
        step=tf*60000;last=cut//step*step-step
        rows=self.db.execute('SELECT start,o,h,l,c,v,turnover FROM trend565_bars WHERE tf=? AND start<=? ORDER BY start DESC LIMIT 350',(tf,last)).fetchall()
        valid=[]
        for i,r in enumerate(rows):
            if r[0]!=last-i*step:break
            valid.append(r)
        f=trend_features565(valid[::-1]);
        if f:f['close_at']+=step
        return f
    def context(self,cut,side=0,flow=None):
        frames={str(tf):self.frame(tf,cut) for tf in TREND_TFS};a,b,m=map(frames.get,('240','60','15'));base=0;strong=False
        if a and b and a['direction']==b['direction']!=0:
            base=a['direction'];strong=max(a['adx'],b['adx'])>=25
        elif b and m and b['direction']==m['direction']!=0:base=b['direction']
        available=sum(v is not None for v in frames.values());full=bool(a and b and m);flow=flow or {}
        fast=[f for f in (frames['5'],frames['3']) if f]
        f12=flow.get('flow12');f36=flow.get('flow36');whale=flow.get('whale');oi=flow.get('oi_change')
        aligned=bool(side and f12 is not None and side*f12>=.05 and (f36 is None or side*f36>=-.05))
        # A reversal requires confirmed price structure plus observed flow. EMA turn alone is insufficient.
        reversal=bool(side and aligned and m and any(f['choch']==side or f['bos']==side for f in fast) and (m['direction']==side or m['bos']==side or m['choch']==side or m['ema_turn']==side))
        divergence=bool(f12 is not None and frames['3'] and f12*frames['3']['ret']<0)
        if not full:strategy='unknown';label='상위 추세 데이터 대기'
        elif not side:strategy='market';label=('강한 ' if strong else '')+('상승' if base>0 else '하락' if base<0 else '혼조/횡보')
        elif base==side:strategy='trend';label='추세 추종'
        elif reversal:strategy='reversal';label='구조·수급 반전 후보'
        elif base==-side:strategy='counter';label='상위 추세 역방향'
        else:strategy='range';label='횡보/혼조 · 반전 미확인'
        allowed=not(full and strong and side and base==-side and not reversal)
        return dict(frames=frames,available=available,full=full,base=base,strong=strong,strategy=strategy,label=label,allowed=allowed,reversal=reversal,flow12=f12,flow36=f36,whale=whale,oi_change=oi,divergence=divergence)
    def observe(self,s,side,policy,due,ctx):
        # Non-overlapping shadow sample; includes blocked candidates, no actual order.
        if self.db.execute("SELECT 1 FROM trend567_shadow WHERE status IN ('waiting','open')").fetchone():return
        self.db.execute("INSERT OR IGNORE INTO trend567_shadow(start,side,policy,allowed,strategy,detail,due,status) VALUES(?,?,?,?,?,?,?,'waiting')",(s,side,policy,int(ctx['allowed']),ctx['strategy'],json.dumps(ctx,ensure_ascii=False,allow_nan=False),due))
    def settle(self,s,bar):
        o,h,l,c,ok=bar
        for a,side,k,due,e,last,status in self.db.execute("SELECT start,side,policy,due,entry,last_bar,status FROM trend567_shadow WHERE status IN ('waiting','open') AND due<=?",(s,)).fetchall():
            if last is not None and s<=last:continue
            net=None
            if not ok or s!=(due if last is None else last+STEP):status='gap'
            else:
                if status=='waiting':e=o;status='open'
                tr,sr=ROI_POLICIES[k];tp=e*(1+side*tr);sl=e*(1-side*sr)
                if (l<=sl if side==1 else h>=sl):status='SL';px=min(o,sl) if side==1 else max(o,sl)
                elif (h>=tp if side==1 else l<=tp):status='TP';px=tp
                elif s>=due+(ROI_H-1)*STEP:status='timeout';px=c
                if status!='open':net=side*(px/e-1)-ROI_COST
            self.db.execute('UPDATE trend567_shadow SET entry=?,last_bar=?,status=?,net=? WHERE start=?',(e,s,status,net,a))
    def state(self,t):
        ctx=self.context(t-5000)
        q=self.db.execute('SELECT count(net),avg(net>0),avg(net) FROM trend567_shadow WHERE strategy!=\'unknown\'').fetchone()
        r=self.db.execute('SELECT count(net),avg(net>0),avg(net) FROM trend567_shadow WHERE allowed=1 AND strategy!=\'unknown\'').fetchone()
        return dict(context=ctx,errors=self.errors,baseline=q,filtered=r,strategies=self.db.execute('SELECT strategy,count(net),avg(net>0),avg(net) FROM trend567_shadow GROUP BY strategy').fetchall(),last=self.db.execute('SELECT start,strategy,allowed FROM trend567_shadow ORDER BY start DESC LIMIT 1').fetchone())
    async def run(self):
        async with ClientSession(timeout=ClientTimeout(total=12)) as session:
            while True:
                for tf in CHART_TFS:
                    t=now();step=tf*60000;last=(t-5000)//step*step-step
                    n,m=self.db.execute('SELECT count(*),max(start) FROM trend565_bars WHERE tf=?',(tf,)).fetchone()
                    if n>=220 and m==last and not self.errors.get(str(tf)) and self.db.execute('SELECT count(*) FROM trend565_bars WHERE tf=? AND start BETWEEN ? AND ?',(tf,last-219*step,last)).fetchone()[0]==220:continue
                    if t-self.attempt.get(tf,0)<60000:continue
                    self.aggregate(tf,t)
                    if t<self.rest_block_until:continue
                    self.attempt[tf]=t
                    try:
                        async with session.get(REST_KLINE,params=dict(category='linear',symbol=SYMBOL,interval=str(tf),end=last+step-1,limit=350)) as resp:
                            resp.raise_for_status();payload=await resp.json()
                        self.ingest(tf,payload,now());self.errors.pop(str(tf),None);self.errors.pop('REST',None)
                    except asyncio.CancelledError:raise
                    except Exception as e:
                        if getattr(e,'status',None)==403:
                            self.rest_block_until=now()+3600000
                            self.errors['REST']='403 접근 제한 · 1시간 요청 중지 · WebSocket 확정봉 수집 중'
                            continue
                        if getattr(e,'status',None)==429:
                            self.rest_block_until=now()+60000;self.errors['REST']='429 요청 한도 · 60초 후 재시도'
                        self.errors[str(tf)]=type(e).__name__+': '+str(e)[:80]
                await asyncio.sleep(5)

class External600:
    """Independent prospective paper research; no TV inputs or exchange orders."""
    def __init__(self,c):
        self.c=c;self.db=c.db;self.reason='확정봉 대기'
        self.db.execute("""CREATE TABLE IF NOT EXISTS external600(start INTEGER, strategy TEXT, side INTEGER, due INTEGER, entry REAL, last_bar INTEGER, status TEXT, net REAL, PRIMARY KEY(start,strategy,side))""")
        self.db.execute("CREATE INDEX IF NOT EXISTS external600_active ON external600(status,due)")
        self.db.execute('CREATE TABLE IF NOT EXISTS external610_scans(start INTEGER PRIMARY KEY,reason TEXT,candidates INTEGER,blocked INTEGER,registered INTEGER,price_n INTEGER)')
    def feature_price(self,s):
        r=price_bar(self.db,s)
        if r and r[4]:return r
        r=self.db.execute('SELECT o,h,l,c FROM trend565_bars WHERE tf=3 AND start=?',(s,)).fetchone()
        return (*r,True) if r and valid_ohlc(*r) else None
    def record(self,s,reason,candidates=0,blocked=0,registered=0,price_n=0):
        self.reason=reason
        self.db.execute('INSERT OR IGNORE INTO external610_scans VALUES(?,?,?,?,?,?)',(s,reason,candidates,blocked,registered,price_n))
        self.db.execute('DELETE FROM external610_scans WHERE start<?',(s-30*86400000,))
    def step(self,s,t):
        bar=price_bar(self.db,s)
        if not bar:return
        o,h,l,cl,ok=bar
        for a,k,side,due,e,last,status in self.db.execute("SELECT start,strategy,side,due,entry,last_bar,status FROM external600 WHERE status IN ('waiting','open') AND due<=?",(s,)).fetchall():
            if last is not None and s<=last:continue
            net=None
            if not ok or s!=(due if last is None else last+STEP):status='gap'
            else:
                if status=='waiting':e=o;status='open'
                tr,sr=ROI_POLICIES['roi15_sl25'];tp=e*(1+side*tr);sl=e*(1-side*sr)
                if (l<=sl if side==1 else h>=sl):status='SL';px=min(o,sl) if side==1 else max(o,sl)
                elif (h>=tp if side==1 else l<=tp):status='TP';px=tp
                elif s>=due+(ROI_H-1)*STEP:status='timeout';px=cl
                if status!='open':net=side*(px/e-1)-ROI_COST
            self.db.execute('UPDATE external600 SET entry=?,last_bar=?,status=?,net=? WHERE start=? AND strategy=? AND side=?',(e,s,status,net,a,k,side))
        if not(ok and self.c.connected and self.c.acks and 0<=t-self.c.last<30000 and s+STEP<=t<s+2*STEP):
            self.record(s,'실시간 확정 가격 대기');return
        if self.db.execute('SELECT 1 FROM external610_scans WHERE start=?',(s,)).fetchone():return
        rows=[self.feature_price(s-i*STEP) for i in range(32)]
        n=0
        for r in rows:
            if not r or not r[4]:break
            n+=1
        if n<32:
            self.record(s,'연속 가격 32봉 대기',price_n=n);return
        prev=rows[1];prior=rows[3:]
        candidates=[]
        if min(r[2] for r in rows[:3])<=min(r[2] for r in prior) and cl>o and cl>prev[1]:candidates.append(('reversal',1))
        if max(r[1] for r in rows[:3])>=max(r[1] for r in prior) and cl<o and cl<prev[2]:candidates.append(('reversal',-1))
        if cl>max(r[1] for r in rows[1:11]) and cl>sum(r[3] for r in rows[:21])/21:candidates.append(('trend',1))
        if cl<min(r[2] for r in rows[1:11]) and cl<sum(r[3] for r in rows[:21])/21:candidates.append(('trend',-1))
        registered=0;blocked=0
        for k,side in candidates:
            if self.db.execute("SELECT 1 FROM external600 WHERE strategy=? AND side=? AND (status IN ('waiting','open') OR start>?)",(k,side,s-5*STEP)).fetchone():
                blocked+=1;continue
            if self.db.execute("INSERT OR IGNORE INTO external600(start,strategy,side,due,status) VALUES(?,?,?,?,'waiting')",(s,k,side,s+2*STEP)).rowcount:
                registered+=1
        self.record(s,'독립 연구 후보 등록' if registered else '중복/재진입 대기' if candidates else '반전/추세 조건 대기',len(candidates),blocked,registered,n)
    def details610(self):
        tr,sr=ROI_POLICIES['roi15_sl25'];out=[]
        for a,k,side,due,e,last,status,net in self.db.execute('SELECT start,strategy,side,due,entry,last_bar,status,net FROM external600 ORDER BY start DESC LIMIT 100'):
            out.append(dict(start=a,strategy=k,side=side,due=due,entry=e,tp=e*(1+side*tr) if e else None,sl=e*(1-side*sr) if e else None,last=last,status=status,net=net,exit=e*(1+side*(net+ROI_COST)) if e and net is not None else None))
        last=self.db.execute('SELECT start,price_n FROM external610_scans ORDER BY start DESC LIMIT 1').fetchone()
        counts=self.db.execute('SELECT reason,count(*),sum(candidates),sum(blocked),sum(registered) FROM external610_scans WHERE start>=? GROUP BY reason',(now()-86400000,)).fetchall()
        return dict(trades=out,scan=last,counts=counts,legacy=os.getenv('ENABLE_LEGACY_TV','0')=='1')
    def state(self):
        return dict(reason=self.reason,stats=self.db.execute("SELECT strategy,side,count(net),avg(net>0),avg(net) FROM external600 GROUP BY strategy,side").fetchall(),recent=self.db.execute("SELECT start,strategy,side,status,entry,net FROM external600 ORDER BY start DESC LIMIT 20").fetchall())

# V6.9 independent research. Price and actual trade-flow evidence are kept separate.
V690_POLICIES={**ROI_POLICIES,'adaptive_exit':ROI_POLICIES['roi15_sl25']}
V690_FIXED='roi15_sl25'; V690_LOOKBACK=64; V690_H=120; V690_MIN_TEST=40
V690_FEATURES=('side','reversal','trend','regime','return3','return12','ema_gap','rsi','atr','body','sweep','bos','choch','fvg','ob','volume','flow4','flow12','whale','flow_valid')

def clip690(v):return max(-1.,min(1.,v))

def setup690(rows,flow=None):
    # rows ordered ascending: (start,o,h,l,c,v). All are closed, same venue.
    if len(rows)!=V690_LOOKBACK or any(r[0]!=rows[0][0]+i*STEP or not valid_ohlc(*r[1:5]) or not math.isfinite(r[5]) or r[5]<0 for i,r in enumerate(rows)):return []
    p=rows[-1][4];o,h,l=rows[-1][1:4];prev=rows[-2];cs=[r[4] for r in rows]
    tr=[max(r[2]-r[3],abs(r[2]-a[4]),abs(r[3]-a[4])) for a,r in zip(rows[-15:-1],rows[-14:])];atr=sum(tr)/14
    if atr<=0:return []
    changes=[b-a for a,b in zip(cs[-15:-1],cs[-14:])];gain=sum(max(0,x) for x in changes);loss=sum(max(0,-x) for x in changes);rsi=50 if gain+loss==0 else 100*gain/(gain+loss)
    e20=ema565(cs,20)[-1];e50=ema565(cs,50)[-1];reg=1 if p>e20>e50 and e20-e50>.25*atr else -1 if p<e20<e50 and e50-e20>.25*atr else 0
    # Pivots confirmed before the decision bar; no right-side future candles.
    highs=[];lows=[]
    for i in range(2,len(rows)-3):
        r=rows[i];adj=rows[i-2:i]+rows[i+1:i+3]
        if all(r[2]>x[2] for x in adj):highs.append(r[2])
        if all(r[3]<x[3] for x in adj):lows.append(r[3])
    structure=1 if len(highs)>1 and len(lows)>1 and highs[-1]>highs[-2] and lows[-1]>lows[-2] else -1 if len(highs)>1 and len(lows)>1 and highs[-1]<highs[-2] and lows[-1]<lows[-2] else 0
    bos=1 if highs and prev[4]<=highs[-1]<p else -1 if lows and prev[4]>=lows[-1]>p else 0
    prior=rows[-32:-3];recent=rows[-3:];lo=min(r[3] for r in prior);hi=max(r[2] for r in prior)
    out=[];vol=sum(r[5] for r in rows[-21:-1])/20
    for side in (1,-1):
        sweep=(min(r[3] for r in recent)<lo and p>lo) if side==1 else (max(r[2] for r in recent)>hi and p<hi)
        reversal=(min(r[3] for r in recent)<=lo and p>o and p>prev[2]) if side==1 else (max(r[2] for r in recent)>=hi and p<o and p<prev[3])
        trend=(p>max(r[2] for r in rows[-11:-1]) and p>e20) if side==1 else (p<min(r[3] for r in rows[-11:-1]) and p<e20)
        if not (reversal or trend):continue
        fvg=(l>rows[-3][2]) if side==1 else (h<rows[-3][3]);choch=bos==side and structure==-side
        ob=bool(bos==side and any(side*(r[4]-r[1])<0 for r in rows[-6:-1]))
        f4,f12,whale=flow if flow is not None else (0.,0.,0.)
        x=[side,int(reversal),int(trend),side*reg,clip690(side*(p-cs[-4])/(3*atr)),clip690(side*(p-cs[-13])/(6*atr)),clip690(side*(p-e20)/(4*atr)),side*(rsi-50)/50,clip690(atr/p*500),clip690(side*(p-o)/(2*atr)),int(sweep),int(bos==side),int(choch),int(fvg),int(ob),clip690(rows[-1][5]/vol-1) if vol else 0.,side*f4,side*f12,side*whale,int(flow is not None)]
        out.append(dict(side=side,strategy='reversal' if reversal else 'trend',regime=reg,x=x,ref=p,flags=dict(sweep=bool(sweep),bos=bos,choch=bool(choch),fvg=bool(fvg),ob=ob,rsi=rsi,atr=atr/p,flow=flow is not None,cvd4=f4 if flow is not None else None,cvd12=f12 if flow is not None else None,whale=whale if flow is not None else None)))
    # Deterministic priority if both sides somehow qualify.
    return sorted(out,key=lambda a:(-int(a['flags']['sweep']),-abs(a['x'][9]),-a['side']))

def advance690(side,policy,e,o,h,l,c,age,early=False):
    tr,sr=V690_POLICIES[policy];tp=e*(1+side*tr);sl=e*(1-side*sr)
    # Gap stop first, conservative simultaneous touch; favorable gaps do not improve target.
    if (o<=sl if side==1 else o>=sl):return 'SL',o
    if early:return 'early',o
    if (l<=sl if side==1 else h>=sl):return 'SL',sl
    if (h>=tp if side==1 else l<=tp):return 'TP',tp
    if age>=V690_H:return 'timeout',c
    return 'open',None

def early690(side,policy,e,age,c):
    # Decide at a closed candle, execute next open; never at that candle's historical close.
    return policy=='adaptive_exit' and age>=10 and side*(c/e-1)<-.0008

def outcomes690(path,side):
    if not path:return None
    e=path[0][1];out={}
    for policy in V690_POLICIES:
        early=False
        for age,r in enumerate(path,1):
            status,px=advance690(side,policy,e,*r[1:5],age,early)
            if status!='open':
                out[policy]=dict(y=int(status=='TP'),net=side*(px/e-1)-ROI_COST,status=status,end=r[0]+STEP);break
            early=early690(side,policy,e,age,r[4])
        if policy not in out:return None
    return out

def samples690(rows,flow_map=None):
    # One non-overlapping common cohort across both sides and all policies. Never label a gap.
    samples=[];next_start=0
    for i in range(V690_LOOKBACK-1,len(rows)-V690_H-1):
        s=rows[i][0]
        if s<next_start:continue
        setups=setup690(rows[i-V690_LOOKBACK+1:i+1],(flow_map or {}).get(s))
        if not setups:continue
        g=setups[0];path=rows[i+2:i+2+V690_H]
        if len(path)!=V690_H or any(r[0]!=s+(j+2)*STEP or not valid_ohlc(*r[1:5]) for j,r in enumerate(path)):continue
        outcomes=outcomes690(path,g['side'])
        if outcomes is None:continue
        # Auxiliary tasks are different labels; never call their probabilities TP win rates.
        side=g['side'];ref=g['ref'];e=path[0][1];end=max(max(v['end'] for v in outcomes.values()),path[4][0]+STEP)
        aux=dict(direction=int(side*(path[4][4]/ref-1)>0),entry=int(side*(e/ref-1)<=0),risk=int(outcomes[V690_FIXED]['status']=='SL'),exit=int(outcomes['adaptive_exit']['net']>outcomes[V690_FIXED]['net']))
        samples.append(dict(start=s,end=end,**g,outcomes=outcomes,aux=aux));next_start=max(end,s+7*STEP)
    return samples

def prob690(model,x):
    if model['kind']=='logistic':return sig545(model['w'][0]+sum(a*b for a,b in zip(model['w'][1:],x)))
    if model['kind']=='regime':
        key=str(int(x[3]))+':'+str(int(x[1]));return model['groups'].get(key,model['base'])
    return model['base']

def fit690(samples,labels,kind):
    n=len(labels);base=(sum(labels)+1)/(n+2)
    m=dict(kind=kind,base=base)
    if kind=='logistic':
        w=[math.log(base/(1-base))]+[0.]*len(V690_FEATURES)
        for epoch in range(80):
            grad=[0.]*len(w)
            for a,y in zip(samples,labels):
                x=a['x'];p=sig545(w[0]+sum(v*b for v,b in zip(w[1:],x)));d=p-y;grad[0]+=d
                for j,v in enumerate(x,1):grad[j]+=d*v
            for j in range(len(w)):w[j]-=.4*(grad[j]/n+(.03*w[j] if j else 0))
        m['w']=w
    elif kind=='regime':
        groups={}
        for a,y in zip(samples,labels):
            k=str(int(a['x'][3]))+':'+str(int(a['x'][1]));v=groups.setdefault(k,[0,0]);v[0]+=y;v[1]+=1
        m['groups']={k:(v[0]+20*base)/(v[1]+20) for k,v in groups.items()}
    return m

def loss690(m,samples,labels):return sum((prob690(m,a['x'])-y)**2 for a,y in zip(samples,labels))/len(labels)

def select690(train,val,label):
    ys=[label(a) for a in train];yv=[label(a) for a in val]
    models=[fit690(train,ys,k) for k in ('constant','regime','logistic')]
    scores={m['kind']:loss690(m,val,yv) for m in models};chosen=min(models,key=lambda m:scores[m['kind']]);return chosen,scores

def choice690(bundle,x):
    # Choose on predicted expected net using training-only conditional mean payoffs.
    def item(k):
        m=bundle['policies'][k];p=prob690(m['model'],x);ev=p*m['win']+(1-p)*m['lose'];return (ev,p,k)
    ev,p,k=max(map(item,V690_POLICIES));return k,p,ev

def evaluate690(bundle,samples):
    n=len(samples)
    if not n:return dict(n=0)
    net=base=brier=bb=0.;wins=0;details={};aux={}
    for a in samples:
        k,p,ev=choice690(bundle,a['x']);q=a['outcomes'][k];net+=q['net'];base+=a['outcomes'][V690_FIXED]['net'];wins+=q['net']>0;brier+=(p-q['y'])**2;bb+=(bundle['policies'][k]['model']['base']-q['y'])**2
        g=details.setdefault(k,[0,0.]);g[0]+=1;g[1]+=q['net']
    for k,m in bundle['aux'].items():aux[k]=dict(brier=loss690(m,samples,[a['aux'][k] for a in samples]),base=sum((m['base']-a['aux'][k])**2 for a in samples)/n)
    return dict(n=n,net=net/n,fixed=base/n,win=wins/n,brier=brier/n,base_brier=bb/n,policies=details,aux=aux)

def train690(samples,watermark,incumbent):
    # Consume only new final-test origins; no reuse even after a failed promotion.
    n=len(samples);cut=max(watermark or 0,samples[int(n*.8)]['start'] if n else 0)
    test=[a for a in samples if a['start']>=cut];prior=[a for a in samples if a['end']<=cut and a['start']<cut]
    if len(test)<V690_MIN_TEST or len(prior)<160:return dict(reason='학습 160개 / 신규 최종검증 40개 대기',samples=n,test=len(test),prior=len(prior))
    boundary=prior[int(len(prior)*.75)]['start'];train=[a for a in prior if a['end']<=boundary and a['start']<boundary];val=[a for a in prior if a['start']>=boundary]
    if len(train)<100 or len(val)<30:return dict(reason='시간순 분할 표본 부족',samples=n,test=len(test),prior=len(prior))
    bundle=dict(policies={},aux={},validation={},train=len(train),val=len(val),cut=cut,watermark=max(a['end'] for a in test))
    for k in V690_POLICIES:
        model,scores=select690(train,val,lambda a:a['outcomes'][k]['y']);win=[a['outcomes'][k]['net'] for a in train if a['outcomes'][k]['y']];lose=[a['outcomes'][k]['net'] for a in train if not a['outcomes'][k]['y']];bundle['policies'][k]=dict(model=model,win=sum(win)/len(win) if win else 0.,lose=sum(lose)/len(lose) if lose else -ROI_COST);bundle['validation'][k]=scores
    for k in ('direction','entry','risk','exit'):
        bundle['aux'][k],bundle['validation'][k]=select690(train,val,lambda a:a['aux'][k])
    v=evaluate690(bundle,val);q=evaluate690(bundle,test);old=evaluate690(incumbent,test) if incumbent else None
    # Test only approves/rejects a frozen model, never tunes it.
    passed=bool(v['net']>0 and q['net']>0 and q['net']>q['fixed'] and q['brier']<q['base_brier'] and (not old or q['net']>old['net']))
    bundle.update(val_result=v,test_result=q,incumbent_test=old,passed=passed)
    return dict(reason='최종검증 통과' if passed else '최종검증 미통과 · 기존 모델 유지',samples=n,test=len(test),prior=len(prior),bundle=bundle)

class Platform690:
    def __init__(self,c,path):
        self.c=c;self.db=c.db;self.path=str(path);self.reason='첫 확정봉 대기';self.error='';self.report={};self.last_test=None;self.model=None;self.model_id=None
        self.db.executescript('''CREATE TABLE IF NOT EXISTS v690_prices(start INTEGER PRIMARY KEY,o REAL,h REAL,l REAL,c REAL,v REAL);
CREATE TABLE IF NOT EXISTS v690_candidates(start INTEGER PRIMARY KEY,side INTEGER,strategy TEXT,regime INTEGER,features TEXT,flags TEXT,ref REAL,due INTEGER,model TEXT,policy TEXT,p REAL,ev REAL,aux TEXT,qualified INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS v690_trades(start INTEGER,policy TEXT,entry REAL,last INTEGER,status TEXT,net REAL,early INTEGER DEFAULT 0,PRIMARY KEY(start,policy));
CREATE INDEX IF NOT EXISTS v690_active ON v690_trades(status,start);
CREATE TABLE IF NOT EXISTS v690_models(id TEXT PRIMARY KEY,created INTEGER,watermark INTEGER,passed INTEGER,payload TEXT);
CREATE TABLE IF NOT EXISTS v690_scans(start INTEGER PRIMARY KEY,reason TEXT);
''')
        row=self.db.execute('SELECT id,payload FROM v690_models WHERE passed=1 ORDER BY watermark DESC LIMIT 1').fetchone()
        if row:self.model_id,self.model=row[0],json.loads(row[1])
        row=self.db.execute('SELECT payload FROM v690_models ORDER BY watermark DESC LIMIT 1').fetchone()
        if row:
            b=json.loads(row[0]);self.last_test=b;self.report=dict(reason='최근 최종검증 결과',bundle=b,samples=None,test=b['test_result']['n'],prior=b['train']+b['val'])
        self.db.commit();self.archive();self.db.commit()
    def archive(self,s=None):
        # Price-only archive; no invented flow, limited to 90 days.
        cut=bucket(now())-STEP
        self.db.execute('INSERT OR IGNORE INTO v690_prices SELECT start,o,h,l,c,v FROM trend565_bars WHERE tf=3 AND start<=? AND start>=?',(cut,cut-90*86400000))
        if s is None:
            self.db.execute('''INSERT OR IGNORE INTO v690_prices SELECT b.start,b.o,b.h,b.l,b.c,b.volume FROM bars b WHERE b.start BETWEEN ? AND ? AND (b.usable=1 OR EXISTS(SELECT 1 FROM price553_confirmed p WHERE p.start=b.start))''',(cut-90*86400000,cut))
        if s is not None:
            r=price_bar(self.db,s)
            if r and r[4]:self.db.execute('INSERT OR REPLACE INTO v690_prices SELECT start,o,h,l,c,volume FROM bars WHERE start=?',(s,))
        self.db.execute('DELETE FROM v690_prices WHERE start<?',(cut-90*86400000,))
    def flow(self,s):
        rows=self.db.execute('SELECT b.start,b.volume,b.buy,b.sell,f.large_buy,f.large_sell,b.reason FROM bars b JOIN flow510_bars f USING(start) WHERE b.start BETWEEN ? AND ? ORDER BY b.start',(s-11*STEP,s)).fetchall()
        if len(rows)!=12:return None
        for i,(a,v,b,d,lb,ls,r) in enumerate(rows):
            if a!=s+(i-11)*STEP or not set(r.split(','))<={'checks_passed','book_sparse'} or not all(z is not None and math.isfinite(z) and z>=0 for z in (v,b,d,lb,ls)) or v<=0 or abs(b+d-v)>max(1e-5,v*.001) or lb>b+1e-5 or ls>d+1e-5:return None
        def ratio(rr):return sum(r[2]-r[3] for r in rr)/sum(r[1] for r in rr)
        return ratio(rows[-4:]),ratio(rows),sum(r[4]-r[5] for r in rows[-4:])/sum(r[1] for r in rows[-4:])
    def audit(self):
        if not self.model_id:return dict(n=0,ready=False)
        rows=self.db.execute("""SELECT t.net,b.net,c.p,t.status,c.policy FROM v690_candidates c JOIN v690_trades t ON t.start=c.start AND t.policy=c.policy JOIN v690_trades b ON b.start=c.start AND b.policy=? WHERE c.model=? AND t.net IS NOT NULL AND b.net IS NOT NULL AND NOT EXISTS (SELECT 1 FROM v690_trades z WHERE z.start=c.start AND z.net IS NULL)""",(V690_FIXED,self.model_id)).fetchall()
        n=len(rows)
        if not n:return dict(n=0,ready=False)
        net=sum(r[0] for r in rows)/n;fixed=sum(r[1] for r in rows)/n;win=sum(r[0]>0 for r in rows)/n
        brier=sum((r[2]-(r[3]=='TP'))**2 for r in rows)/n;bb=sum((self.model['policies'][r[4]]['model']['base']-(r[3]=='TP'))**2 for r in rows)/n
        return dict(n=n,net=net,fixed=fixed,brier=brier,base_brier=bb,win=win,ready=bool(n>=40 and net>0 and net>fixed and brier<bb))
    def step(self,s,t):
        self.archive(s);bar=price_bar(self.db,s)
        if not bar:return
        o,h,l,c,ok=bar
        for a,k,e,last,status,early,side,due in self.db.execute("SELECT t.start,t.policy,t.entry,t.last,t.status,t.early,c.side,c.due FROM v690_trades t JOIN v690_candidates c USING(start) WHERE t.status IN ('waiting','open') AND c.due<=?",(s,)).fetchall():
            if last is not None and s<=last:continue
            net=None
            if not ok or s!=(due if last is None else last+STEP):status='gap'
            else:
                if status=='waiting':e=o
                age=(s-due)//STEP+1;status,px=advance690(side,k,e,o,h,l,c,age,bool(early))
                if status!='open':net=side*(px/e-1)-ROI_COST
                early=int(status=='open' and early690(side,k,e,age,c))
            self.db.execute('UPDATE v690_trades SET entry=?,last=?,status=?,net=?,early=? WHERE start=? AND policy=?',(e,s,status,net,early,a,k))
        if self.db.execute('SELECT 1 FROM v690_scans WHERE start=?',(s,)).fetchone():return
        def record(reason):
            self.reason=reason;self.db.execute('INSERT INTO v690_scans VALUES(?,?)',(s,reason));self.db.execute('DELETE FROM v690_scans WHERE start<?',(s-30*86400000,))
        if not(ok and self.c.connected and self.c.acks and 0<=t-self.c.last<30000 and s+STEP<=t<s+2*STEP):return record('실시간 확정봉/연결 대기')
        if self.db.execute("SELECT 1 FROM v690_trades WHERE status IN ('waiting','open')").fetchone():return record('공통 정책 모의 평가 진행')
        if self.db.execute('SELECT 1 FROM v690_candidates WHERE start>?',(s-7*STEP,)).fetchone():return record('재진입 대기')
        rows=self.db.execute('SELECT * FROM v690_prices WHERE start BETWEEN ? AND ? ORDER BY start',(s-(V690_LOOKBACK-1)*STEP,s)).fetchall()
        if len(rows)<V690_LOOKBACK:return record('가격 64봉 대기')
        setups=setup690(rows,self.flow(s))
        if not setups:return record('가격 구조 후보 없음 / 또는 연속봉 부족')
        g=setups[0];k=V690_FIXED;p=ev=None;aux={};qualified=0
        if self.model:
            # Historical model is explicitly price-only. Missing/observed flow is diagnostic, never injected into it.
            x=g['x'][:16]+[0.,0.,0.,0.];k,p,ev=choice690(self.model,x);aux={a:prob690(m,x) for a,m in self.model['aux'].items()};qualified=int(self.audit()['ready'] and ev>0)
        fusion_status,qualified,direction_score=self.c.fusion892.record('v690',s,t,g['side'],qualified)
        self.db.execute('INSERT OR IGNORE INTO v690_candidates VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(s,g['side'],g['strategy'],g['regime'],json.dumps(g['x']),json.dumps(g['flags']),g['ref'],s+2*STEP,self.model_id,k,p,ev,json.dumps(aux),qualified))
        self.db.executemany("INSERT OR IGNORE INTO v690_trades(start,policy,status) VALUES(?,?,'waiting')",[(s,v) for v in V690_POLICIES]);record('V8.9 융합 검증 통과 모의 후보' if qualified else 'AI 방향 일치 · 융합 연구 후보' if fusion_status in ('verified_agree','research_agree') else 'AI 방향 보류 · 기존 비교 후보 유지')
        if qualified and os.getenv('TELEGRAM_V690_VALIDATED','0')=='1':self.c.notify519.enqueue('v690',f'V8.9 융합 검증 통과 모의 후보 · {"LONG" if g["side"]==1 else "SHORT"} · {k}\nTP 선도달 추정 {p:.1%} · 비용 포함 기대수익 추정 {ev:.3%}\nAI 방향 일치 점수 {direction_score:.1%} (TP 확률 아님)\n자동 주문 없음 · 실제 수익 보장 아님')
    def safe_step(self,s,t):
        self.db.execute('SAVEPOINT v690_step')
        try:
            self.step(s,t);self.db.execute('RELEASE v690_step')
        except Exception as e:
            self.db.execute('ROLLBACK TO v690_step');self.db.execute('RELEASE v690_step');self.reason='독립 엔진 오류 · 기존 수집 유지';self.error=type(e).__name__+': '+str(e)[:140]
    def snapshot(self):
        # Read in worker thread via separate connection. All prices confirmed before the cut.
        db=sqlite3.connect(self.path,timeout=15)
        try:
            rows=db.execute('SELECT * FROM v690_prices ORDER BY start').fetchall()
            # Reuse the verified daily trade archive already collected by the existing trainer.
            # Only OHLCV is used by this challenger. No additional network requests or fabricated flow.
            combined={r[0]:r for r in rows};days=0;bad=0;cut=bucket(now())-STEP;oldest=cut-90*86400000
            for f in sorted((Path(self.path).parent/'auto556'/'days').glob('????-??-??.json')):
                try:
                    first=int(dt.datetime.fromisoformat(f.stem).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
                    if first+AUTO_DAY<=oldest or first>cut:continue
                    rr=auto_read(f);auto_check_day(rr,first);days+=1
                    for r in rr:
                        if oldest<=r[0]<=cut:combined.setdefault(r[0],tuple(r[:6]))
                except (ValueError,TypeError,OSError,KeyError,IndexError):bad+=1
            samples=samples690(sorted(combined.values()));report=train690(samples,self.watermark,self.model);report.update(history_bars=len(combined),cached_days=days,invalid_days=bad);report['backtest']={k:dict(n=len(samples),net=sum(a['outcomes'][k]['net'] for a in samples)/len(samples) if samples else None,tp=sum(a['outcomes'][k]['y'] for a in samples)/len(samples) if samples else None) for k in V690_POLICIES};return report
        finally:db.close()
    async def run(self):
        while True:
            try:
                self.archive();self.db.commit();self.watermark=max(self.db.execute('SELECT coalesce(max(watermark),0) FROM v690_models').fetchone()[0],self.db.execute('SELECT coalesce(max(end),0) FROM auto562_holdouts').fetchone()[0])
                report=await asyncio.to_thread(self.snapshot);self.report=report;bundle=report.get('bundle')
                if bundle:
                    mid='v690:'+str(bundle['watermark']);self.db.execute('INSERT OR IGNORE INTO v690_models VALUES(?,?,?,?,?)',(mid,now(),bundle['watermark'],int(bundle['passed']),json.dumps(bundle,allow_nan=False)))
                    self.last_test=bundle
                    if bundle['passed']:self.model,self.model_id=bundle,mid
                    self.db.commit()
                self.error=''
            except asyncio.CancelledError:raise
            except Exception as e:self.error=type(e).__name__+': '+str(e)[:140]
            await asyncio.sleep(3600)
    def state(self):
        recent=[];fail={}
        for a,side,k,reg,flags,policy,p,ev,aux,qualified,e,status,net,last,due in self.db.execute('''SELECT c.start,c.side,c.strategy,c.regime,c.flags,c.policy,c.p,c.ev,c.aux,c.qualified,t.entry,t.status,t.net,t.last,c.due FROM v690_candidates c JOIN v690_trades t ON t.start=c.start AND t.policy=c.policy ORDER BY c.start DESC LIMIT 30'''):
            recent.append(dict(start=a,side=side,strategy=k,regime=reg,flags=json.loads(flags),policy=policy,p=p,ev=ev,aux=json.loads(aux),qualified=qualified,entry=e,status=status,net=net,last=last,due=due,tp=e*(1+side*V690_POLICIES[policy][0]) if e else None,sl=e*(1-side*V690_POLICIES[policy][1]) if e else None,exit=e*(1+side*(net+ROI_COST)) if e and net is not None else None))
        for k,reg,status,n,avg in self.db.execute('''SELECT c.strategy,c.regime,t.status,count(*),avg(t.net) FROM v690_candidates c JOIN v690_trades t ON t.start=c.start AND t.policy=c.policy WHERE t.net IS NOT NULL OR t.status='gap' GROUP BY c.strategy,c.regime,t.status'''):
            fail.setdefault(k+':'+str(reg),[]).append([status,n,avg])
        return dict(reason=self.reason,error=self.error,archive=self.db.execute('SELECT count(*) FROM v690_prices').fetchone()[0],model=self.model_id,report=self.report,last_test=self.last_test,audit=self.audit(),recent=recent,failures=fail,policies=self.db.execute('SELECT policy,count(net),avg(net>0),avg(net) FROM v690_trades GROUP BY policy').fetchall(),scans=self.db.execute('SELECT reason,count(*) FROM v690_scans WHERE start>=? GROUP BY reason',(now()-86400000,)).fetchall())

# V7.0–7.9: independent market diagnostics; never supplies a trade gate or order.
from collections import deque

class Market790:
    INST='BTC-USDT-SWAP'
    def __init__(self,c):
        self.c=c;self.db=c.db;self.error='';self.cross_errors={};self.cross={};self.cross_next={};self.whales=deque(maxlen=40);self.walls=deque(maxlen=30);self.wall_sec=-1;self.liq_packets=OrderedDict();self.liq_bands={}
        self.db.execute('CREATE TABLE IF NOT EXISTS market790(start INTEGER PRIMARY KEY,payload TEXT NOT NULL)')
        self.db.execute("CREATE TABLE IF NOT EXISTS market790_liq(start INTEGER,band INTEGER,side TEXT,qty REAL,n INTEGER,PRIMARY KEY(start,band,side))")
    def reset(self):
        self.walls.clear();self.whales.clear();self.wall_sec=-1;self.liq_packets.clear();self.liq_bands.clear()
    def trade(self,ts,price,qty,side):
        if price*qty>=LARGE_USDT:self.whales.append((ts,side,price,qty,price*qty))
    def liquidation(self,m,t):
        # p is reported bankruptcy price, not the actual fill or future liquidation level.
        key=(m.get('ts'),json.dumps(m.get('data'),sort_keys=True))
        if key in self.liq_packets:return
        self.liq_packets[key]=None
        if len(self.liq_packets)>4096:self.liq_packets.popitem(last=False)
        for v in m.get('data',[]):
            try:
                ts=int(v['T']);q=finite(v['v']);p=finite(v['p']);side=v['S']
                if ts<self.c.start or abs(ts-t)>60000 or min(q,p)<=0 or side not in ('Buy','Sell'):continue
                a=bucket(ts)
                if a<bucket(t)-STEP or a>bucket(t):continue
                k=(a,int(p//100)*100,side);old=self.liq_bands.get(k,(0.,0));self.liq_bands[k]=(old[0]+q,old[1]+1)
            except (ValueError,TypeError,KeyError,OverflowError):continue
    def depth(self,t):
        d=self.c.depth519.live
        if not d or not 0<=t-d['ts']<=10000 or min(d['bid_levels'],d['ask_levels'])<50:
            self.walls.clear();self.wall_sec=-1;return
        sec=d['ts']//1000
        if sec<=self.wall_sec:return
        if self.wall_sec>=0 and sec-self.wall_sec>3:self.walls.clear()
        self.wall_sec=sec
        self.walls.append((sec,d['bid_wall'],d['ask_wall'],d['bid_wall_qty']/d['bid50'],d['ask_wall_qty']/d['ask50']))
    def closed(self,s):
        # Exact timestamps and price-quality gate; no synthetic flow for REST candles.
        rows=self.db.execute('SELECT start,o,h,l,c,v FROM v690_prices WHERE start<=? ORDER BY start DESC LIMIT 32',(s,)).fetchall()
        if len(rows)<32 or any(r[0]!=s-i*STEP or not valid_ohlc(*r[1:5]) or r[5] is None or not math.isfinite(r[5]) or r[5]<0 for i,r in enumerate(rows)):
            return dict(start=s,status='연속 확정 가격 32봉 대기')
        r=rows[0];old=rows[1:31];_,o,h,l,cl,v=r
        prev=rows[1][4];ret=cl/prev-1;span=(h-l)/prev;high=max(x[2] for x in old);low=min(x[3] for x in old)
        med=lambda a:sorted(a)[len(a)//2]
        ranges=[(x[2]-x[3])/x[4] for x in old];typ=med(ranges);vm=med([x[5] for x in old]);vr=v/vm if vm>0 else None
        flow=self.db.execute('SELECT b.volume,b.buy,b.sell,b.reason,f.large_buy,f.large_sell,f.large_n FROM bars b JOIN flow510_bars f USING(start) WHERE b.start=?',(s,)).fetchone()
        ratio=whale=None;large_n=None
        if flow and set(flow[3].split(','))<={'checks_passed','book_sparse'} and all(x is not None and math.isfinite(x) and x>=0 for x in (*flow[:3],*flow[4:])) and flow[0]>0 and abs(flow[1]+flow[2]-flow[0])<=max(1e-5,flow[0]*.001) and flow[4]<=flow[1]+1e-5 and flow[5]<=flow[2]+1e-5:
            ratio=(flow[1]-flow[2])/flow[0];whale=(flow[4]-flow[5])/flow[0];large_n=flow[6]
        recent=self.db.execute('SELECT start,volume,buy,sell,reason FROM bars WHERE start BETWEEN ? AND ? ORDER BY start DESC',(s-3*STEP,s)).fetchall()
        flow12=None
        if len(recent)==4 and all(a==s-i*STEP and set(reason.split(','))<={'checks_passed','book_sparse'} and all(math.isfinite(x) and x>=0 for x in (vol,buy,sell)) and vol>0 and abs(buy+sell-vol)<=max(1e-5,vol*.001) for i,(a,vol,buy,sell,reason) in enumerate(recent)):
            flow12=sum(x[2]-x[3] for x in recent)/sum(x[1] for x in recent)
        labels=[]
        if h>high and cl<high:labels.append('상단 가짜 돌파 후보')
        if l<low and cl>low:labels.append('하단 가짜 돌파 후보')
        if cl>high:labels.append('상단 종가 돌파')
        if cl<low:labels.append('하단 종가 돌파')
        if ratio is not None and typ>0 and abs(ret)<=typ*.5 and abs(ratio)>=.2 and vr is not None and vr>=1.2:
            labels.append('매수 공격 흡수 후보' if ratio>0 else '매도 공격 흡수 후보')
        move=cl/rows[4][4]-1
        if flow12 is not None and typ>0 and abs(move)<=typ and abs(flow12)>=.12:labels.append('매집 후보' if flow12>0 else '분산 후보')
        anomaly=[]
        if typ>0 and span>=3*typ:anomaly.append('가격 범위 급증')
        if vr is not None and vr>=3:anomaly.append('거래량 급증')
        if ratio is not None and abs(ratio)>=.6:anomaly.append('체결 불균형 극단')
        # Nearby repeated extrema are possible liquidity locations, not liquidation prices.
        tolerance=max(cl*.0005,typ*cl*.25)
        zones=[]
        for name,level,idx in [('상단',high,2),('하단',low,3)]:
            touches=sum(abs(x[idx]-level)<=tolerance for x in old)
            if touches>=2:zones.append(dict(side=name,low=level-tolerance,high=level+tolerance,touches=touches))
        d=self.db.execute('SELECT imb20,oi,funding,long_liq,short_liq,liq_n,usable,reason FROM depth519_bars WHERE start=?',(s,)).fetchone()
        oldd=self.db.execute('SELECT oi FROM depth519_bars WHERE start=? AND usable=1',(s-4*STEP,)).fetchone()
        oi_change=None;funding=None;liq=None;imb=None;derivative='관측 품질 미통과'
        if d and d[6]:
            imb=d[0];funding=d[2];liq=dict(long=d[3],short=d[4],count=d[5]);derivative='확정봉 관측'
            if oldd and oldd[0] and d[1] is not None and d[1]>0:oi_change=d[1]/oldd[0]-1
        if oi_change is not None and abs(oi_change)>=.002:
            labels.append('OI 증가 · 신규 포지션 유입 가능' if oi_change>0 else 'OI 감소 · 포지션 축소 가능')
            if funding is not None and abs(funding)>=.0005:labels.append('펀딩 쏠림 · OI 변화 동시 관측')
        if funding is not None and abs(funding)>=.0005:anomaly.append('펀딩비 절대값 확대')
        return dict(start=s,status='확정봉 분석',labels=labels,anomaly=anomaly,zones=zones,ret=ret,volume_ratio=vr,flow=ratio,flow12=flow12,whale=whale,large_n=large_n,range_ratio=span/typ if typ else None,depth_imb=imb,oi_change=oi_change,funding=funding,liquidations=liq,derivative=derivative)
    def step(self,s,t):
        try:
            data=self.closed(s)
            self.db.executemany('INSERT OR REPLACE INTO market790_liq VALUES(?,?,?,?,?)',[(a,b,side,q,n) for (a,b,side),(q,n) in self.liq_bands.items() if a==s])
            self.liq_bands={k:v for k,v in self.liq_bands.items() if k[0]>s}
            self.db.execute('DELETE FROM market790_liq WHERE start<?',(s-30*86400000,))
            self.db.execute('INSERT OR IGNORE INTO market790 VALUES(?,?)',(s,json.dumps(data,ensure_ascii=False,allow_nan=False)))
            self.db.execute('DELETE FROM market790 WHERE start<?',(s-30*86400000,));self.error=''
        except Exception as e:self.error=type(e).__name__+': '+str(e)[:100]
    @classmethod
    def parse_cross(cls,kind,payload,t):
        if payload.get('code')!='0' or not isinstance(payload.get('data'),list) or not payload['data']:raise ValueError('OKX response')
        if kind=='ticker':
            r=payload['data'][0];ts=int(r['ts']);bid,ask,last=map(finite,(r['bidPx'],r['askPx'],r['last']))
            if r['instId']!=cls.INST or not 0<bid<=ask or last<=0 or not 0<=t-ts<=30000:raise ValueError('OKX ticker invalid/stale')
            return dict(ts=ts,mid=(bid+ask)/2,last=last,spread=(ask-bid)/((ask+bid)/2)*10000)
        seen=set();buy=sell=0.;times=[]
        for r in payload['data']:
            ts=int(r['ts']);q=finite(r['sz']);side=r['side'];ident=str(r['tradeId'])
            if r['instId']!=cls.INST or q<=0 or side not in ('buy','sell') or not ident:raise ValueError('OKX trade invalid')
            if not 0<=t-ts<=30000 or ident in seen:continue
            seen.add(ident);times.append(ts)
            if side=='buy':buy+=q
            else:sell+=q
        if not times:raise ValueError('OKX fresh trades unavailable')
        return dict(ts=max(times),first=min(times),n=len(times),buy=buy,sell=sell,ratio=(buy-sell)/(buy+sell))
    async def run(self):
        # Public read-only endpoints, slow bounded polling; never bypass geographic restrictions.
        async with ClientSession(timeout=ClientTimeout(total=8)) as session:
            while True:
                for kind in ('ticker','trades'):
                    if now()<self.cross_next.get(kind,0):continue
                    try:
                        params={'instId':self.INST}
                        if kind=='trades':params['limit']='100'
                        async with session.get('https://www.okx.com/api/v5/market/'+('ticker' if kind=='ticker' else 'trades'),params=params) as resp:
                            resp.raise_for_status();payload=await resp.json()
                        self.cross[kind]=self.parse_cross(kind,payload,now());self.cross_errors.pop(kind,None);self.cross_next.pop(kind,None)
                    except asyncio.CancelledError:raise
                    except Exception as e:
                        self.cross_errors[kind]=type(e).__name__+': '+str(e)[:100];self.cross.pop(kind,None)
                        self.cross_next[kind]=now()+(3600000 if getattr(e,'status',0) in (403,451) else 60000)
                await asyncio.sleep(15)
    def state(self,t):
        connected=self.c.connected and self.c.acks and 0<=t-self.c.last<30000
        d=self.c.depth519.live;depth={}
        if connected and d and 0<=t-d['ts']<=10000 and min(d['bid_levels'],d['ask_levels'])>=50:
            depth={k:d[k] for k in ('ts','imb5','imb20','imb50','bid_wall','ask_wall','bid_wall_qty','ask_wall_qty','bid_zone','ask_zone')}
            w=list(self.walls)
            if len(w)>=10 and 0<=t//1000-w[-1][0]<=10:
                depth['bid_wall_persistence']=sum(abs(x[1]/d['bid_wall']-1)<=.0002 and x[3]>=.1 for x in w)/len(w)
                depth['ask_wall_persistence']=sum(abs(x[2]/d['ask_wall']-1)<=.0002 and x[4]>=.1 for x in w)/len(w)
                depth['wall_samples']=len(w)
        ticker=self.cross.get('ticker');trades=self.cross.get('trades');ticker=ticker if ticker and 0<=t-ticker['ts']<=30000 else None;trades=trades if trades and 0<=t-trades['ts']<=30000 else None
        premium=None;l=self.c.live
        if connected and ticker and l.get('bid',0)>0 and l.get('ask',0)>=l['bid'] and 0<=t-l.get('book_ts',0)<=10000 and abs(l['book_ts']-ticker['ts'])<=10000:premium=((l['bid']+l['ask'])/2/ticker['mid']-1)*10000
        row=self.db.execute('SELECT payload FROM market790 ORDER BY start DESC LIMIT 1').fetchone();latest=json.loads(row[0]) if row else None
        bands=self.db.execute("SELECT band,side,sum(qty),sum(n) FROM market790_liq WHERE start>=? AND start<? GROUP BY band,side ORDER BY sum(qty) DESC LIMIT 12",(bucket(t)-20*STEP,bucket(t))).fetchall()
        return dict(liq_bands=bands,error=self.error,latest=latest,latest_fresh=bool(latest and 0<=t-latest['start']-STEP<2*STEP),depth=depth,whales=[x for x in reversed(self.whales) if connected and 0<=t-x[0]<=300000],cross=dict(ticker=ticker,trades=trades,premium_bps=premium,errors=self.cross_errors,next=self.cross_next),history=[json.loads(x[0]) for x in self.db.execute('SELECT payload FROM market790 ORDER BY start DESC LIMIT 12')])

# V8.0–8.9: bounded temporal learning and prospective forecasts, read-only research.
V890_H=(5,10,15,30,60)
V890_N=12
V890_SCALE=.01
V890_EMBARGO=3600000
V890_MARKET=('flow','flow12','whale','depth_imb','oi_change','funding','volume_ratio','range_ratio')

def v890_clip(x,limit=5.):return max(-limit,min(limit,x))
def v890_quant(a,q):
    a=sorted(a);z=(len(a)-1)*q;i=int(z);return a[i]+(a[min(i+1,len(a)-1)]-a[i])*(z-i)

def v890_features(rows,m=None):
    if len(rows)!=V890_N+1 or any(not valid_ohlc(*r[1:5]) or r[5] is None or not math.isfinite(r[5]) or r[5]<0 for r in rows):return None
    if any(b[0]-a[0]!=STEP for a,b in zip(rows,rows[1:])):return None
    vol=sorted(r[5] for r in rows)[len(rows)//2];seq=[]
    for i,(a,b) in enumerate(zip(rows,rows[1:])):
        _,o,h,l,c,v=b;prev=a[4]
        seq.append([v890_clip(math.log(c/prev)*100),v890_clip(math.log(c/o)*100),v890_clip(math.log(h/l)*100),v890_clip(math.log((v+1e-8)/(vol+1e-8))),i/(V890_N-1)*2-1])
    x=[seq[-1][0],sum(r[0] for r in seq[-3:])/3,sum(r[0] for r in seq[-6:])/6,sum(r[0] for r in seq)/len(seq),sum(r[2] for r in seq)/len(seq),seq[-1][3]]
    regime='up' if x[3]>.04 else 'down' if x[3]<-.04 else 'range'
    extra=[];coverage=0
    for k in V890_MARKET:
        v=(m or {}).get(k);ok=type(v) in (float,int) and math.isfinite(v)
        coverage+=int(ok)
        if ok:
            if k in ('oi_change','funding'):v*=100
            if k in ('volume_ratio','range_ratio'):v=math.log(max(v,1e-8))
        extra.extend([v890_clip(v) if ok else 0.,float(ok)])
    return dict(x=x,seq=seq,extra=extra,regime=regime,coverage=coverage)

def v890_attention(q,seq):
    z=[sum(a*b for a,b in zip(q,r)) for r in seq];mx=max(z);w=[math.exp(v-mx) for v in z];total=sum(w);w=[v/total for v in w]
    return [sum(wi*r[j] for wi,r in zip(w,seq)) for j in range(len(q))],w

def v890_input(f,kind):return f['x']+(f['extra'] if kind=='market' else [])
def v890_dot(w,x):return sum(a*b for a,b in zip(w,x))

def v890_fit_linear(data,kind):
    n=len(v890_input(data[0]['f'],kind));w=[0.]*(n+1)
    for epoch in range(7):
        for a in data:
            x=[1.]+v890_input(a['f'],kind);err=v890_clip(v890_dot(w,x)-a['y']/V890_SCALE,3.)
            rate=.012/(1+epoch*.3)
            for j in range(len(w)):w[j]-=rate*(err*x[j]+(.015*w[j] if j else 0.))
    return dict(kind=kind,w=w)

def v890_fit_attention(data):
    # Small learned temporal attention pool + nonlinear hidden layer. No third-party dependencies.
    rng=random.Random(890);q=[0.,0.,0.,0.,.2];n=1+6+5;hidden=6
    w=[[rng.uniform(-.12,.12) for _ in range(n)] for _ in range(hidden)];v=[rng.uniform(-.12,.12) for _ in range(hidden)];b=0.
    for epoch in range(8):
        for a in data:
            f=a['f'];ctx,weights=v890_attention(q,f['seq']);x=[1.]+f['x']+ctx
            h=[math.tanh(v890_dot(row,x)) for row in w];pred=b+v890_dot(v,h);err=v890_clip(pred-a['y']/V890_SCALE,3.);rate=.014/(1+epoch*.22)
            dh=[err*v[i]*(1-h[i]**2) for i in range(hidden)]
            dc=[sum(dh[i]*w[i][1+6+j] for i in range(hidden)) for j in range(5)]
            dq=[sum(weight*(r[j]-ctx[j])*v890_dot(dc,[r[k]-ctx[k] for k in range(5)]) for weight,r in zip(weights,f['seq'])) for j in range(5)]
            q=[v890_clip(q[j]-rate*(dq[j]+.01*q[j]),3.) for j in range(5)]
            for i in range(hidden):
                for j in range(n):w[i][j]-=rate*(dh[i]*x[j]+.01*w[i][j])
                v[i]-=rate*(err*h[i]+.01*v[i])
            b-=rate*err
    return dict(kind='attention',q=q,w=w,v=v,b=b)

def v890_neighbors(model,f):
    # Training-only reference patterns; nearest distance in normalized price summary.
    return sorted(((sum((u-v)**2 for u,v in zip(f['x'],r[1])),r[0],r[2]) for r in model['refs']),key=lambda r:(r[0],r[1]))[:12]

def v890_predict(model,f):
    k=model['kind']
    if k=='flat':return 0.
    if k in ('linear','market'):y=v890_dot(model['w'],[1.]+v890_input(f,k))
    elif k=='attention':
        ctx,_=v890_attention(model['q'],f['seq']);x=[1.]+f['x']+ctx;y=model['b']+v890_dot(model['v'],[math.tanh(v890_dot(w,x)) for w in model['w']])
    elif k=='expert':return v890_predict(model['models'].get(f['regime'],model['base']),f)
    elif k=='similar':
        rr=v890_neighbors(model,f);w=[1/(.05+r[0]) for r in rr];return v890_clip(sum(r[2]*a for r,a in zip(rr,w))/sum(w),.2)
    elif k=='ensemble':return sum(w*v890_predict(m,f) for w,m in zip(model['weights'],model['models']))
    else:raise ValueError('unknown V8 model')
    return v890_clip(y*V890_SCALE,.2)

def v890_calibrate(model,data):
    residual=[a['y']-v890_predict(model,a['f']) for a in data]
    # Bounded empirical residual distribution for interval and directional probability.
    return [v890_quant(residual,i/100) for i in range(101)]

def v890_forecast(bundle,f):
    model=bundle['model'];r=bundle['residual'];pred=v890_predict(model,f);mid=pred+r[50]
    members=bundle.get('diagnostic_models') or (model['models'] if model['kind']=='ensemble' else [model])
    votes=[v890_predict(m,f) for m in members];p=(sum(pred+x>0 for x in r)+1)/(len(r)+2)
    return dict(point=mid,low=pred+r[10],high=pred+r[90],p=p,disagreement=max(votes)-min(votes),votes=[dict(model=m['kind'],ret=y) for m,y in zip(members,votes)])

def v890_metrics(bundle,data):
    out=[(a['y'],v890_forecast(bundle,a['f'])) for a in data];n=len(out)
    return dict(n=n,mae=sum(abs(y-p['point']) for y,p in out)/n,brier=sum((p['p']-(y>0))**2 for y,p in out)/n,coverage=sum(p['low']<=y<=p['high'] for y,p in out)/n,direction=sum((p['p']>=.5)==(y>0) for y,p in out)/n)

def v890_train(data,watermark,incumbent=None):
    # Hour-spaced origins; embargo across splits and after previously consumed holdout.
    data=sorted(data,key=lambda a:a['origin']);n=len(data)
    if n<180:return dict(reason='시간순 독립 표본 180개 대기',samples=n)
    a=data[int(n*.60)]['origin'];b=data[int(n*.80)]['origin'];test=[x for x in data if x['origin']>=b and x['origin']>watermark+V890_EMBARGO]
    if len(test)<30:return dict(reason='미사용 최종 검증 30개 대기',samples=n,new_test=len(test))
    test_start=test[0]['origin'];train=[x for x in data if x['origin']<a-V890_EMBARGO][-1800:];val=[x for x in data if a<=x['origin']<min(b,test_start)-V890_EMBARGO]
    if len(train)<100 or len(val)<30:return dict(reason='학습/검증 표본 부족',samples=n)
    linear=v890_fit_linear(train,'linear');models=[dict(kind='flat'),linear,v890_fit_attention(train)]
    experts={}
    for k in ('up','down','range'):
        subset=[x for x in train if x['f']['regime']==k]
        if len(subset)>=50:experts[k]=v890_fit_linear(subset,'linear')
    models.append(dict(kind='expert',models=experts,base=linear))
    stride=max(1,math.ceil(len(train)/240));similar=dict(kind='similar',refs=[[x['origin'],x['f']['x'],x['y']] for x in train[::stride]])
    models.append(similar)
    if sum(x['f']['coverage']>=3 for x in train)>=60 and sum(x['f']['coverage']>=3 for x in val)>=20:models.append(v890_fit_linear(train,'market'))
    def pack(m):return dict(model=m,residual=v890_calibrate(m,val))
    def rank(p):
        allm=v890_metrics(p,val);recent=v890_metrics(p,val[-max(15,len(val)//2):]);allm['recent_mae']=recent['mae'];allm['rank_mae']=.5*(allm['mae']+recent['mae']);return allm,p
    packs=[pack(m) for m in models];ranked=sorted([rank(p) for p in packs],key=lambda z:(z[0]['rank_mae'],z[0]['brier']))
    top=ranked[:3];weights=[1/max(z[0]['rank_mae'],1e-6) for z in top];total=sum(weights)
    ens=pack(dict(kind='ensemble',models=[z[1]['model'] for z in top],weights=[v/total for v in weights]));ranked.append(rank(ens));ranked.sort(key=lambda z:(z[0]['rank_mae'],z[0]['brier']))
    validation,winner=ranked[0];baseline=packs[0];metrics=v890_metrics(winner,test);base=v890_metrics(baseline,test);old=v890_metrics(incumbent,test) if incumbent else None
    # No strategy promotion based on price forecast; only model qualification. Strict comparison with same holdout.
    passed=bool(winner['model']['kind']!='flat' and metrics['mae']<base['mae'] and metrics['brier']<base['brier'] and .55<=metrics['coverage']<=.98 and (not old or (metrics['mae']<old['mae'] and metrics['brier']<=old['brier'])))
    bundle=dict(**winner,diagnostic_models=[z[1]['model'] for z in top],passed=passed,watermark=test[-1]['origin'],train_end=train[-1]['origin'],val_end=val[-1]['origin'],test_start=test_start,metrics=metrics,baseline=base,incumbent=old,validation=validation,similar=similar,train=len(train),val=len(val),competition=[dict(kind=p['model']['kind'],**m) for m,p in ranked],market_train=sum(x['f']['coverage']>=3 for x in train))
    return dict(reason='최종 검증 통과' if passed else '최종 검증 미통과 · 연구 전용',samples=n,bundle=bundle)

class Intelligence890:
    def __init__(self,c,path):
        self.c=c;self.db=c.db;self.path=str(path);self.models={};self.latest={};self.reports={};self.reason='확정봉 대기';self.error='';self.training=False;self.trained_at=None
        self.db.executescript('''CREATE TABLE IF NOT EXISTS v890_minute(start INTEGER PRIMARY KEY,c REAL NOT NULL);
CREATE TABLE IF NOT EXISTS v890_models(h INTEGER,watermark INTEGER,created INTEGER,passed INTEGER,payload TEXT,PRIMARY KEY(h,watermark));
CREATE TABLE IF NOT EXISTS v890_forecasts(origin INTEGER,h INTEGER,model INTEGER,issued INTEGER,ref REAL,point REAL,low REAL,high REAL,p REAL,disagreement REAL,regime TEXT,coverage INTEGER,eligible INTEGER,audit INTEGER,status TEXT,actual REAL,detail TEXT,PRIMARY KEY(origin,h));
CREATE INDEX IF NOT EXISTS v890_pending ON v890_forecasts(status,origin,h);
CREATE INDEX IF NOT EXISTS v890_audit ON v890_forecasts(h,model,audit,status);
''')
        for h in V890_H:
            row=self.db.execute('SELECT watermark,payload FROM v890_models WHERE h=? AND passed=1 ORDER BY watermark DESC LIMIT 1',(h,)).fetchone()
            if row:self.models[h]=(row[0],json.loads(row[1]))
            row=self.db.execute('SELECT watermark,payload FROM v890_models WHERE h=? ORDER BY watermark DESC LIMIT 1',(h,)).fetchone()
            if row:self.latest[h]=(row[0],json.loads(row[1]))
        self.db.commit()
    def archive(self,t):
        cut=t//60000*60000-60000
        self.db.execute('INSERT OR IGNORE INTO v890_minute SELECT start,c FROM trend565_bars WHERE tf=1 AND start<=? AND start>=? AND c>0',(cut,cut-30*86400000))
        self.db.execute('DELETE FROM v890_minute WHERE start<?',(cut-30*86400000,))
        self.db.execute('DELETE FROM v890_forecasts WHERE origin<?',(t-30*86400000,))
    @staticmethod
    def target(db,origin,h):
        end=origin+h*60000
        if h in (5,10):
            rr=db.execute('SELECT start,c FROM v890_minute WHERE start>=? AND start<? ORDER BY start',(origin,end)).fetchall()
            if len(rr)!=h or any(a!=origin+i*60000 or not math.isfinite(c) or c<=0 for i,(a,c) in enumerate(rr)):return None
            return rr[-1][1]
        rr=db.execute('SELECT start,c FROM v690_prices WHERE start>=? AND start<? ORDER BY start',(origin,end)).fetchall()
        if len(rr)!=h//3 or any(a!=origin+i*STEP or not math.isfinite(c) or c<=0 for i,(a,c) in enumerate(rr)):return None
        return rr[-1][1]
    def audit(self,h,mid):
        rr=self.db.execute("SELECT actual,point,low,high,p FROM v890_forecasts WHERE h=? AND model=? AND audit=1 AND status='settled' ORDER BY origin DESC LIMIT 100",(h,mid)).fetchall();n=len(rr)
        if not n:return dict(n=0,ready=False)
        mae=sum(abs(a-p) for a,p,l,u,q in rr)/n;base=sum(abs(a) for a,p,l,u,q in rr)/n;brier=sum((q-(a>0))**2 for a,p,l,u,q in rr)/n;cover=sum(l<=a<=u for a,p,l,u,q in rr)/n
        return dict(n=n,mae=mae,base_mae=base,brier=brier,coverage=cover,ready=bool(n>=40 and mae<base and brier<.25 and .55<=cover<=.98))
    def settle(self,t):
        for origin,h,ref in self.db.execute("SELECT origin,h,ref FROM v890_forecasts WHERE status='pending' AND origin+h*60000<=?",(t,)).fetchall():
            y=self.target(self.db,origin,h)
            if y is not None:self.db.execute("UPDATE v890_forecasts SET actual=?,status='settled' WHERE origin=? AND h=?",(y/ref-1,origin,h))
            elif t>=origin+h*60000+2*STEP:self.db.execute("UPDATE v890_forecasts SET status='gap' WHERE origin=? AND h=?",(origin,h))
    def step(self,s,t):
        self.db.execute('SAVEPOINT v890_step')
        try:
            self.archive(t);self.settle(s+STEP)
            if not(self.c.connected and self.c.acks and 0<=t-self.c.last<30000 and s+STEP<=t<s+2*STEP):self.reason='실시간 확정봉 대기'
            else:
                rows=self.db.execute('SELECT * FROM v690_prices WHERE start BETWEEN ? AND ? ORDER BY start',(s-V890_N*STEP,s)).fetchall();r=self.db.execute('SELECT payload FROM market790 WHERE start=?',(s,)).fetchone();f=v890_features(rows,json.loads(r[0]) if r else None)
                if not f:self.reason='연속 확정봉 13개 대기'
                else:
                    self.reason='예측 기록 중' if self.latest or self.models else 'AI 학습/최종검증 데이터 대기'
                    origin=s+STEP
                    for h in V890_H:
                        item=self.models.get(h) or self.latest.get(h)
                        if not item or t>=origin+h*60000:continue
                        mid,bundle=item
                        if origin<bundle['watermark']+V890_EMBARGO:continue
                        p=v890_forecast(bundle,f);neighbors=v890_neighbors(bundle['similar'],f);detail=dict(votes=p['votes'],similar=[dict(origin=r[1],distance=r[0],ret=r[2]) for r in neighbors[:5]],model=bundle['model']['kind'])
                        # Only hourly forecasts count in the nonoverlapping prospective audit.
                        audit=int(origin%V890_EMBARGO==0);eligible=int(h in self.models and self.audit(h,mid)['ready'])
                        self.db.execute('INSERT OR IGNORE INTO v890_forecasts VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',(origin,h,mid,t,rows[-1][4],p['point'],p['low'],p['high'],p['p'],p['disagreement'],f['regime'],f['coverage'],eligible,audit,'pending',None,json.dumps(detail,allow_nan=False)))
            self.db.execute('RELEASE v890_step');self.error=''
        except Exception as e:
            self.db.execute('ROLLBACK TO v890_step');self.db.execute('RELEASE v890_step');self.error=type(e).__name__+': '+str(e)[:140]
    def snapshot(self,cut,watermarks,incumbents):
        db=sqlite3.connect(self.path,timeout=15)
        try:
            db.execute('BEGIN');rows=db.execute('SELECT * FROM v690_prices WHERE start<? ORDER BY start',(cut,)).fetchall();m={a:json.loads(p) for a,p in db.execute('SELECT start,payload FROM market790 WHERE start<?',(cut,))};out={h:[] for h in V890_H}
            # Reuse validated daily archives, not synthetic data. Archived flow/depth features are not reconstructed.
            combined={r[0]:r for r in rows};oldest=cut-90*86400000;days=0
            for file in sorted((Path(self.path).parent/'auto556'/'days').glob('????-??-??.json')):
                try:
                    first=int(dt.datetime.fromisoformat(file.stem).replace(tzinfo=dt.timezone.utc).timestamp()*1000)
                    if first+AUTO_DAY<=oldest or first+AUTO_DAY>cut:continue
                    rr=auto_read(file);auto_check_day(rr,first);days+=1
                    for r in rr:
                        if oldest<=r[0]<cut:combined.setdefault(r[0],tuple(r[:6]))
                except (OSError,ValueError,TypeError,KeyError,IndexError):continue
            rows=sorted(combined.values());prices={r[0]:r[4] for r in rows}
            for i in range(V890_N,len(rows)):
                s=rows[i][0];origin=s+STEP
                if origin%V890_EMBARGO or origin+V890_EMBARGO>cut:continue
                f=v890_features(rows[i-V890_N:i+1],m.get(s))
                if not f:continue
                for h in V890_H:
                    if h in (5,10):y=self.target(db,origin,h)
                    else:
                        path=[prices.get(k) for k in range(origin,origin+h*60000,STEP)];y=path[-1] if all(v is not None and math.isfinite(v) and v>0 for v in path) else None
                    if y is not None:out[h].append(dict(origin=origin,f=f,y=y/rows[i][4]-1))
            db.close();db=None
            return {h:dict(v890_train(out[h],watermarks.get(h,0),incumbents.get(h)),cached_days=days,history_bars=len(rows)) for h in V890_H}
        finally:
            if db is not None:db.close()
    async def run(self):
        while True:
            try:
                self.training=True;t=now();self.archive(t);self.db.commit();cut=bucket(t)
                watermarks={h:v[0] for h,v in self.latest.items()};incumbents={h:v[1] for h,v in self.models.items()};held=set()
                for h,(mid,_) in self.models.items():
                    created=self.db.execute('SELECT created FROM v890_models WHERE h=? AND watermark=?',(h,mid)).fetchone()[0]
                    if t-created<96*3600000 and self.audit(h,mid)['n']<40:held.add(h);watermarks[h]=cut
                reports=await asyncio.to_thread(self.snapshot,cut,watermarks,incumbents)
                for h in held:reports[h]['reason']='현 모델 실시간 독립 평가 우선 (40회 또는 최대 96시간)'
                for h,r in reports.items():
                    b=r.get('bundle')
                    if b:
                        mid=b['watermark'];self.db.execute('INSERT OR IGNORE INTO v890_models VALUES(?,?,?,?,?)',(h,mid,now(),int(b['passed']),json.dumps(b,allow_nan=False)));self.latest[h]=(mid,b)
                        if b['passed']:self.models[h]=(mid,b)
                        self.db.execute('DELETE FROM v890_models WHERE h=? AND watermark NOT IN (SELECT watermark FROM v890_models WHERE h=? ORDER BY watermark DESC LIMIT 20) AND watermark!=coalesce((SELECT max(watermark) FROM v890_models WHERE h=? AND passed=1),-1)',(h,h,h))
                    self.reports[h]={k:v for k,v in r.items() if k!='bundle'}
                self.db.commit();self.trained_at=now();self.error=''
            except asyncio.CancelledError:raise
            except Exception as e:self.error=type(e).__name__+': '+str(e)[:140]
            finally:self.training=False
            await asyncio.sleep(21600)
    def state(self,t):
        forecasts=[];models=[]
        for h in V890_H:
            active=self.models.get(h) or self.latest.get(h);b=active[1] if active else {};last=self.latest.get(h);lastb=last[1] if last else {}
            models.append(dict(h=h,active=active[0] if active else None,kind=b.get('model',{}).get('kind'),passed=bool(h in self.models),train=b.get('train'),val=b.get('val'),market_train=b.get('market_train'),metrics=b.get('metrics'),baseline=b.get('baseline'),competition=b.get('competition'),last_test=lastb.get('metrics'),last_passed=lastb.get('passed'),report=self.reports.get(h,{}),audit=self.audit(h,active[0]) if active else dict(n=0,ready=False)))
            r=self.db.execute('SELECT origin,issued,ref,point,low,high,p,disagreement,regime,coverage,eligible,status,actual,detail FROM v890_forecasts WHERE h=? ORDER BY origin DESC LIMIT 1',(h,)).fetchone()
            if r:
                a,issued,ref,point,low,high,p,d,reg,cov,eligible,status,actual,detail=r;fresh=bool(t<a+h*60000 and self.c.connected and self.c.acks and 0<=t-self.c.last<30000)
                forecasts.append(dict(h=h,origin=a,target=a+h*60000,issued=issued,ref=ref,price=ref*(1+point),low=ref*(1+low),high=ref*(1+high),p=p,disagreement=d,regime=reg,coverage=cov,eligible=bool(eligible),fresh=fresh,status=status,actual=actual,detail=json.loads(detail)))
        # Compare only fresh predictions from the same origin, not stale or asynchronous paths.
        current=[x for x in forecasts if x['fresh']];origin=max((x['origin'] for x in current),default=None);current=[x for x in current if x['origin']==origin];votes=[x for x in current if x['p']>=.55 or x['p']<=.45];up=sum(x['p']>=.55 for x in votes);down=len(votes)-up
        consensus='혼조/의견 충돌' if up and down else '상승 우세 연구' if up>=2 else '하락 우세 연구' if down>=2 else '판단 보류'
        return dict(reason=self.reason,error=self.error,training=self.training,trained_at=self.trained_at,minute=self.db.execute('SELECT count(*) FROM v890_minute').fetchone()[0],models=models,forecasts=forecasts,consensus=consensus,up=up,down=down,origin=origin)

class Fusion892:
    """Causal signal filter. Direction probabilities are not TP probabilities."""
    WEIGHTS={5:1.,10:1.5,15:3.,30:2.,60:1.}
    def __init__(self,c):
        self.c=c;self.db=c.db
        self.db.execute("""CREATE TABLE IF NOT EXISTS fusion892(engine TEXT,start INTEGER,side INTEGER,score REAL,verified_score REAL,status TEXT,base_ok INTEGER,qualified INTEGER,detail TEXT,PRIMARY KEY(engine,start,side))""")
        self.db.execute('CREATE INDEX IF NOT EXISTS fusion892_status ON fusion892(engine,status,start)')
    def direction(self,s,t,side):
        origin=s+STEP;votes=[]
        if not (self.c.connected and self.c.acks and 0<=t-self.c.last<30000 and origin<=t<origin+STEP):return None,None,'stale',votes
        for h,mid,issued,p,d,eligible in self.db.execute("SELECT h,model,issued,p,disagreement,eligible FROM v890_forecasts WHERE origin=? AND status='pending'",(origin,)):
            if h not in self.WEIGHTS or not origin<=issued<=t<origin+h*60000 or not all(isinstance(v,(int,float)) and math.isfinite(v) for v in (p,d)) or not 0<=p<=1 or d<0:continue
            if d>.005:continue
            aligned=p if side==1 else 1-p
            active=self.c.intelligence890.models.get(h)
            verified=bool(eligible and active and active[0]==mid and self.c.intelligence890.audit(h,mid)['ready'])
            votes.append(dict(h=h,model=mid,p=aligned,weight=self.WEIGHTS[h],verified=verified))
        def mean(v):return sum(x['p']*x['weight'] for x in v)/sum(x['weight'] for x in v) if v else None
        def strong(v):return len(v)>=2 and any(x['h']==15 for x in v) and mean(v)>=.55 and not any(x['h'] in (10,15,30) and x['p']<=.45 for x in v)
        score=mean(votes);checked=[v for v in votes if v['verified']];vs=mean(checked)
        status='verified_agree' if strong(votes) and strong(checked) else 'research_agree' if strong(votes) else 'conflict' if any(v['p']<=.45 for v in votes) else 'insufficient' if len(votes)<2 or not any(v['h']==15 for v in votes) else 'neutral'
        return score,vs,status,votes
    def audit(self,engine,signature=None):
        # Compare the same prospective baseline cohort, not historical or other-engine trades.
        if engine=='v690':
            q="SELECT f.status,t.net,f.detail FROM fusion892 f JOIN v690_candidates c ON c.start=f.start AND c.side=f.side JOIN v690_trades t ON t.start=c.start AND t.policy=c.policy WHERE f.engine=? AND t.net IS NOT NULL"
        else:
            q="SELECT f.status,t.net,f.detail FROM fusion892 f JOIN independent567 t ON t.start=f.start AND t.side=f.side WHERE f.engine=? AND t.net IS NOT NULL"
        rows=self.db.execute(q,(engine,)).fetchall()
        if signature is not None:rows=[r for r in rows if self.signature(json.loads(r[2]))==signature]
        eligible=[r[1] for r in rows if r[0]=='verified_agree'];research=[r[1] for r in rows if r[0] in ('verified_agree','research_agree')];base=[r[1] for r in rows]
        avg=lambda a:sum(a)/len(a) if a else None
        return dict(base_n=len(base),base_net=avg(base),research_n=len(research),research_net=avg(research),verified_n=len(eligible),verified_net=avg(eligible),ready=bool(len(eligible)>=40 and len(base)>len(eligible) and avg(eligible)>0 and avg(eligible)>avg(base)))
    @staticmethod
    def signature(votes):return tuple(sorted((v['h'],v['model']) for v in votes))
    def record(self,engine,s,t,side,base_ok):
        r=self.db.execute('SELECT status,qualified,score FROM fusion892 WHERE engine=? AND start=? AND side=?',(engine,s,side)).fetchone()
        if r:return r
        score,vs,status,votes=self.direction(s,t,side)
        qualified=int(bool(base_ok and status=='verified_agree' and self.audit(engine)['ready']))
        self.db.execute('INSERT INTO fusion892 VALUES(?,?,?,?,?,?,?,?,?)',(engine,s,side,score,vs,status,int(base_ok),qualified,json.dumps(votes,allow_nan=False)))
        return status,qualified,score
    def state(self):
        recent=[dict(engine=e,start=a,side=b,score=p,verified_score=v,status=k,base_ok=bool(o),qualified=bool(q)) for e,a,b,p,v,k,o,q in self.db.execute('SELECT engine,start,side,score,verified_score,status,base_ok,qualified FROM fusion892 ORDER BY start DESC LIMIT 30')]
        return dict(audits={e:self.audit(e) for e in ('v690','independent')},recent=recent,counts=self.db.execute('SELECT engine,status,count(*) FROM fusion892 GROUP BY engine,status').fetchall())

class Collector:
    def __init__(self, path):
        self.db=sqlite3.connect(path)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('CREATE TABLE IF NOT EXISTS bars (start INTEGER PRIMARY KEY, o REAL,h REAL,l REAL,c REAL,volume REAL,buy REAL,sell REAL,delta REAL,trades INTEGER,book_imb REAL,book_n INTEGER,usable INTEGER,reason TEXT)')
        self.db.execute('CREATE TABLE IF NOT EXISTS price553_confirmed(start INTEGER PRIMARY KEY, source TEXT NOT NULL)')
        self.db.execute('CREATE TABLE IF NOT EXISTS tv58_alerts (id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER, text TEXT)')
        self.db.commit()
        self.ai=FlowAI(self.db)
        self.db.execute('CREATE TABLE IF NOT EXISTS flow510_bars (start INTEGER PRIMARY KEY, large_buy REAL NOT NULL, large_sell REAL NOT NULL, large_n INTEGER NOT NULL)')
        self.flow510=Flow510(self.db,'flow'); self.price510=Flow510(self.db,'price')
        self.depth519=Depth519(self.db); self.path519=Path519(self.db,self.flow510); self.notify519=Notify519(self.db); self.db.commit()
        self.storage_mounted=bool(os.path.ismount(Path(path).parent))
        self.bars={}; self.klines={}; self.book={}; self.seen=OrderedDict(); self.live={}; self.connected=False; self.start=0; self.last=0; self.error=''; self.alerts=[dict(at=a,text=x) for a,x in reversed(self.db.execute('SELECT at,text FROM tv58_alerts ORDER BY id DESC LIMIT 50').fetchall())]; self.acks=False
        self.recovery_error=""; self.recovery_last=None; self.recovery_blocked=None; self.reconnects=0; self.research530=Research530(self); self.pre533=Pretrained533(self.db); self.adv545=Advanced545(self.db); self.risk546=Risk546(self); self.confirm567=Confirm547(self); self.audit548=Audit548(self); self.roi554=Roi554(self); self.independent567=Independent551(self); self.exit560=ExitRisk560(self); self.a561=APlan561(self); self.trend565=Trend565(self); self.db.commit()
        self.external600=External600(self); self.platform690=Platform690(self,path); self.market790=Market790(self); self.intelligence890=Intelligence890(self,path); self.fusion892=Fusion892(self); self.auto556=Auto556(self,Path(path).parent)
        self.db.execute('CREATE TABLE IF NOT EXISTS migration567(id INTEGER PRIMARY KEY)')
        if self.db.execute('INSERT OR IGNORE INTO migration567 VALUES(1)').rowcount:
            self.db.execute("UPDATE notify519 SET status='expired' WHERE status='pending' AND kind!='test'")
        self.db.commit()
    def begin(self,t):
        self.reconnects+=1; self.market790.reset(); self.trend565.live_candles.clear(); self.depth519.reset(); self.connected=True; self.start=t; self.last=t; self.acks=False; self.live={}; self.bars.clear(); self.book.clear()
    def end(self): self.market790.reset(); self.depth519.reset(); self.connected=False; self.acks=False; self.bars.clear(); self.book.clear()
    def feed(self,m,t):
        self.last=t
        if m.get('op')=='subscribe':
            if m.get('success') is not True: raise ValueError('subscribe failed')
            self.acks=True; self.start=t
        topic=m.get('topic',''); data=m.get('data')
        if topic in (DEPTH,TICKER,LIQ):
            self.depth519.feed(m,t,self.start)
            if topic==DEPTH: self.research530.heat(t); self.market790.depth(t)
            if topic==LIQ:self.market790.liquidation(m,t)
            return
        if topic==TOPICS[0]:
            for d in data:
                ts=int(d['T']); ident=str(d['i']); qty=float(d['v']); price=float(d['p']); side=d['S']
                if ident in self.seen: continue
                if not (math.isfinite(qty) and math.isfinite(price) and qty>0 and price>0 and side in ('Buy','Sell')): raise ValueError('invalid trade')
                if abs(ts-t)>60000: continue
                self.seen[ident]=None
                if len(self.seen)>100000: self.seen.popitem(last=False)
                if ts>=self.start:
                    self.market790.trade(ts,price,qty,side)
                    a=self.bars.setdefault(bucket(ts),newbar()); a['buy' if side=='Buy' else 'sell']+=qty; a['trades']+=1
                    if qty*price>=LARGE_USDT:
                        a['large_buy' if side=='Buy' else 'large_sell']+=qty; a['large_n']+=1
                self.live.update(price=price,trade_ts=ts)
        elif topic==TOPICS[1]:
            if m.get('type')!='snapshot': raise ValueError('unexpected book type')
            bid,bq=map(float,data['b'][0]); ask,aq=map(float,data['a'][0]); ts=int(m.get('cts',m['ts']))
            if not all(math.isfinite(x) for x in (bid,bq,ask,aq)) or not (0<bid<=ask and bq>0 and aq>0): raise ValueError('invalid book')
            if abs(ts-t)>60000: return
            imb=(bq-aq)/(bq+aq)
            self.live.update(bid=bid,ask=ask,imb=imb,spread=(ask-bid)/((ask+bid)/2)*10000,book_ts=ts)
            if ts>=self.start: self.book.setdefault(bucket(ts),{})[ts//1000]=imb
        elif topic.startswith('kline.') and topic.endswith('.'+SYMBOL):
            tf=int(topic.split('.')[1])
            if tf in CHART_TFS:
                for k in data:
                    self.trend565.websocket(tf,k,t)
                    if tf==3 and k.get('confirm') is True:self.klines[int(k['start'])]=k
    def recovery_window(self,t):
        latest=self.db.execute('SELECT MAX(start) FROM bars').fetchone()[0]
        hi=bucket(t-45000)-STEP # give websocket close + processing grace before REST fallback
        lo=latest+STEP if latest is not None else hi
        if lo>hi:return None
        # Fetch from the oldest missing candle, not the newest, to preserve open position chronology.
        if all(a in self.klines for a in range(lo,min(hi,lo+199*STEP)+STEP,STEP)):return None
        return lo,min(hi,lo+199*STEP)
    def recover_cache610(self,t):
        w=self.recovery_window(t)
        if not w:return 0
        lo,hi=w;n=0
        for a,o,h,l,c,v in self.db.execute('SELECT start,o,h,l,c,v FROM trend565_bars WHERE tf=3 AND start BETWEEN ? AND ? ORDER BY start',(lo,hi)):
            if a not in self.klines and valid_ohlc(o,h,l,c) and math.isfinite(v) and v>=0:
                self.klines[a]=dict(start=a,open=o,high=h,low=l,close=c,volume=v,confirm=True,rest553=True);n+=1
        return n
    def accept_recovery(self,payload,lo,hi,t):
        candles=parse_rest553(payload,lo,hi,t)
        latest=self.db.execute('SELECT MAX(start) FROM bars').fetchone()[0]
        for a,k in candles.items():
            if latest is None or a>latest:self.klines.setdefault(a,k)
        self.recovery_last=t
        self.recovery_error='' if all((latest is not None and a<=latest) or a in self.klines for a in range(lo,hi+STEP,STEP)) else 'REST 봉 누락 · 순서 복구 대기'
    def recovery_state(self,t):
        latest=self.db.execute('SELECT MAX(start) FROM bars').fetchone()[0]
        return dict(last=latest,missing=max(0,(bucket(t-45000)-STEP-latest)//STEP) if latest is not None else None,rest=self.db.execute("SELECT count(*) FROM price553_confirmed WHERE source='rest'").fetchone()[0],price_only=self.db.execute('SELECT count(*) FROM price553_confirmed p JOIN bars b USING(start) WHERE b.usable=0').fetchone()[0],last_rest=self.recovery_last,error=self.recovery_error,reconnects=self.reconnects,reasons=self.db.execute('SELECT reason,count(*) FROM (SELECT reason FROM bars ORDER BY start DESC LIMIT 40) GROUP BY reason').fetchall())
    def flush(self,t):
        # Allow a 15-second arrival grace; compare aggregate size to exchange bar volume.
        for s,k in sorted(self.klines.items()):
            if t<s+STEP+15000: continue
            old=self.db.execute('SELECT MAX(start) FROM bars').fetchone()[0]
            if old is not None and s<=old:
                self.klines.pop(s,None);self.bars.pop(s,None);self.book.pop(s,None);continue
            if old is not None and s!=old+STEP:
                if self.recovery_blocked is None or self.recovery_blocked[0]!=old+STEP:self.recovery_blocked=(old+STEP,t)
                # Don't stall live operation forever if the REST endpoint is unavailable.
                if t-self.recovery_blocked[1]<15*60000:break
                self.recovery_error='복구 불가 공백 · 평가 제외 후 재개'
            self.recovery_blocked=None
            o,h,l,c,volume=[float(k[x]) for x in ('open','high','low','close','volume')]
            if not valid_ohlc(o,h,l,c) or not math.isfinite(volume) or volume<0:
                self.klines.pop(s,None);self.recovery_error='확정봉 값 오류 · REST 재요청';break
            a=self.bars.pop(s,newbar()); b=self.book.pop(s,{})
            volume=float(k['volume']); tot=a['buy']+a['sell']; reasons=[]
            if not self.connected or not self.acks or self.start>s: reasons.append('partial_session')
            if k.get('rest553'): reasons.append('rest_price_only')
            if len(b)<120: reasons.append('book_sparse')
            if abs(tot-volume)>max(0.00001,volume*0.001): reasons.append('volume_mismatch')
            values=[s,*[float(k[x]) for x in ('open','high','low','close','volume')],a['buy'],a['sell'],a['buy']-a['sell'],a['trades'],sum(b.values())/len(b) if b else None,len(b),int(not reasons),','.join(reasons) or 'checks_passed']
            old=self.db.execute('SELECT MAX(start) FROM bars').fetchone()[0]
            inserted=self.db.execute('INSERT OR IGNORE INTO bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',values).rowcount
            if inserted:
                self.db.execute('INSERT INTO price553_confirmed VALUES(?,?)',(s,'rest' if k.get('rest553') else 'ws'))
                self.db.execute('INSERT INTO flow510_bars VALUES(?,?,?,?)',(s,a['large_buy'],a['large_sell'],a['large_n']))
                self.depth519.settle(s,not reasons)
                if old is None or s>old:
                    self.ai.step(s); self.flow510.step(s); self.price510.step(s); self.path519.step(s)
                    self.research530.settle(s); self.research530.external(t,s); self.pre533.step(s); self.adv545.step(s,t); self.risk546.settle(s,t); self.audit548.safe(self.audit548.settle,s,t); self.roi554.step(s,t); self.exit560.settle(s); self.platform690.archive(s); self.market790.step(s,t); self.intelligence890.step(s,t); self.independent567.step(s,t); self.external600.step(s,t); self.platform690.safe_step(s,t); self.a561.safe(self.a561.settle,s)
                    if self.notify519.enabled and self.notify519.research:
                        r=self.path519.state(t,self.connected and self.acks and t-self.last<30000)[0]
                        if r['start']==s+STEP and r['p_up'] is not None:
                            self.notify519.enqueue('research','SmartMoney V5.19 연구용 방향 예측 | 15분 후 상승 %.1f%% | 모델 %s | TP/SL 승률 아님 · 자동 주문 없음'%(r['p_up']*100,r['winner']))
            self.db.commit(); del self.klines[s]
        self.depth519.prune(t)
        for d in (self.bars,self.book):
            for s in list(d):
                if s<t-3*STEP: del d[s]
    def preview550(self,t,connected):
        # Read-only rolling research forecasts; never feed the alert/verification pipeline.
        s=bucket(t)-STEP
        out=[]
        for name,model in [('기본 수급',self.ai),('가격',self.price510),('고급 수급',self.flow510)]:
            f=model.features(s) if connected else None
            n=model.m['n']
            out.append(dict(name=name,h=5,train=n,p=model.prob(f[1]) if f and n else None,target=s+6*STEP if f and n else None,status='연구용 · 미검증' if f and n else '초기 학습 대기' if f else '정상 입력 대기'))
        f=self.path519.features(s) if connected else None
        for h,m in self.path519.models.items():
            probs,rets=self.path519.predict(m,f[1]) if f and m['n'] else ([None]*3,[None]*3)
            for i,name in enumerate(self.path519.names):
                out.append(dict(name=name,h=h,train=m['n'],p=probs[i],target=s+(h+1)*STEP if probs[i] is not None else None,status='연구용 · 미검증' if probs[i] is not None else '초기 학습 대기' if f else '정상 입력 대기'))
        return out
    def state(self):
        t=now(); start=bucket(t); a=self.bars.get(start,newbar()); total=a['buy']+a['sell']
        n,u=self.db.execute('SELECT COUNT(*),COALESCE(SUM(usable),0) FROM bars').fetchone()
        rows=self.db.execute('SELECT start,c,delta,usable,reason FROM bars ORDER BY start DESC LIMIT 40').fetchall()
        ai=self.ai.state()
        if not (self.connected and self.acks and t-self.last<30000): ai.update(p_up=None,target=None)
        f=self.flow510.state(); q=self.price510.state()
        matched=f['audit']==q['audit'] and f['train']==q['train'] and f['audit']>=MIN_AUDIT
        ready=bool(matched and f['ready'] and f['brier']<q['brier'] and f['accuracy']>=q['accuracy'])
        if not ready or not (self.connected and self.acks and t-self.last<30000): f.update(p_up=None,target=None)
        f.update(price_brier=q['brier'],price_accuracy=q['accuracy'],ready=ready,status='수급 모델 비교 통과 (연구용)' if ready else '가격 모델 대비 미통과' if matched else '학습/검증 데이터 수집 중')
        recent=self.db.execute('SELECT start,o,c,volume,delta,usable FROM bars ORDER BY start DESC LIMIT 12').fetchall()
        cvd={}
        for k in (4,12):
            rr=recent[:k]
            if len(rr)==k and rr[0][0]==start-STEP and all(r[0]==rr[0][0]-i*STEP and r[5]==1 for i,r in enumerate(rr)):
                delta=sum(r[4] for r in rr); change=rr[0][2]/rr[-1][1]-1
                cvd[str(k)]=dict(delta=delta,return_pct=change*100,divergence='가격↑·델타↓' if change>0 and delta<0 else '가격↓·델타↑' if change<0 and delta>0 else '방향 일치/중립')
        connected=self.connected and self.acks and t-self.last<30000
        depth=self.depth519.state(t); paths=self.path519.state(t,connected)
        candles=self.db.execute('SELECT start,o,h,l,c,usable FROM bars ORDER BY start DESC LIMIT 80').fetchall()
        context=self.db.execute('SELECT at,text,context FROM tv519_context ORDER BY id DESC LIMIT 1').fetchone()
        return {'version':VERSION,'fusion892':self.fusion892.state(),'intelligence890':self.intelligence890.state(t),'market790':self.market790.state(t),'platform690':self.platform690.state(),'chart610':self.trend565.chart610(t),'diagnostics610':self.trend565.diagnostics610(t),'details610':self.external600.details610(),'price_ai610':q,'external600':self.external600.state(),'trend565':self.trend565.state(t),'a561':self.a561.state(),'exit560':self.exit560.state(),'auto556':self.auto556.state(),'roi554':self.roi554.state(t),'recovery553':self.recovery_state(t),'independent567':self.independent567.state(),'preview550':self.preview550(t,connected),'audit548':self.audit548.state(),'confirm567':self.confirm567.state(),'risk546':self.risk546.state(t),'adv545':self.adv545.state(t,connected),'pre533':self.pre533.state(t,connected),'research530':self.research530.state(t),'depth519':depth,'path519':paths,'candles519':candles,'tv519':dict(at=context[0],text=context[1],context=json.loads(context[2])) if context else None,'telegram519':self.notify519.state(),'flow510':f,'cvd510':cvd,'connected':self.connected and self.acks and t-self.last<30000,'last_ms':self.last,'error':self.error,'live':self.live,'bar':dict(a,delta=a['buy']-a['sell'],buy_pct=100*a['buy']/total if total else None,partial=self.start>start or not self.connected),'stored':n,'checks_passed':u,'rows':rows,'alerts':self.alerts[-10:],'ai':ai,'storage_mounted':self.storage_mounted,'volume_env':os.environ.get('RAILWAY_VOLUME_MOUNT_PATH','')}

async def recover553(c):
    blocked_until=0
    async with ClientSession(timeout=ClientTimeout(total=12)) as session:
        while True:
            try:
                t=now();c.recover_cache610(t);c.flush(t);w=c.recovery_window(t)
                if w and t>=max(blocked_until,c.trend565.rest_block_until):
                    lo,hi=w
                    async with session.get(REST_KLINE,params=dict(category='linear',symbol=SYMBOL,interval='3',start=lo,end=hi+STEP-1,limit=200)) as resp:
                        resp.raise_for_status();payload=await resp.json()
                    c.accept_recovery(payload,lo,hi,now())
                c.flush(now())
            except asyncio.CancelledError:raise
            except Exception as e:
                c.recovery_error=type(e).__name__+': '+str(e)[:140]
                if getattr(e,'status',None) in (403,429):
                    code=e.status;blocked_until=now()+(3600000 if code==403 else 60000);c.trend565.rest_block_until=max(c.trend565.rest_block_until,blocked_until);c.trend565.errors['REST']=f'{code} REST 제한 · 재요청 대기' 
            await asyncio.sleep(10)

async def collect(c):
    delay=1
    async with ClientSession() as session:
        while True:
            try:
                async with session.ws_connect(URL,heartbeat=20, max_msg_size=4*1024*1024) as ws:
                    c.begin(now()); await ws.send_json({'op':'subscribe','args':TOPICS}); ping=time.monotonic(); delay=1
                    while True:
                        try: m=await asyncio.wait_for(ws.receive(),timeout=5)
                        except asyncio.TimeoutError: m=None
                        if m is not None:
                            if m.type!=WSMsgType.TEXT: raise ConnectionError('socket closed')
                            c.feed(json.loads(m.data),now())
                        if time.monotonic()-ping>=20: await ws.send_json({'op':'ping'}); ping=time.monotonic()
                        if now()-c.last>35000: raise ConnectionError('stale stream')
                        c.flush(now())
                        if c.acks: c.error=''
            except asyncio.CancelledError: raise
            except Exception as e:
                c.error=type(e).__name__+': '+str(e)[:140]
            finally: c.end()
            await asyncio.sleep(delay); delay=min(60,delay*2)

PAGE='<!doctype html>\n<html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><meta name="color-scheme" content="dark"><meta name="theme-color" content="#10151e"><title>SmartMoney · V8.9.3</title>\n<style>\n:root{--bg:#10151e;--card:#181f2b;--line:#2a3443;--text:#edf2f9;--muted:#a0aec1;--teal:#41d7b4;--red:#ff7482;--amber:#f1be75;--blue:#86a9ff}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 -apple-system,BlinkMacSystemFont,system-ui,sans-serif;font-variant-numeric:tabular-nums}button,a{-webkit-tap-highlight-color:transparent}button{font:inherit;color:inherit;cursor:pointer}button:focus-visible,a:focus-visible{outline:2px solid var(--teal);outline-offset:3px}a{color:var(--teal);text-decoration:none}.wrap{max-width:1120px;margin:auto;padding:0 14px 24px}.top{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:16px 0 12px}.brand{display:flex;align-items:center;gap:10px;font-size:18px;font-weight:750;letter-spacing:-.5px}.logo{display:grid;place-items:center;background:#233c3c;color:var(--teal);width:34px;height:34px;border-radius:10px}.ver{font-size:11px;color:var(--muted);font-weight:500;letter-spacing:0}.status{font-size:11px;white-space:nowrap;color:var(--amber)}.status::before{content:\'●\';margin-right:5px}.good{color:var(--teal)!important}.bad{color:var(--red)!important}.warn{color:var(--amber)!important}.muted{color:var(--muted)}.nav{position:sticky;top:0;z-index:10;display:grid;grid-template-columns:repeat(5,1fr);background:var(--bg);border-bottom:1px solid var(--line);margin-bottom:14px;padding:3px 0;gap:1px}.nav button{background:none;border:0;border-bottom:2px solid transparent;color:var(--muted);padding:10px 1px;font-size:12px;white-space:nowrap}.nav button[aria-selected=true]{color:var(--teal);border-color:var(--teal);font-weight:750}.nav svg{display:block;margin:0 auto 4px;width:20px;height:20px;fill:none;stroke:currentColor;stroke-width:1.6;stroke-linecap:round;stroke-linejoin:round}.card{background:var(--card);border:1px solid var(--line);border-radius:15px;padding:15px;margin-bottom:12px;min-width:0}.card h2{font-size:15px;margin:0 0 12px;letter-spacing:-.3px}.head{display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:12px}.head h2{margin:0}.eyebrow{font-size:11px;letter-spacing:.06em;color:var(--muted);font-weight:600}.price{font-size:36px;font-weight:750;letter-spacing:-1.5px;line-height:1.2;margin:6px 0}.small{font-size:12px;color:var(--muted)}.note{font-size:11px;color:var(--muted);margin:12px 0 0;line-height:1.6}.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px}.metrics{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}.metric{background:#121923;border:1px solid #26303d;padding:11px;border-radius:10px;min-width:0}.metric .k{font-size:11px;color:var(--muted);margin-bottom:5px}.metric .v{font-weight:700;font-size:18px;overflow-wrap:anywhere;letter-spacing:-.4px}.metric .sub{font-size:11px;color:var(--muted);margin-top:3px}.row{display:flex;justify-content:space-between;align-items:baseline;gap:10px;padding:7px 0;border-bottom:1px solid #293341}.row:last-child{border:0}.row span:first-child{color:var(--muted);font-size:12px}.row strong{text-align:right;font-size:13px;overflow-wrap:anywhere}.pill{display:inline-block;border:1px solid var(--line);padding:3px 8px;border-radius:20px;color:var(--muted);font-size:11px;white-space:nowrap}.pill.good{border-color:#2d5b52;background:#1b3532}.pill.warn{border-color:#62503c;background:#352c24}.track{height:6px;background:#2c3644;border-radius:8px;overflow:hidden;margin:5px 0 12px}.fill{height:100%;background:var(--teal);border-radius:8px}.audit{background:var(--blue)}.progress-label{display:flex;justify-content:space-between;font-size:12px;color:var(--muted)}canvas{display:block;width:100%;height:230px;background:#121923;border-radius:10px}#heat{height:280px}#depth{height:140px}.splitbar{height:6px;display:flex;background:#303a48;border-radius:6px;overflow:hidden;margin:10px 0}.splitbar i{background:var(--teal)}.splitbar b{background:var(--red)}.table-wrap{overflow-x:auto}table{border-collapse:collapse;width:100%;font-size:12px;white-space:nowrap}th{font-weight:500;color:var(--muted);text-align:right;font-size:11px}th:first-child,td:first-child{text-align:left}td{text-align:right}td,th{padding:10px 5px;border-bottom:1px solid var(--line)}tbody tr:last-child td{border-bottom:0}.subhead{font-size:12px;color:var(--muted);margin:16px 0 5px}.empty{color:var(--muted);font-size:12px;padding:12px 0}.alert{padding:10px 0;border-bottom:1px solid var(--line);overflow-wrap:anywhere}.alert:last-child{border:0}.alert-head{display:flex;justify-content:space-between;gap:8px;margin-bottom:5px}.alert strong{font-size:15px}.alert p{margin:3px 0;font-size:12px;color:var(--muted)}.action{background:#233245;border:1px solid #36475c;border-radius:10px;padding:11px 14px;font-weight:600;width:100%;min-height:44px}.action:disabled{opacity:.45;cursor:default}.exports{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}.exports a{display:block;border:1px solid var(--line);background:#121923;border-radius:9px;padding:12px 9px;font-size:12px}.bottom{color:var(--muted);font-size:11px;padding:4px 0 16px;text-align:center}details{margin-top:10px}summary{cursor:pointer;color:var(--muted);font-size:12px;padding:9px 0}section[hidden]{display:none!important}.banner{font-size:12px;color:var(--amber);background:#342a24;padding:10px;border-radius:10px;margin-bottom:12px}.layout{display:grid;grid-template-columns:1fr;gap:0}@media(min-width:850px){.wrap{padding:0 24px 28px}.layout{grid-template-columns:minmax(0,1.5fr) minmax(0,1fr);gap:14px;align-items:start}.nav button{font-size:14px}.nav svg{display:inline-block;vertical-align:middle;margin:0 6px 0 0}.metrics{grid-template-columns:repeat(2,minmax(0,1fr))}canvas{height:320px}}@media(max-width:360px){.wrap{padding-left:10px;padding-right:10px}.card{padding:12px}.metric .v{font-size:16px}.brand{font-size:16px}}\n\nbody.public-view #settings .admin-only{display:none}body:not(.public-view) #settings .public-only{display:none}\n\n[data-legacy610]{display:none!important}body.showlegacy610 [data-legacy610]{display:block!important}\n.charttools610{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin:8px 0;color:var(--muted);font-size:12px}.charttools610 label{display:flex;align-items:center;gap:5px}.charttools610 select,.charttools610 button{background:var(--bg);color:var(--text);border:1px solid var(--line);border-radius:6px;padding:6px}.charttools610 input[type=range]{width:110px}#candles{height:420px;width:100%;touch-action:pan-y}#charttrade610{margin-top:8px}#chartdetail610{min-height:34px;overflow-wrap:anywhere}@media(max-width:600px){#candles{height:360px}.charttools610{gap:6px}.charttools610 select{max-width:90px}}\n\n#candles{touch-action:none;user-select:none;-webkit-user-select:none;cursor:grab;display:block}#candles:active{cursor:grabbing}.charttools610 button{min-height:36px;min-width:36px}.charttools610 button:disabled{opacity:.45}.charttools610 input[type=checkbox]{accent-color:var(--teal);width:18px;height:18px}.chartOptions891{margin:3px 0 8px}.chartOptions891 summary{cursor:pointer;color:var(--muted);font-size:12px}.chartStatus891{display:flex;justify-content:space-between;gap:8px;margin-bottom:7px;flex-wrap:wrap}.chartLock891{overflow:hidden}#chartPanel891.full891{position:fixed;z-index:9999;inset:0;margin:0;border-radius:0;overflow:auto;overscroll-behavior:contain;padding:max(12px,env(safe-area-inset-top)) max(12px,env(safe-area-inset-right)) max(16px,env(safe-area-inset-bottom)) max(12px,env(safe-area-inset-left));background:var(--card)}#chartPanel891.full891 #candles{height:max(280px,calc(100dvh - 265px))}#chartPanel891.full891 .price{font-size:clamp(22px,5vw,34px)}@media(max-width:600px){.charttools610{gap:5px}.charttools610 button{padding:5px 8px}#candles{height:390px}}\n</style></head><body><main class="wrap">\n<header class="top"><div class="brand"><span class="logo"><svg width="23" height="23" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 17l6-7 4 4 8-9M15 5h6v6"/></svg></span><div>SmartMoney <span class="ver" id="version610">V8.9.3</span></div></div><span id="connection" class="status">연결 확인 중</span></header>\n<nav class="nav" role="tablist" aria-label="대시보드 메뉴"><button role="tab" aria-selected="true" aria-controls="market" data-tab="market"><svg viewBox="0 0 24 24"><path d="M3 19V5m0 14h18M7 15l5-6 4 3 5-7"/></svg>시장</button><button role="tab" aria-selected="false" aria-controls="ai" data-tab="ai"><svg viewBox="0 0 24 24"><rect x="5" y="5" width="14" height="14" rx="3"/><path d="M9 2v3m6-3v3M9 19v3m6-3v3M2 9h3m-3 6h3m14-6h3m-3 6h3M9 12h6"/></svg>AI 분석</button><button role="tab" aria-selected="false" aria-controls="trades" data-tab="trades"><svg viewBox="0 0 24 24"><path d="M5 7h14l-4-4M19 17H5l4 4M19 7l-4 4M5 17l4-4"/></svg>모의매매</button><button role="tab" aria-selected="false" aria-controls="liquidity" data-tab="liquidity"><svg viewBox="0 0 24 24"><path d="M3 5h18M3 10h12M3 15h18M3 20h8"/></svg>유동성</button><button role="tab" aria-selected="false" aria-controls="settings" data-tab="settings"><svg viewBox="0 0 24 24"><circle cx="12" cy="12" r="3"/><path d="M12 2v3m0 14v3M2 12h3m14 0h3M5 5l2 2m10 10 2 2M5 19l2-2M17 7l2-2"/></svg>관리</button></nav>\n<div id="error" class="banner" hidden></div>\n<section id="market" role="tabpanel"><article class="card"><h2>V7.9 시장 분석 통합</h2><div id="market790summary"></div><details><summary>호가 · 대량 체결 · 거래소 비교 상세</summary><div id="market790detail"></div></details><p class="note">시장 분석 전용 · 규칙형 후보는 실제 매집/분산이나 미래 청산을 증명하지 않음 · 기존 AI 신호 조건 변경 없음</p></article><div class="layout"><div><article class="card" id="chartPanel891"><div class="head"><span class="eyebrow">BYBIT · BTCUSDT PERP</span><span class="pill">자체 차트</span></div><div class="price" id="price">—</div><div class="small" id="priceAge">마지막 체결 —</div><div style="height:13px"></div><div class="charttools610"><label>시간대 <select id="tf610"><option value="1">1분</option><option value="3" selected>3분</option><option value="5">5분</option><option value="15">15분</option><option value="60">1시간</option><option value="240">4시간</option></select></label><button id="zoomOut891" type="button" aria-label="축소">−</button><span id="zoomRead891">80봉</span><button id="zoomIn891" type="button" aria-label="확대">+</button><button id="reset610" type="button">현재</button><button id="full891" type="button" aria-pressed="false">전체 화면</button></div><details class="chartOptions891"><summary>표시 설정</summary><div class="charttools610"><label><input type="checkbox" id="smc610" checked> 구조·구역</label><label><input type="checkbox" id="signals610" checked> 진행 신호</label><label><input type="checkbox" id="history893"> 종료 거래 이력 (신호 켜짐)</label><label><input type="checkbox" id="forecast891" checked> AI 종가 예측</label></div></details><div class="small chartStatus891"><span id="chartMode891">실시간 위치</span><span id="forecastState891">유효 AI 예측 대기</span></div><canvas id="candles" aria-label="실시간 가격과 연구 신호 차트"></canvas><div id="chartdetail610" class="small">캔들 터치: OHLC · 드래그: 과거 이동 · 두 손가락: 확대/축소</div><div id="charttrade610"></div><div class="row"><span>확정봉 / 품질 통과</span><strong id="counts">—</strong></div><div class="note" id="chartnote">확정 캔들만 표시 · 흐린 캔들은 품질 미통과</div></article><article class="card" data-legacy610="1"><div class="head"><h2>최근 TradingView 신호</h2><span class="pill" id="tvbadge">수신 대기</span></div><div id="latest" >수신 대기</div><div class="note">A 대체 신호와 B 검증 신호 구분 · 표시 및 모의 연구 전용</div></article></div><div><article class="card"><div class="head"><h2>실시간 체결</h2><span class="pill">진행 중 3분봉</span></div><div id="flow" class="metrics"></div><div class="splitbar" id="buysplit"></div><div class="small" id="buyratio">—</div><div class="note" id="partial">현재 봉 집계이며 최종 학습값 아님</div></article><article class="card"><h2>수급 및 대량 체결</h2><div id="cvd" class="metrics"></div><div id="large"></div><div class="note">개별 공개 체결 10만 USDT 이상. 거래자 신원·전체 주문 크기는 알 수 없음.</div></article><article class="card"><h2>외부 AI · 15분 방향</h2><div id="quickai"></div><div class="note">상승/비상승 확률 · TP/SL 승률 아님</div></article></div></div></section>\n<section id="ai" role="tabpanel" hidden><article class="card"><h2>V8.9 통합 AI 예측 · 신호 연동</h2><div id="v890summary"></div><p class="note">예측 기준은 확정 3분봉 종가 · 5/10분은 실제 1분봉 확인 · 80% 경험적 종가 구간 · TP/SL 승률 아님 · 기존 신호 방향 승인에 직접 반영 · 자동 주문 없음</p><div id="v890path"></div><div id="v890forecasts"></div></article><article class="card"><h2>AI 모델 경쟁 및 독립 검증</h2><div id="v890models"></div><p class="note">시간순 학습/검증/미사용 최종검증 · 시간 간격 60분 · 실시간 독립 평가 40회 이상</p></article><article class="card"><h2>과거 유사 패턴 · 모델 의견</h2><div id="v890similar"></div></article><article class="card"><h2>V8.9.3 AI 융합 신호</h2><div id="fusion892"></div><p class="note">동일 확정봉 예측만 반영 · 15분 포함 2개 이상 · 방향 일치 점수 55% 이상 · 주요 시간대 반대 의견 시 보류 · 비교군 별도 유지 · 검증 승인에는 융합 종료 40회 및 비교 성과 우위 필요</p></article><article class="card"><h2>V6.9 통합 전략 연구</h2><div id="v690status"></div><p class="note">실제 체결 수급은 관측 여부 별도 표시 · 가격 모델은 가격만 학습 · 전부 모의매매 · 신규 최종검증 및 실시간 검증 통과 전 알림 없음</p></article><article class="card"><h2>전략 경쟁 · 백테스트 · 최종 검증</h2><div id="v690test"></div></article><article class="card"><h2>독립 정책 비교 · 실패 분석</h2><div id="v690fail"></div></article><article class="card"><h2>기존 V6.1 가격 기준 비교군</h2><div id="external600"></div><div id="scan610"></div><p class="note">가격 규칙 기반 연구용 모의매매 · AI 검증 및 기존 A/B와 별도 · 자동 주문 없음</p></article><article class="card"><h2>다중 시간대 추세 · V5.65</h2><div id="trend565"></div><div id="frames610"></div><p class="note">확정봉만 사용 · 추세/반전 규칙형 분류 · 독립 신호 후보 비교 · 검증 전</p></article><article class="card"><h2>서버 자동 학습 · Colab 불필요</h2><div id="auto556"></div><div id="learn610"></div><p class="note">과거 체결 일별 저장 · Logistic / 경량 부스팅 / MLP / 국면별 앙상블 경쟁 · 두 차례 시간순 재학습 · 실제 종료 시점 비중첩 평가 · 미사용 최종 구간에서만 자동 교체</p></article><article class="card"><h2>데이터 복구 및 수집 품질</h2><div id="recovery553"></div><p class="note">가격 복구는 모의 평가용. 체결·호가 누락은 AI 정상 표본으로 계산하지 않음.</p></article><article class="card"><h2>독립 AI · TP 선도달 확률</h2><div id="roi554"></div><p class="note">과거 검증과 실시간 검증은 별개. TP와 SL 동시 도달은 SL로 평가. 자동 주문 없음.</p></article><article class="card"><h2>즉시 예측 · 연구 전용</h2><p class="note">검증 전 참고값. 학습 표본 0개 또는 정상 입력 부족 시 표시하지 않음. 실제 알림 및 검증에는 미반영.</p><div id="preview550"></div></article><div class="layout"><div><article class="card"><h2>A 신호 외부 확인</h2><div id="confirm567"></div><h2>A 신호 성과 비교</h2><div id="audit548"></div><p class="note">공통 지연 진입 · 비용 0.095% · 120봉 · 겹친 표본 별도 집계. 후보 정책은 연구용이며 알림 조건을 바꾸지 않음. 현재 A 필터와 동일한 입력이 있는 독립 표본에서 후보를 비교.</p><p class="note">방향 일치 연구용 알림 · TP/SL 승률 아님. 확정봉 저장 후 판단. 미통과는 추가 알림 없음.</p></article><article class="card"><h2>V5.45 구목표 사전학습 · 참고 전용</h2><div id="adv545"></div><p class="note">실시간 실험 확률 · 기존 알림 미반영. 방향은 미래 종가, 매매는 비용 차감 순수익 여부. 검증 표본은 비중복.</p></article><article class="card"><h2>V5.35 바이비트 사전학습</h2><div id="pre533"></div><p class="note">과거 검증 미통과 모델도 실험값으로만 평가합니다. 이전 통과 모델은 유지하며 모두 기존 매매 신호·자동 주문에 미반영합니다.</p></article><article class="card"><h2>기존 수급 AI · V5.8</h2><div id="ai58"></div></article><article class="card"><h2>전문 수급 AI · V5.10</h2><div id="ai510"></div></article><article class="card"><h2>기간별 AI 경쟁 · V5.17</h2><div id="paths"></div><p class="note">가격·수급·주문장·기준 순서. 비중복 동일 표본에서 전체 및 최근 50회 성능 기준 통과 시 공개.</p></article></div><div><article class="card"><h2>통합 판단 AI · ROI15 V5.67</h2><div id="integrated"></div><div class="note">ROI15 TV 후보 TP 선도달 학습. 최소 학습 200, 비교 100, 후보 유지 70%, Brier·손익 검증 필요.</div></article><article class="card"><h2>영구 시장 기억</h2><div id="memory"></div><details><summary>실패 패턴 상세</summary><div id="failure"></div></details><div class="note">실제 수집 후 결과만 기록. 단·중·장기 적응률 .12/.04/.012이며 수년치 사전학습을 뜻하지 않음.</div></article></div></div></section>\n<section id="trades" role="tabpanel" hidden><article class="card"><h2>독립 연구 모의매매</h2><div id="trades610"></div><p class="note">가격 규칙형 · 수수료 0.095% 가정 · 실거래 없음</p></article><article class="card"><h2>A 신호 AI TP/SL · 50배</h2><div id="a561"></div><p class="note">원본 신호와 별도 자동 제안 · 시장 모델 전이 또는 규칙형 · 실제 주문 없음. 비교는 동일 진입의 비중첩 표본만 집계.</p></article><article class="card"><h2>V5.60 독립 AI 위험 감시</h2><div id="exit560"></div><p class="note">규칙 기반 경고 · 실제 손절 확률 아님 · 기존 TP/SL 변경 없음. 위험 경고 후 다음 전체 봉 시가의 가상 조기 종료를 비교합니다.</p></article><article class="card"><h2>AI 독립 신호 · 50배</h2><div id="independent553"></div><p class="note">TradingView 무관 · 연구용 · 기존 TV 정책과 별도. 10~20%는 목표 순ROI.</p></article><article class="card"><h2>V5.46 AI 리스크 관리</h2><div id="risk546"></div><p class="note">동일 TV 신호의 네 정책을 모의 비교. 초기 손절은 정책별 최대 0.30% 거리, 갭 손실은 더 클 수 있음. SL 변경은 관측 다음 전체 봉부터 적용. 실제 주문 및 계좌 연동 없음.</p></article><article class="card"><h2>ROI15 신호별 모의매매</h2><div id="tradeoverview" class="metrics"></div><div id="paper"></div><p class="note">수신 다음 3분봉 시가 · TP 0.395% / SL 0.250% / 비용 0.095% / 최대 120봉. 같은 봉 양쪽 도달은 SL 우선, 가격 복구 불가 공백 제외. 50배 증거금 기준 단순 합산 ROI(복리 아님), 실체결 아님.</p></article><article class="card"><h2>지정가 비교 · 15분 유효</h2><div id="limits"></div><p class="note">5·10·15bp 유리한 가격, 엄격한 관통 체결 가정. 체결 봉 TP 무시/SL 우선, 호가 대기열 미반영. 미체결 포함 후보당 50배 ROI 비교.</p></article><article class="card"><h2>최근 모의매매 기록</h2><div id="recent"></div></article></section>\n<section id="liquidity" role="tabpanel" hidden><div class="layout"><div><article class="card"><h2>실제 주문장 히트맵</h2><canvas id="heat" aria-label="실제 주문장 유동성 히트맵"></canvas><div class="row"><span>관측 상태</span><strong id="heatinfo">—</strong></div><div class="small"><span class="good">매수 청록</span> · <span class="warn">매도 주황</span> · 중간가 흰색</div><p class="note">1분 간격 50단계, 5 USDT 구간 합계. 밝을수록 잔량 많음. 최대 7일 보존. 숨겨진 주문이나 청산 지도 아님.</p></article><article class="card"><h2>50단계 주문장</h2><canvas id="depth" aria-label="5 20 50단계 호가 불균형"></canvas><div id="depthstats"></div><div class="note">표시 잔량 감소 추정은 실제 취소량과 다름.</div></article></div><div><article class="card"><h2>파생상품 · OI / 청산</h2><div id="deriv" class="metrics"></div><div class="note">현재 봉 청산은 수신 메시지 집계이며 누락 가능.</div></article></div></div></section>\n<section id="settings" role="tabpanel" hidden><div class="layout"><div><article class="card"><h2>서버 및 저장 상태</h2><div id="storage"></div><div id="rest610"></div><label class="small"><input type="checkbox" id="legacy610"> 이전 TradingView 기록 및 구형 메뉴 보기</label><p class="note public-only">조회는 로그인 없이 가능 · 모델 등록, CSV 백업, 연결 테스트는 관리자 전용</p><a class="public-only" href="/admin">관리자 로그인</a></article><article class="card admin-only"><h2>V5.60 TP 확률 모델 가져오기</h2><input id="roiFile" type="file" accept=".json,application/json"><button id="roiUpload">가져오기</button><p id="roiResult" class="note"></p></article><article class="card admin-only"><h2>V5.45 고급 모델 가져오기</h2><p class="note">V545_pretrained.json 선택. 기존 모델과 학습 기록 유지.</p><input id="advFile" type="file" accept=".json,application/json" style="max-width:100%;margin:12px 0"><button id="advUpload" class="btn" type="button">고급 모델 적용</button><p id="advResult" class="note" role="status"></p></article><article class="card admin-only"><h2>사전학습 모델 가져오기</h2><p class="note">V5.33/34 호환 JSON을 선택하세요. 이전 통과 모델과 검증 기록은 보존합니다.</p><input id="preFile" type="file" accept=".json,application/json" style="max-width:100%;margin:12px 0"><button id="preUpload" class="btn" type="button">모델 적용</button><p id="preResult" class="note" role="status"></p></article><article class="card"><h2>텔레그램</h2><div id="telegram"></div><button class="action admin-only" id="tgtest" disabled>연결 테스트 보내기</button><div class="note" id="tgresult" role="status"></div><p class="note">Railway Variables에서 봇 토큰·채팅 ID 설정. 5분 지난 대기 알림은 폐기.</p></article></div><div><article class="card admin-only"><h2>데이터 백업 · CSV</h2><div class="exports" id="exports"></div></article><article class="card"><h2>최근 웹훅 수신 기록</h2><div id="alerts"></div></article></div></div></section>\n<footer class="bottom">SmartMoney V5.65 · 모의 연구 전용 · 자동 주문 없음 <span id="updated"></span></footer></main>\n<script>\n\'use strict\';\nconst $=id=>document.getElementById(id), esc=v=>String(v??\'—\').replace(/[&<>"\']/g,c=>({\'&\':\'&amp;\',\'<\':\'&lt;\',\'>\':\'&gt;\',\'"\':\'&quot;\',"\'":\'&#39;\'}[c])), num=(v,n=2)=>v==null||!Number.isFinite(Number(v))?\'—\':Number(v).toLocaleString(\'en-US\',{minimumFractionDigits:n,maximumFractionDigits:n}), count=v=>num(v,0), pct=(v,n=1)=>v==null?\'—\':num(v*100,n)+\'%\', unit=(v,u,n=2)=>v==null?\'—\':num(v,n)+\' \'+u, sign=v=>v==null?\'\':v>0?\'good\':v<0?\'bad\':\'\', time=t=>t?new Date(t).toLocaleTimeString(\'en-GB\',{timeZone:\'Asia/Seoul\',hour:\'2-digit\',minute:\'2-digit\',second:\'2-digit\',hour12:false}):\'—\', date=t=>t?new Date(t).toLocaleString(\'ko-KR\',{timeZone:\'Asia/Seoul\',hour12:false}):\'—\';\nconst names={A_direct:\'A 직접\',A_relay:\'A 대체\',B_verified:\'B 검증\',TV_pool:\'TV 기준\',external:\'외부 AI\',integrated:\'통합 AI\',limit_market:\'다음 시가\',limit_5bp:\'0.05%\',limit_10bp:\'0.10%\',limit_15bp:\'0.15%\',price:\'가격\',flow:\'수급\',depth:\'주문장\',short:\'단기\',medium:\'중기\',long:\'장기\',\'24h\':\'최근 24시간\',\'30d\':\'최근 30일\',all:\'전체\',up:\'상승\',down:\'하락\',flat:\'횡보\',missing:\'수급 없음\',waiting:\'대기\',open:\'진행\',TP:\'익절\',SL:\'손절\',timeout:\'시간 초과\',gap:\'공백\',unfilled:\'미체결\'};\nconst nm=k=>names[k]||k||\'—\', set=(id,v)=>$(id).textContent=v, html=(id,v)=>$(id).innerHTML=v, metric=(k,v,c=\'\',sub=\'\')=>`<div class="metric"><div class="k">${esc(k)}</div><div class="v ${c}">${esc(v)}</div>${sub?`<div class="sub">${esc(sub)}</div>`:\'\'}</div>`, row=(k,v,c=\'\')=>`<div class="row"><span>${esc(k)}</span><strong class="${c}">${esc(v)}</strong></div>`, pill=(v,c=\'\')=>`<span class="pill ${c}">${esc(v)}</span>`, progress=(k,v,m,a=false)=>`<div class="progress-label"><span>${esc(k)}</span><span>${count(v)} / ${count(m)}</span></div><div class="track" role="progressbar" aria-label="${esc(k)}" aria-valuenow="${Math.min(m,Math.max(0,v||0))}" aria-valuemin="0" aria-valuemax="${m}"><div class="fill ${a?\'audit\':\'\'}" style="width:${Math.min(100,Math.max(0,(v||0)/m*100))}%"></div></div>`, empty=(s=\'데이터 수집 중\')=>`<div class="empty">${esc(s)}</div>`;\nfunction table(headers,rows){return rows.length?\'<div class="table-wrap"><table><thead><tr>\'+headers.map(h=>`<th>${esc(h)}</th>`).join(\'\')+\'</tr></thead><tbody>\'+rows.map(r=>\'<tr>\'+r.map(v=>`<td>${esc(v)}</td>`).join(\'\')+\'</tr>\').join(\'\')+\'</tbody></table></div>\':empty()}\nfunction learner(a,flow=false){return pill(a.status||\'대기\',a.ready?\'good\':\'warn\')+`<div style="height:12px"></div>`+progress(\'학습\',a.train,a.min_train||200)+progress(\'순차 검증\',a.audit,a.min_audit||100,true)+row(\'15분 뒤 상승\',pct(a.p_up))+row(\'15분 뒤 비상승\',pct(a.p_up==null?null:1-a.p_up))+row(\'예측 목표 시각\',date(a.target))+row(\'방향 적중률\',pct(a.accuracy))+row(\'Brier AI / 기준\',num(a.brier,4)+\' / \'+num(a.baseline_brier,4))+(flow?row(\'가격 모델 Brier\',num(a.price_brier,4))+row(\'가격 모델 적중률\',pct(a.price_accuracy)):\'\')+row(\'공백 제외\',count(a.gaps))}\nfunction alertCard(a,context){const raw=a.text||\'\',side=/SHORT|숏/.test(raw)?\'SHORT\':/LONG|롱/.test(raw)?\'LONG\':\'신호\',type=(!raw.includes(\'ROI567\')&&!/^V4\\.27/.test(raw))?\'구목표 기록\':/대체/.test(raw)?\'A 대체\':/^V4\\.27/.test(raw)?\'B 신호\':\'A 신호\';return `<div class="alert"><div class="alert-head"><strong class="${side===\'LONG\'?\'good\':side===\'SHORT\'?\'bad\':\'\'}">${side} · ${type}</strong><span class="small">${esc(time(a.at))} KST</span></div><p>${esc(raw)}</p>${context?`<p>${esc(context.agreement||\'\')} ${context.p_up==null?\'\':\' · 외부 상승 \'+esc(pct(context.p_up))}</p><p>${esc(context.research530?.decision||\'\')}</p>`:\'\'}</div>`}\nlet state=null, active=\'market\', lastGood=0, busy=false;\nfunction render790(s){const z=s.market790||{},a=z.latest||{},d=z.depth||{},x=z.cross||{},k=x.ticker||{},tr=x.trades||{},tf=(s.trend565||{}).context||{},frames=tf.frames||{},f=Object.entries(frames).filter(y=>y[1]),dir=v=>v>0?\'상승\':v<0?\'하락\':\'혼조\';\nconst fmt=(v,n=2)=>v==null?\'—\':num(v,n),pr=v=>v==null?\'—\':pct(v),at=v=>v==null?\'—\':date(v),join=v=>(v||[]).join(\' / \')||\'없음\';\nconst w={\'3\':1,\'5\':1,\'15\':2,\'60\':3,\'240\':4},weight=f.reduce((n,y)=>n+(w[y[0]]||1),0),score=f.length>=2?f.reduce((n,y)=>n+(w[y[0]]||1)*y[1].direction,0)/weight:null;\nhtml(\'market790summary\',row(\'확정봉 분석\',z.error||a.status||\'확정봉 대기\')+row(\'분석 시각\',at(a.start==null?null:a.start+180000)+(z.latest_fresh?\' · 최신\':\' · 이전 / 대기\'))+row(\'시장 구조 통합\',score==null?\'2개 이상 시간대 대기\':dir(Math.abs(score)<.3?0:score)+\' · \'+pr(Math.abs(score))+\' 방향 일치 점수 (확률 아님)\')+row(\'정상 시간대\',f.length+\' / 5\')+row(\'관측 패턴\',z.latest_fresh?join(a.labels):\'최신 분석 대기\')+row(\'이상 움직임\',z.latest_fresh?join(a.anomaly):\'최신 분석 대기\')+row(\'3분 실제 체결 델타 비율\',z.latest_fresh?pr(a.flow):\'—\')+row(\'12분 실제 체결 델타 비율\',z.latest_fresh?pr(a.flow12):\'—\')+row(\'OI 12분 변화 / 펀딩\',z.latest_fresh?pr(a.oi_change)+\' / \'+pr(a.funding):\'—\')+row(\'실제 보고 청산 (롱 / 숏 BTC)\',z.latest_fresh&&a.liquidations?fmt(a.liquidations.long,3)+\' / \'+fmt(a.liquidations.short,3):\'관측 품질 대기\')+row(\'유동성 위치 후보\',z.latest_fresh&&a.zones?.length?a.zones.map(v=>v.side+\' \'+fmt(v.low)+\'~\'+fmt(v.high)+\' (\'+v.touches+\'회)\').join(\' / \'):\'없음 / 대기\')+row(\'거래소 중간가 차이 (Bybit−OKX)\',x.premium_bps==null?\'동시 신선 호가 대기\':fmt(x.premium_bps,2)+\' bps\'));\nhtml(\'market790detail\',row(\'호가 불균형 5 / 20 / 50단계\',pr(d.imb5)+\' / \'+pr(d.imb20)+\' / \'+pr(d.imb50))+row(\'최대 매수벽 / 매도벽\',fmt(d.bid_wall)+\' / \'+fmt(d.ask_wall))+row(\'벽 지속 관측 비율\',pr(d.bid_wall_persistence)+\' / \'+pr(d.ask_wall_persistence)+\' · \'+(d.wall_samples||0)+\'표본\')+row(\'5개 호가 집중 구간 (매수 / 매도)\',d.bid_zone&&d.ask_zone?d.bid_zone.slice(0,2).map(v=>fmt(v)).join(\'~\')+\' / \'+d.ask_zone.slice(0,2).map(v=>fmt(v)).join(\'~\'):\'—\')+row(\'확정봉 대량 체결 수 / 순비중\',z.latest_fresh?fmt(a.large_n,0)+\' / \'+pr(a.whale):\'—\')+row(\'대량 체결 기준\',\'개별 100,000 USDT 이상 · 최근 최대 40개\')+table([\'시각\',\'공격 방향\',\'가격\',\'USDT\'],(z.whales||[]).slice(0,10).map(v=>[at(v[0]),v[1]===\'Buy\'?\'매수\':\'매도\',fmt(v[2]),fmt(v[4],0)]))+row(\'최근 60분 보고 청산 분포\',\'파산가격 100 USDT 구간 · 수집된 사건만\')+table([\'보고 가격 구간\',\'청산 포지션\',\'BTC\',\'건수\'],(z.liq_bands||[]).map(v=>[fmt(v[0],0)+\'~\'+fmt(v[0]+100,0),v[1]===\'Buy\'?\'롱\':\'숏\',fmt(v[2],3),v[3]]))+row(\'OKX 중간가 / 신선 시각\',fmt(k.mid)+\' / \'+at(k.ts))+row(\'OKX 최근 체결 표본 불균형\',tr.n?pr(tr.ratio)+\' · \'+tr.n+\'건 · 계약수 기준 / \'+at(tr.first)+\'~\'+at(tr.ts):\'신선 표본 없음\')+row(\'OKX 오류\',Object.entries(x.errors||{}).map(y=>y.join(\': \')).join(\' / \')||\'없음\')+row(\'OKX 재요청 가능 시각\',Object.entries(x.next||{}).map(y=>y[0]+\' \'+at(y[1])).join(\' / \')||\'정상 주기\')+table([\'시간대\',\'EMA\',\'구조\',\'BOS\',\'CHoCH\'],f.map(y=>[y[0]+\'분\',dir(y[1].direction),dir(y[1].structure),dir(y[1].bos),dir(y[1].choch)]))+table([\'확정봉 시작\',\'관측 패턴\',\'이상\'],(z.history||[]).map(v=>[at(v.start),join(v.labels),join(v.anomaly)])));\n}\nfunction renderMarket(s){render790(s);const l=s.live||{},b=s.bar||{},d=s.cvd510||{},p=(s.path519||[]).find(x=>x.h===5)||{};set(\'price\',num(l.price)+\' USDT\');set(\'priceAge\',\'마지막 체결 \'+date(l.trade_ts)+\' KST\'+(s.connected?\'\':\' · 이전 수치\'));set(\'counts\',count(s.stored)+\' / \'+count(s.checks_passed)+\'봉\');html(\'flow\',metric(\'매수 체결\',unit(b.buy,\'BTC\'),\'good\')+metric(\'매도 체결\',unit(b.sell,\'BTC\'),\'bad\')+metric(\'체결 델타\',unit(b.delta,\'BTC\'),sign(b.delta))+metric(\'최우선 호가 불균형\',pct(l.imb),sign(l.imb),\'스프레드 \'+unit(l.spread,\'bps\',3)));const r=b.buy_pct;html(\'buysplit\',r==null?\'\':`<i style="width:${Math.max(0,Math.min(100,r))}%"></i><b style="flex:1"></b>`);set(\'buyratio\',r==null?\'체결 대기\':\'매수 \'+num(r,1)+\'% · 매도 \'+num(100-r,1)+\'%\');set(\'partial\',(b.partial?\'부분 수집 봉 · \':\'진행 중 봉 · \')+\'최종 학습값 아님\');html(\'cvd\',[4,12].map(k=>metric(k*3+\'분 CVD\',unit(d[k]?.delta,\'BTC\'),sign(d[k]?.delta),d[k]?.divergence||\'연속 확정봉 대기\')).join(\'\'));html(\'large\',row(\'대량 매수\',unit(b.large_buy,\'BTC\'),\'good\')+row(\'대량 매도\',unit(b.large_sell,\'BTC\'),\'bad\')+row(\'대량 체결 건수\',count(b.large_n)));const tv=s.tv519;set(\'tvbadge\',tv?\'웹훅 수신\':\'수신 대기\');html(\'latest\',tv?alertCard(tv,tv.context):empty(\'TradingView 신호 수신 대기\'));html(\'quickai\',pill(p.p_up==null?\'검증/예측 대기\':\'검증된 방향 예측\',p.p_up==null?\'warn\':\'good\')+row(\'상승 확률\',pct(p.p_up))+row(\'예상 종가\',unit(p.price,\'USDT\'))+row(\'목표 시각\',date(p.target))+progress(\'학습\',p.train,200)+progress(\'검증\',p.audit,100,true));drawCandles(s)}\nfunction renderPre533(s){const p=s.pre533||{};if(!p.installed){html(\'pre533\',pill(\'모델 파일 대기\',\'warn\')+row(\'다음 단계\',\'관리 탭에서 JSON 가져오기\'));return}html(\'pre533\',row(\'최근 등록 데이터\',count(p.days)+\'일\')+row(\'최근 학습 종료 (KST)\',date(p.end))+ (p.models||[]).map(m=>`<div class="subhead">${m.h*3}분 · ${esc(nm(m.kind))} · ${count(m.days)}일 ${pill(m.role===\'challenger\'?\'미통과 · 실험 전용\':m.role===\'retained\'?\'이전 통과 모델 유지\':m.ready?\'실시간 검증 통과\':\'과거 검증 통과 · 연구용\',m.ready?\'good\':\'warn\')}</div>`+row(\'학습 종료 (KST)\',date(m.end))+row(\'과거 학습 표본\',count(m.train))+row(\'최종 과거 Brier / 기준\',num(m.test.brier,4)+\' / \'+num(m.test.base_brier,4))+row(\'최종 과거 방향 적중률\',pct(m.test.accuracy))+row(\'최종 과거 기준 적중률\',pct(m.test.base_accuracy))+row(m.role===\'challenger\'?\'미검증 실험값 (신호 미반영)\':\'현재 상승 확률 (연구용)\',pct(m.role===\'challenger\'?m.research_p_up:m.p_up))+row(\'예측 목표 시각\',date(m.target))+progress(\'실시간 독립 검증\',m.audit,100,true)+row(\'실시간 Brier / 기준\',num(m.brier,4)+\' / \'+num(m.base_brier,4))+row(\'실시간 방향 적중률\',pct(m.accuracy))).join(\'\'))}\n$(\'preUpload\').addEventListener(\'click\',async()=>{const file=$(\'preFile\').files[0];if(!file){set(\'preResult\',\'JSON 파일을 선택하세요.\');return}if(file.size>32768){set(\'preResult\',\'파일 크기 초과\');return}if(!confirm(\'사전학습 모델을 가져올까요? 기존 온라인 학습은 유지됩니다. 새 버전의 실시간 검증은 별도로 시작합니다.\'))return;const b=$(\'preUpload\');b.disabled=true;try{const r=await fetch(\'/api/pretrain533\',{method:\'POST\',headers:{\'Content-Type\':\'application/json\',\'X-SmartMoney-Import\':\'1\'},body:await file.text()});const j=await r.json();set(\'preResult\',r.ok?\'적용 완료 · 과거 검증 통과 \'+j.passed+\'/4\'+(j.unchanged?\' · 기존 모델 유지\':\'\'):j.error||\'가져오기 실패\');}catch(e){set(\'preResult\',\'가져오기 실패\')}finally{b.disabled=false}});\nfunction render545(s){let ms=s.adv545?.models||[];const label=t=>t.startsWith(\'dir\')?Number(t.slice(3))*3+\'분 상승\':t===\'long\'?\'롱 순수익\':t===\'short\'?\'숏 순수익\':t.replace(\'long\',\'롱\').replace(\'short\',\'숏\').replace(\'_fill\',\' 체결 \').replace(\'_win\',\' 순수익 \' )+\'bp\';let main=ms.filter(m=>!m.task.includes(\'_\')), limits=ms.filter(m=>m.task.includes(\'_\'));const one=m=>`<div class="subhead">${esc(label(m.task))} · ${esc(m.name)} ${pill(m.drift?\'최근 성능 악화\':m.ready?\'실시간 비교 통과\':m.passed?\'과거 통과 · 연구용\':\'미통과 · 실험\',m.ready?\'good\':\'warn\')}</div>`+row(\'현재 확률 (연구용)\',pct(m.p))+row(\'과거 학습 / 기간\',count(m.train)+\' / \'+m.days+\'일\')+row(\'과거 Brier / 기준\',num(m.test.brier,4)+\' / \'+num(m.test.base_brier,4))+row(\'과거 적중률 / 기준\',pct(m.test.accuracy)+\' / \'+pct(m.test.base_accuracy))+progress(\'실시간 독립 검증\',m.audit,100,true)+row(\'실시간 Brier / 기준\',num(m.brier,4)+\' / \'+num(m.base_brier,4))+row(\'실시간 적중률\',pct(m.accuracy))+row(\'적응 보정 확률 (실험)\',pct(m.adapt_p))+row(\'보정 / 원본 Brier\',num(m.adapt_brier,4)+\' / \'+num(m.adapt_frozen_brier,4))+row(\'보정 학습 표본\',count(m.adapt_n))+(m.policy?.threshold!=null?row(\'과거 정책 검증\',m.policy_passed?\'통과 · 연구용\':\'미통과\')+row(\'정책 기준 확률\',pct(m.threshold))+row(\'실시간 정책 표본 / 평균\',count(m.policy_n)+\' / \'+pct(m.policy_net,3)):\'\');html(\'adv545\',ms.length?main.map(one).join(\'\')+(limits.length?\'<details><summary>지정가 체결 및 순수익 모델</summary>\'+limits.map(one).join(\'\')+\'</details>\':\'\'):empty(\'고급 사전학습 파일 대기\'))}\n$(\'advUpload\').addEventListener(\'click\',async()=>{let f=$(\'advFile\').files[0];if(!f||f.size>4000000){set(\'advResult\',\'JSON 파일을 선택하세요 (4MB 이하).\');return}let b=$(\'advUpload\');b.disabled=true;try{let r=await fetch(\'/api/advanced545\',{method:\'POST\',headers:{\'Content-Type\':\'application/json\',\'X-SmartMoney-Import\':\'1\'},body:await f.text()});let j=await r.json();set(\'advResult\',r.ok?\'등록 완료 · 과거 비교 통과 \'+j.passed+\'/\'+j.total:j.error||\'등록 실패\');}catch(e){set(\'advResult\',\'등록 실패\')}finally{b.disabled=false}});\nfunction renderAudit548(s){const z=s.audit548||{};const metric=(n,m)=>row(n,(m?.n||0)+"회 · "+pct(m?.win)+" · "+pct(m?.avg));html("audit548",metric("전체 A · 승률 · 평균 순익",z.all)+metric("외부 통과",z.passed)+metric("보류",z.held)+row("독립 표본",count(z.independent||0)+" / 100")+row("공백 / 지연",count(z.status?.gap||0)+" / "+count(z.status?.late||0))+row("평가 오류",z.error||"없음")+row("자동 후보 (실험)",(z.shadow?.latest?.filter||"current")+" / "+(z.shadow?.latest?.policy||"fixed"))+row("후보 선택용 이전 표본",count(z.shadow?.latest?.train_filter||0)+" / "+count(z.shadow?.latest?.train_risk||0))+metric("자동 후보 순익",z.shadow?.accepted)+metric("같은 진입 고정 TP/SL",z.shadow?.same_entries_fixed)+"<div class=\'subhead\'>필터 후보 (실험)</div>"+(z.filters||[]).map(m=>metric(m.name,m)).join("")+"<div class=\'subhead\'>공통 독립 TP/SL 정책 (실험)</div>"+(z.policies||[]).map(m=>metric(m.name+" "+pct(m.tp)+" / "+pct(m.sl),m)).join(""));}\nfunction renderConfirm(s){renderAudit548(s);const z=s.confirm567||{},r=z.latest,c=z.counts||{};html(\'confirm567\',row(\'확인 모드\',!z.enabled?\'꺼짐\':z.strict?\'실시간 검증 필수\':\'과거 검증 허용 · 연구용\')+row(\'추가 알림 등록\',count(c.queued||0))+row(\'신규 알림 전송 성공 / 실패\',count(z.delivery?.sent||0)+\' / \'+count((z.delivery?.failed||0)+(z.delivery?.expired||0)))+row(\'신규 알림 전송 대기\',count(z.delivery?.pending||0))+row(\'보류 / 대기\',count(c.held||0)+\' / \'+count(c.pending||0))+(r?row(\'최근 A 신호\',(r.side===1?\'LONG\':\'SHORT\')+\' · \'+date(r.at))+row(\'판정\',r.reason)+row(\'12분 체결 델타\',r.detail?.imb==null?\'—\':pct(r.detail.imb)):\'\'));}\n$(\'roiUpload\').addEventListener(\'click\',async()=>{const f=$(\'roiFile\').files[0];if(!f||f.size>4000000){set(\'roiResult\',\'JSON 선택 (4MB 이하)\');return}const b=$(\'roiUpload\');b.disabled=true;try{const r=await fetch(\'/api/roi554\',{method:\'POST\',headers:{\'Content-Type\':\'application/json\',\'X-SmartMoney-Import\':\'1\'},body:await f.text()});const z=await r.json();set(\'roiResult\',r.ok?\'과거 검증 통과 \'+z.passed+\' / \'+z.total:z.error||\'오류\')}catch(e){set(\'roiResult\',\'업로드 오류\')}finally{b.disabled=false}});\nfunction renderRoi(s){const q=s.roi554||{};html(\'roi554\',row(\'사전학습 기간\',count(q.days||0)+\'일\')+(q.models||[]).map(m=>`<div class="subhead">${esc(m.task)} ${pill(m.passed?\'과거 검증 통과\':\'연구 전용\',m.passed?\'good\':\'warn\')}</div>${row(\'TP 선도달 추정\',pct(m.p))}${row(\'학습 / 실시간 검증\',count(m.train)+\' / \'+count(m.audit_n))}${row(\'과거 테스트 TP 적중률\',pct(m.test.tp_rate))}${row(\'과거 테스트 평균 50배 순ROI\',pct(m.test.net==null?null:m.test.net*50))}${row(\'실시간 Brier / 기준\',num(m.audit_brier,4)+\' / \'+num(m.audit_base,4))}`).join(\'\')+(q.research?.length?\'<div class="subhead">미채택 후보 · 실시간 연구용 (알림 미반영)</div>\'+table([\'과제\',\'표본\',\'TP율\',\'50배 순ROI\'],q.research.map(m=>[m.task,count(m.n),pct(m.tp_rate),pct(m.net==null?null:m.net*50,2)])):\'\')||empty());}\nfunction renderAuto556(s){const a=s.auto556||{}, labels={queued:\'준비\',collecting:\'과거 체결 수집\',training:\'모델 학습\',ready:\'등록 대기\',installed:\'등록 완료\',no_pass:\'검증 미통과\',manual_kept:\'기존 모델 유지\',fresh_wait:\'새로운 독립 검증 구간 대기\',challenger_kept:\'후보 교체 보류\',error:\'오류 · 자동 재시도\',blocked:\'공개 파일 접근 제한\'};html(\'auto556\',row(\'자동 학습\',a.enabled?\'활성\':\'꺼짐\')+row(\'현재 상태\',labels[a.phase]||\'시작 대기\')+row(\'일별 수집\',count(a.collected||0)+\' / \'+count(a.days||a.configured_days||0))+row(\'학습 과제\',count(a.models||0)+\' / \'+count(a.total_tasks||32))+row(\'경쟁 학습 기간\',\'30 / 60 / 90 / 180일\')+row(\'최근 데이터 가중치\',\'60일 반감기\')+row(\'현재 일자 / 과제\',a.date||a.task||\'—\')+row(\'과거 검증 통과\',a.passed==null?\'—\':count(a.passed)+\' / \'+count(a.total??8))+row(\'모델 후보 비교\',count(a.candidate_count||0))+row(\'과제별 선택 기간\',Object.entries(a.competition?.chosen_windows||{}).map(([k,v])=>k+\' \'+v+\'일\').join(\' / \')||\'대기\')+row(\'통합 정책 검증\',a.competition?(a.competition.gate?\'통과\':\'보류\'):\'대기\')+row(\'후보 테스트 승률\',pct(a.competition?.test?.win))+row(\'후보 평균 50배 순ROI\',pct(a.competition?.test?.net==null?null:a.competition.test.net*50,2))+row(\'기존 모델 테스트 승률\',pct(a.competition?.incumbent?.win))+row(\'신규 검증 구간\',a.competition?(a.competition.fresh?\'확보\':\'중첩 · 교체 금지\'):\'대기\')+row(\'자동 재학습\',a.repeat_days?count(a.repeat_days)+\'일 간격 · 미통과 \'+count(a.failed_retry_days||1)+\'일\':\'꺼짐\')+row(\'오류\',a.error||a.supervisor_error||\'없음\')+(a.candidate_count?`<details><summary>학습 후보별 검증 성적</summary>${Object.entries(a.candidates||{}).map(([task,ms])=>`<div class="subhead">${esc(task)}</div>${ms.map(m=>`<div class="subhead">${esc(m.name)} ${pill(m.threshold==null?\'진입 기준 미확보\':\'선택 기준 확보\',m.threshold==null?\'warn\':\'good\')}</div>${row(\'Brier / 기준\',num(m.brier,4)+\' / \'+num(m.base_brier,4))}${row(\'독립 평가 / 후보 진입\',count(m.n||0)+\' / \'+count(m.selected_n||0))}${row(\'진단 기준 / 손익분기\',pct(m.diagnostic_threshold)+\' / \'+pct(m.be))}${row(\'확률 범위 / 평균\',pct(m.p_min)+\' ~ \'+pct(m.p_max)+\' / \'+pct(m.p_mean))}${row(\'보정 기울기\',num(m.slope,2))}${row(\'진단 TP율 / 50배 순ROI\',pct(m.tp_rate)+\' / \'+pct(m.net==null?null:m.net*50,2))}${row(\'이전 구간 진입 / TP율\',count(m.early?.selected_n||0)+\' / \'+pct(m.early?.tp_rate))}${row(\'탈락 사유\',m.reason||\'기존 결과\')}${m.chosen?row(\'기간 경쟁\',\'최종 선택\')+row(\'최종 테스트 진입 / TP율\',count(m.final_test?.selected_n||0)+\' / \'+pct(m.final_test?.tp_rate))+row(\'최종 판정\',m.final_reason||\'—\'):\'\'}`).join(\'\')}`).join(\'\')}</details>`:\'\'))}\nfunction renderTrend565(s){const z=s.trend565||{},c=z.context||{},f=c.frames||{},names={\'3\':\'3분\',\'5\':\'5분\',\'15\':\'15분\',\'60\':\'1시간\',\'240\':\'4시간\'},dir=x=>x>0?\'상승\':x<0?\'하락\':\'혼조\';const stats=(r)=>[count(r?.[0]),pct(r?.[1]),pct(r?.[2]==null?null:r[2]*50,2)];html(\'trend565\',row(\'시장 방향\',c.label||\'대기\')+row(\'정상 시간대\',count(c.available)+\' / 5\')+table([\'시간대\',\'EMA 방향\',\'ADX\',\'구조\',\'VWAP 이격\'],Object.keys(names).reverse().map(k=>[names[k],f[k]?dir(f[k].direction):\'대기\',num(f[k]?.adx,1),f[k]?dir(f[k].structure):\'—\',pct(f[k]?.vwap_gap,2)]))+table([\'비교\',\'종료\',\'승률\',\'50배 평균 ROI\'],[[\'원본 후보\',...stats(z.baseline)],[\'추세 필터 통과\',...stats(z.filtered)]])+table([\'전략\',\'종료\',\'승률\',\'50배 평균 ROI\'],(z.strategies||[]).map(r=>[({trend:\'추세 추종\',reversal:\'반전 후보\',counter:\'역추세\',range:\'횡보/혼조\',unknown:\'데이터 대기\'})[r[0]]||r[0],...stats(r.slice(1))]))+row(\'REST 오류\',Object.keys(z.errors||{}).length?Object.entries(z.errors).map(([k,v])=>k+\'분 \'+v).join(\' / \'):\'없음\'));}\nfunction render890(s){const z=s.intelligence890||{},ff=z.forecasts||[],mm=z.models||[];const fresh=ff.filter(x=>x.fresh&&x.origin===z.origin);html(\'v890summary\',row(\'통합 방향\',z.consensus||\'대기\')+row(\'상승 / 하락 의견\',count(z.up)+\' / \'+count(z.down))+row(\'학습 상태\',z.training?\'학습 중\':(z.reason||\'대기\'))+row(\'1분 확정봉 저장\',count(z.minute))+row(\'최근 학습\',date(z.trained_at))+row(\'오류\',z.error||\'없음\'));html(\'v890forecasts\',table([\'시간\',\'예상 종가\',\'80% 범위\',\'상승 확률\',\'상태\'],ff.map(x=>[x.h+\'분\',num(x.price,1),num(x.low,1)+\' ~ \'+num(x.high,1),pct(x.p),x.fresh?(x.eligible?\'독립 검증 통과\':\'연구용\'):\'이전 예측 · \'+x.status]))+ (fresh.length?\'\':\'<p class="note">현재 유효한 예측 없음</p>\'));const W=320,H=145;if(fresh.length){const lo=Math.min(...fresh.map(x=>x.low),fresh[0].ref),hi=Math.max(...fresh.map(x=>x.high),fresh[0].ref),y=v=>120-(v-lo)/Math.max(hi-lo,1e-8)*95,px=h=>25+h/60*270;let svg=\'<svg viewBox="0 0 320 145" width="100%" role="img" aria-label="예상 종가 시나리오">\';svg+=\'<line x1="25" y1="\'+y(fresh[0].ref)+\'" x2="295" y2="\'+y(fresh[0].ref)+\'" stroke="currentColor" opacity=".3" stroke-dasharray="4 3"/>\';svg+=\'<polyline fill="none" stroke="#86a9ff" stroke-width="2" points="\'+[\'25,\'+y(fresh[0].ref),...fresh.map(x=>px(x.h)+\',\'+y(x.price))].join(\' \')+\'"/>\';fresh.forEach(x=>{svg+=\'<line x1="\'+px(x.h)+\'" y1="\'+y(x.low)+\'" x2="\'+px(x.h)+\'" y2="\'+y(x.high)+\'" stroke="#41d7b4" stroke-width="4" opacity=".65"/><circle cx="\'+px(x.h)+\'" cy="\'+y(x.price)+\'" r="3" fill="#86a9ff"/><text x="\'+px(x.h)+\'" y="139" text-anchor="middle" fill="currentColor" font-size="9">\'+x.h+\'m</text>\'});html(\'v890path\',svg+\'</svg><p class="note">종가 예측점 연결 · 실제 이동 경로/동시 신뢰구간 아님</p>\')}else html(\'v890path\',\'\');html(\'v890models\',mm.map(x=>{const a=x.audit||{},m=x.metrics||{},b=x.baseline||{},r=x.report||{};return row(x.h+\'분 · \'+(x.kind||\'모델 대기\'),x.passed?(a.ready?\'실시간 통과\':\'과거 통과 · 실시간 연구\'):\'미검증\')+row(\'학습 / 검증 / 실측\',count(x.train)+\' / \'+count(x.val)+\' / \'+count(a.n)+\' (40 목표)\')+row(\'시장 관측 학습 표본\',count(x.market_train))+row(\'최종 MAE / 기준\',pct(m.mae,3)+\' / \'+pct(b.mae,3))+row(\'Brier / 구간 포함률\',num(m.brier,4)+\' / \'+pct(m.coverage))+row(\'진행\',r.reason||\'대기\')+table([\'후보 모델\',\'검증 MAE\',\'Brier\'],(x.competition||[]).map(k=>[k.kind,pct(k.mae,3),num(k.brier,4)]))}).join(\'\'));const p=fresh.find(x=>x.h===15)||fresh[0];html(\'v890similar\',p?row(\'기준 시간 / 국면\',p.h+\'분 · \'+p.regime)+row(\'시장 관측 특성\',p.coverage+\'/8\')+row(\'모델 간 예측 차이\',pct(p.disagreement,3))+table([\'모델\',\'수익률 예측\'],(p.detail.votes||[]).map(v=>[v.model,pct(v.ret,3)]))+table([\'과거 학습 시각\',\'거리\',\'실제 수익률\'],(p.detail.similar||[]).map(v=>[date(v.origin),num(v.distance,3),pct(v.ret,3)])):row(\'상태\',\'유효 예측 대기\'));}\nfunction renderAI(s){render890(s);render690(s);const e=s.external600||{};html(\'external600\',row(\'상태\',e.reason||\'대기\')+table([\'전략\',\'방향\',\'종료\',\'승률\',\'평균 순수익\'],(e.stats||[]).map(x=>[x[0],x[1]===1?\'LONG\':\'SHORT\',count(x[2]),pct(x[3]),pct(x[4],2)]))+table([\'시각\',\'전략\',\'방향\',\'상태\',\'진입가\'],(e.recent||[]).map(x=>[date(x[0]),x[1],x[2]===1?\'LONG\':\'SHORT\',x[3],num(x[4],2)])));renderTrend565(s);renderAuto556(s);renderRoi(s);const g=s.recovery553||{};html(\'recovery553\',row(\'최근 확정봉\',date(g.last))+row(\'누락 대기 봉\',count(g.missing))+row(\'REST 복구 봉\',count(g.rest))+row(\'가격만 정상인 봉\',count(g.price_only))+row(\'연결 시도\',count(g.reconnects))+row(\'복구 오류\',g.error||\'없음\')+(g.reasons||[]).map(x=>row(x[0],count(x[1]))).join(\'\'));const el=$(\'preview550\');if(el)el.innerHTML=(s.preview550||[]).map(m=>row(m.h*3+\'분 \'+m.name,pct(m.p)+\' · \'+m.status+\' · \'+count(m.train)+\'개\')).join(\'\')||empty();renderConfirm(s);render545(s);renderPre533(s);html(\'ai58\',learner(s.ai||{}));html(\'ai510\',learner(s.flow510||{},true));html(\'paths\',(s.path519||[]).map(p=>`<div class="subhead">${p.h*3}분 ${pill(p.p_up==null?\'방향 대기\':\'방향 공개\',p.p_up==null?\'warn\':\'good\')}</div>${progress(\'학습\',p.train,200)}${progress(\'검증\',p.audit,100,true)}${row(\'상승 / 예상 종가\',pct(p.p_up)+\' / \'+num(p.price))}${row(\'방향 / 가격 모델\',nm(p.winner)+\' / \'+nm(p.path_winner))}${row(\'예측 목표 시각\',date(p.target))}<details><summary>모델별 성적</summary>${table([\'모델\',\'Brier\',\'MAE bps\',\'적중률\'],[\'가격\',\'수급\',\'주문장\',\'기준\'].map((n,i)=>[n,num(p.brier?.[i],4),num(p.mae?.[i]==null?null:p.mae[i]*10000,2),pct(p.accuracy?.[i])]))}</details>`).join(\'\')||empty());const z=s.research530||{};html(\'integrated\',pill(z.last?(z.last.accepted?\'최근 후보 통과\':\'최근 후보 보류\'):\'TV 신호 대기\',z.last?.accepted?\'good\':\'warn\')+progress(\'통합 학습\',z.trained,200)+row(\'가중 학습량\',num(z.effective_n,1))+row(\'병렬 후보 / 진행\',count(z.parallel?.[0])+\' / \'+count(z.parallel?.[1]))+row(\'병렬 종료 / 공백\',count(z.parallel?.[3])+\' / \'+count(z.parallel?.[2]))+(z.models||[]).map(m=>`<div class="subhead">${esc(nm(m.name))} 모델 ${pill(m.ready?\'검증 통과\':\'대기\',m.ready?\'good\':\'warn\')}</div>${progress(\'검증\',m.n,100,true)}${row(\'통과 후보\',count(m.kept))}${row(\'Brier / 기준\',num(m.brier,4)+\' / \'+num(m.base_brier,4))}${row(\'TP 선도달률 / 평균 50배 순ROI\',pct(m.win)+\' / \'+pct(m.net,3))}`).join(\'\'));html(\'memory\',table([\'기간\',\'표본\',\'성공\',\'실패\'],Object.entries(z.memory||{}).map(([k,v])=>[nm(k),v.n,v.win,v.loss])));html(\'failure\',table([\'유형\',\'방향\',\'국면\',\'실패/전체\'],(z.failure||[]).map(r=>[nm(r[0]),r[1]>0?\'LONG\':\'SHORT\',nm(r[2]),(r[3]-r[4])+\'/\'+r[3]])))}\nfunction renderRisk(s){const r=s.risk546||{},e=r.recent,labels={fixed:\'기존 고정\',protect:\'수익 보호\',volatility:\'변동성\',trail:\'추적 손절\'},label=k=>labels[k]||k;let out=progress(\'공통 비교 완료\',r.paired||0,r.minimum||100)+row(\'공백 제외 후보\',count(r.gaps))+row(\'자동 선택\',r.stats?.some(x=>x.ready)?\'통과 정책 있음\':\'고정 기준 유지\',\'warn\')+table([\'정책\',\'승률\',\'평균 50배 순ROI\',\'낙폭\',\'상태\'],(r.stats||[]).map(x=>[label(x.policy),pct(x.win),pct(x.avg==null?null:x.avg*50,2),pct(x.dd==null?null:x.dd*50,2),x.policy===\'fixed\'?\'기준\':x.ready?\'통과\':\'실험\']));if(e){const a=e.policies.find(x=>x.policy===e.selected)||{};out+=`<div class="subhead">최근 모의 포지션 · ${esc(e.side>0?\'LONG\':\'SHORT\')} · ${esc(label(e.selected))}</div>`+row(\'상태\',nm(a.status))+row(\'신호 시각\',date(e.at))+row(\'모의 진입가\',num(a.entry))+`<div class="metrics">${metric(\'익절 TP\',num(a.tp),\'good\')}${metric(\'손절 SL\',num(a.sl),\'bad\')}</div>`+row(\'예약 손절 / 적용 시각\',a.pending_sl==null?\'—\':num(a.pending_sl)+\' / \'+date(a.effective))+row(\'50배 순ROI\',pct(a.net==null?null:a.net*50,2),sign(a.net))+`<details><summary>정책별 가격과 상태</summary>${table([\'정책\',\'TP\',\'SL\',\'상태\'],e.policies.map(x=>[label(x.policy),num(x.tp),num(x.sl),nm(x.status)]))}</details>`;}else out+=empty(\'새 TradingView 신호 수신 대기\');out+=row(\'텔레그램 모의 관리 알림\',r.telegram?\'켜짐\':\'꺼짐\');html(\'risk546\',out)}\nfunction renderExit560(s){const q=s.exit560||{},v=q.live||{},m=q.comparison||{};html(\'exit560\',row(\'감시 상태\',q.error||v.status||\'대기\',v.level===2?\'bad\':v.level===1?\'warn\':\'muted\')+row(\'경고 알림\',q.enabled?\'켜짐\':\'꺼짐\')+row(\'갱신\',date(v.at))+row(\'현재가\',num(v.price))+row(\'기존 손절가\',num(v.sl))+row(\'손절 접근도\',pct(v.progress==null?null:Math.max(0,v.progress)))+row(\'50배 추정 순ROI\',pct(v.net==null?null:v.net*50,2))+row(\'확정봉 체결 불균형\',pct(v.flow==null?null:v.flow))+row(\'주의 / 위험 누적\',count(q.counts?.[1]||0)+\' / \'+count(q.counts?.[2]||0))+row(\'조기 종료 공통 비교\',count(m.n||0)+\'건\')+row(\'기존 / 조기 종료 평균 ROI\',pct(m.base==null?null:m.base*50,2)+\' / \'+pct(m.shadow==null?null:m.shadow*50,2))+row(\'조기 종료 개선 비율\',pct(m.better==null?null:m.better))+table([\'시각\',\'경고\',\'50배 ROI\',\'전송\'],(q.recent||[]).map(r=>[date(r[2]),r[1]===2?\'위험\':\'주의\',pct(r[4]*50,2),r[5]||\'미등록\'])))}\nfunction renderA561(s){const q=s.a561||{},v=q.latest||{},d=v.detail||{},m=q.comparison||{};html(\'a561\',row(\'상태\',q.error||v.reason||\'A 신호 대기\')+row(\'분석 수준\',({price:\'가격 기반\',flow12:\'12분 수급\',flow36:\'36분 수급 종합\',model:\'시장 AI 모델\'})[d.tier]||\'—\')+row(\'정상 가격봉 / 수급봉\',d.price_bars==null?\'—\':d.price_bars+\'/12 · \'+d.flow_bars+\'/12\')+row(\'알림\',q.enabled?\'켜짐\':\'꺼짐\')+row(\'최근 신호\',date(v.at))+row(\'방향\',v.side===1?\'LONG\':v.side===-1?\'SHORT\':\'—\')+row(\'분석 기준가\',num(v.price))+row(\'AI 익절가 · 순ROI\',num(v.tp)+\' · \'+pct(v.tp_roi,2),\'good\')+row(\'AI 손절가 · 순ROI\',num(v.sl)+\' · \'+pct(v.sl_roi,2),\'bad\')+row(\'TP 선도달 추정\',pct(d.p))+row(\'12분 CVD\',unit(d.cvd12,\'BTC\'))+row(\'36분 수급\',pct(d.flow36))+row(\'대량 체결\',pct(d.whale))+row(d.atr_kind||\'ATR\',pct(d.atr,3))+row(\'호가 불균형\',pct(d.book))+row(\'OI 변화\',pct(d.oi_change))+row(\'전송 상태\',v.delivery||\'—\')+row(\'비중첩 비교\',count(m.n||0)+\'회\')+row(\'AI / 원본 순익 승률\',pct(m.ai_win)+\' / \'+pct(m.original_win))+row(\'AI / 원본 평균 50배 ROI\',pct(m.ai_net==null?null:m.ai_net*50,2)+\' / \'+pct(m.original_net==null?null:m.original_net*50,2)));}\nfunction renderTrades(s){renderA561(s);const trend=s.a561?.latest?.detail?.trend565;if(trend){$(\'a561\').insertAdjacentHTML(\'beforeend\',row(\'상위 추세 분류\',trend.label));}renderExit560(s);const q=s.independent567||{};html(\'independent553\',row(\'알림\',q.enabled?\'켜짐\':\'꺼짐\')+row(\'상태\',q.wait_reason||\'대기\')+row(\'최근 분석\',date(q.last_scan))+row(\'다음 정책\',q.policy_next||\'—\')+row(\'종료 / 승리\',count(q.settled)+\' / \'+count(q.wins))+row(\'평균 50배 순ROI\',pct(q.avg==null?null:q.avg*50,2))+table([\'정책\',\'종료\',\'승률\',\'평균 ROI\'],(q.policy_stats||[]).map(x=>[x[0],count(x[1]),pct(x[1]?x[2]/x[1]:null),pct(x[3]==null?null:x[3]*50,2)])));renderRisk(s);const z=s.research530||{},stats=z.stats||{},v=stats.TV_pool||{};html(\'tradeoverview\',metric(\'TV 기준 순승률\',pct(v.win))+metric(\'TV 기준 누적 50배 ROI\',pct(v.settled?v.net*50:null,2),sign(v.net))+metric(\'청산 / 후보\',count(v.settled)+\' / \'+count(v.n))+metric(\'진행 / 대기\',count(v.open)+\' / \'+count(v.waiting)));const pairs=Object.entries(stats).filter(([k])=>!k.startsWith(\'limit\'));html(\'paper\',table([\'전략\',\'청산/후보\',\'승률\',\'50배 순ROI\'],pairs.map(([k,a])=>[nm(k),a.settled+\'/\'+a.n,pct(a.win),pct(a.settled?a.net*50:null,2)]))+`<details><summary>낙폭·평균 손익·진행 상세</summary>${table([\'전략\',\'평균\',\'낙폭\',\'연속손실\',\'대기/진행\',\'공백\'],pairs.map(([k,a])=>[nm(k),pct(a.avg==null?null:a.avg*50,2),pct(a.settled?a.drawdown*50:null,2),a.max_loss_streak,a.waiting+\'/\'+a.open,a.gap]))}</details>`);let lc=z.limit_compare||{},lp=Object.entries(stats).filter(([k])=>k.startsWith(\'limit\'));html(\'limits\',row(\'공통 종료 후보\',count(lc.limit_market?.n))+row(\'우세 지정가\',z.limit_pick?nm(z.limit_pick):\'검증 대기\')+table([\'진입 방식\',\'체결률\',\'승률\',\'후보당 50배 ROI\'],Object.entries(lc).map(([k,a])=>[nm(k),pct(a.fill),pct(a.win),pct(a.net==null?null:a.net*50,2)]))+`<details><summary>전체 모의 체결 상세</summary>${table([\'방식\',\'청산/후보\',\'미체결\',\'누적\',\'공백\'],lp.map(([k,a])=>[nm(k),a.settled+\'/\'+a.n,a.unfilled,pct(a.settled?a.net*50:null,2),a.gap]))}${table([\'방식\',\'승률\',\'평균\',\'낙폭\',\'연속손실\',\'대기/진행\'],lp.map(([k,a])=>[nm(k),pct(a.win),pct(a.avg==null?null:a.avg*50,2),pct(a.settled?a.drawdown*50:null,2),a.max_loss_streak,a.waiting+\'/\'+a.open]))}</details>`+(z.limit_levels?`<div class="subhead">최근 지정가 후보 · ${esc(z.limit_levels.side>0?\'LONG\':\'SHORT\')}</div>${row(\'신호가\',num(z.limit_levels.ref))}${row(\'수신\',date(z.limit_levels.at))}${Object.entries(z.limit_levels.prices||{}).map(([k,p])=>row(nm(k),num(p))).join(\'\')}${row(\'만료\',date(z.limit_levels.expires))}`:empty(\'지정가 후보 수신 대기\')));html(\'recent\',table([\'전략\',\'방향\',\'수신 시각\',\'상태\',\'50배 순ROI\'],(z.recent||[]).map(r=>[nm(r[0]),r[2]>0?\'LONG\':\'SHORT\',date(r[3]),nm(r[5]),pct(r[6]==null?null:r[6]*50,2)])))}\nfunction renderLiquidity(s){const d=s.depth519||{},l=d.live||{},h=s.research530?.heat||[];set(\'heatinfo\',h.length?count(h.length)+\'개 · \'+time(h[h.length-1][0]):\'스냅샷 대기\');html(\'depthstats\',row(\'수신 호가 단계\',l.ts?`${l.bid_levels}/${l.ask_levels}`:\'—\')+row(\'매수 / 매도 잔량\',num(l.bid50)+\' / \'+num(l.ask50)+\' BTC\')+row(\'최대 매수 호가\',num(l.bid_wall)+\' · \'+unit(l.bid_wall_qty,\'BTC\'))+row(\'최대 매도 호가\',num(l.ask_wall)+\' · \'+unit(l.ask_wall_qty,\'BTC\'))+row(\'5호가 매수 밀집\',l.bid_zone?num(l.bid_zone[0])+\'~\'+num(l.bid_zone[1])+\' · \'+unit(l.bid_zone[2],\'BTC\'):\'—\')+row(\'5호가 매도 밀집\',l.ask_zone?num(l.ask_zone[0])+\'~\'+num(l.ask_zone[1])+\' · \'+unit(l.ask_zone[2],\'BTC\'):\'—\')+row(\'매수 / 매도 잔량 감소\',num(d.bid_drop)+\' / \'+num(d.ask_drop)+\' BTC\')+row(\'저장 / 품질 통과\',count(d.stored)+\' / \'+count(d.usable)));html(\'deriv\',metric(\'미결제약정\',unit(l.oi,\'BTC\'))+metric(\'펀딩비\',pct(l.funding,4))+metric(\'현재 봉 롱 청산\',unit(d.long_liq,\'BTC\'),\'bad\')+metric(\'현재 봉 숏 청산\',unit(d.short_liq,\'BTC\'),\'good\')+metric(\'청산 메시지\',count(d.liq_n)));drawDepth(l);drawHeat(h)}\nfunction renderSettings(s){const t=s.telegram519||{},c=t.counts||{};html(\'storage\',row(\'거래소 연결\',s.connected?\'연결됨\':\'대기\',s.connected?\'good\':\'warn\')+row(\'영구 저장 경로\',s.storage_mounted?\'마운트 감지\':\'미확인\',s.storage_mounted?\'good\':\'warn\')+row(\'저장 / 통과 봉\',count(s.stored)+\' / \'+count(s.checks_passed))+row(\'서버 오류\',s.error||\'없음\')+(!s.storage_mounted?\'<p class="note warn">재배포 전 백업 필요</p>\':\'\'));html(\'telegram\',row(\'봇 설정\',t.enabled?\'설정 감지\':\'미설정\')+row(\'연구용 알림\',t.research?\'켜짐\':\'꺼짐\')+row(\'성공 / 대기\',(c.sent||0)+\' / \'+(c.pending||0))+row(\'실패 / 만료\',(c.failed||0)+\' / \'+(c.expired||0)));$(\'tgtest\').disabled=!t.enabled||testing;html(\'alerts\',(s.alerts||[]).slice().reverse().map(a=>alertCard(a)).join(\'\')||empty(\'수신 대기\'))}\nconst downloads={\'exit_warnings.csv\':\'독립 위험 경고\',\'exit_shadow.csv\':\'조기 종료 모의 비교\',\'a_shadow.csv\':\'A 자동 후보 결정 기록\',\'a_audit.csv\':\'A 신호 비교 기록\',\'a_audit_trades.csv\':\'A 신호 TP/SL 비교\',\'risk_events.csv\':\'리스크 후보\',\'risk_trades.csv\':\'리스크 모의매매\',\'risk_moves.csv\':\'손절 변경 기록\',\'bars.csv\':\'확정봉\',\'forecasts.csv\':\'기존 AI 예측\',\'flow510.csv\':\'대량 체결\',\'flow_forecasts.csv\':\'수급 예측\',\'price_forecasts.csv\':\'가격 비교\',\'depth519.csv\':\'주문장·청산·OI\',\'path519.csv\':\'미래 가격 예측\',\'tv519.csv\':\'TradingView 통합\',\'telegram519.csv\':\'텔레그램 전송\',\'paper567.csv\':\'모의매매\',\'memory567.csv\':\'AI 학습 기억\',\'heat530.csv\':\'유동성 히트맵\',\'advanced545.csv\':\'고급 AI 예측\',\'adjusted545.csv\':\'적응 보정 예측\'};html(\'exports\',Object.entries(downloads).map(([k,v])=>`<a href="/export/${k}">${esc(v)} <span class="muted">CSV ↓</span></a>`).join(\'\'));\nfunction surface(id){const c=$(id),w=c.clientWidth,h=c.clientHeight;if(!w||!h)return null;const d=Math.min(2,window.devicePixelRatio||1);c.width=Math.round(w*d);c.height=Math.round(h*d);const g=c.getContext(\'2d\');g.scale(d,d);g.font=\'11px system-ui\';return {g,w,h}}\nfunction noChart(g,w,h,text){g.fillStyle=\'#a0aec1\';g.textAlign=\'center\';g.fillText(text,w/2,h/2);g.textAlign=\'left\'}\nlet chartHit610=null;\nfunction structure610(rows,step){\n const events=[],zones=[];let hi=null,lo=null,trend=0;\n for(let i=2;i<rows.length;i++){\n  const a=rows[i],b=rows[i-1],c=rows[i-2];if(!a[6]||!b[6]||!c[6]||a[0]-b[0]!==step||b[0]-c[0]!==step){hi=lo=null;trend=0;zones.length=0;continue;}\n  if(i>=4){const j=i-2,p=rows[j],n=rows.slice(i-4,i+1);if(n.every((r,k)=>r[6]&&r[0]===n[0][0]+k*step)){if(n.every((r,k)=>k===2||p[2]>r[2]))hi={p:p[2],used:false};if(n.every((r,k)=>k===2||p[3]<r[3]))lo={p:p[3],used:false};}}\n  for(const z of zones)if(z.end==null&&a[0]>z.start&&(z.side===1?a[3]<=z.low:a[2]>=z.high))z.end=a[0];\n  if(a[3]>c[2])zones.push({start:a[0],low:c[2],high:a[3],side:1,kind:\'FVG\'});\n  if(a[2]<c[3])zones.push({start:a[0],low:a[2],high:c[3],side:-1,kind:\'FVG\'});\n  let side=0;if(hi&&!hi.used&&b[4]<=hi.p&&a[4]>hi.p){side=1;hi.used=true;}else if(lo&&!lo.used&&b[4]>=lo.p&&a[4]<lo.p){side=-1;lo.used=true;}\n  if(side){events.push({t:a[0],p:side===1?a[2]:a[3],side,label:trend&&trend!==side?\'CHoCH\':\'BOS\'});trend=side;for(let j=i-1;j>=Math.max(0,i-8);j--){const r=rows[j];if(a[0]-r[0]!==step*(i-j))break;if(side*(r[4]-r[1])<0){zones.push({start:a[0],low:r[3],high:r[2],side,kind:\'OB 후보\'});break;}}}\n  if(hi&&!hi.used&&a[2]>hi.p&&a[4]<hi.p)events.push({t:a[0],p:a[2],side:-1,label:\'Sweep\'});\n  if(lo&&!lo.used&&a[3]<lo.p&&a[4]>lo.p)events.push({t:a[0],p:a[3],side:1,label:\'Sweep\'});\n }\n return {events,zones};\n}\nlet chartView891={limit:80,anchor:null,selected:null,full:false},chartPointers891=new Map(),chartGesture891=null;\nconst valid891=v=>typeof v===\'number\'&&Number.isFinite(v)&&v>0;\nfunction chartRows891(s){return s?.chart610?.[String($(\'tf610\').value)]||[]}\nfunction chartWindow891(s){const all=chartRows891(s),limit=chartView891.limit;let end=all.length;if(chartView891.anchor!==null){end=all.findIndex(a=>a[0]>chartView891.anchor);if(end<0)end=all.length;end=Math.max(Math.min(limit,all.length),end)}return {all,end,r:all.slice(Math.max(0,end-limit),end)}}\nfunction chartSet891(end,limit,all){limit=Math.max(15,Math.min(300,Math.round(limit)));chartView891.limit=limit;end=Math.max(Math.min(limit,all.length),Math.min(all.length,Math.round(end)));chartView891.anchor=end<all.length?all[end-1][0]:null;chartView891.selected=null;set(\'chartdetail610\',\'캔들 터치: OHLC · 드래그: 과거 이동 · 두 손가락: 확대/축소\');if(state)drawCandles(state)}\nfunction chartZoom891(factor,at=.5){if(!state)return;const {all,end,r}=chartWindow891(state),old=chartView891.limit,next=Math.max(15,Math.min(300,Math.round(old*factor))),start=end-r.length,focus=start+r.length*Math.max(0,Math.min(1,at));chartSet891(focus+next*(1-at),next,all)}\nfunction chartFresh891(s){const l=s.live||{};return lastGood>0&&Date.now()-lastGood<=15000&&s.connected&&valid891(l.price)&&Number.isFinite(l.trade_ts)&&Number.isFinite(s.last_ms)&&Math.abs(s.last_ms-l.trade_ts)<=15000?l.price:null}\nfunction activeTrade893(trades,edge){return trades.filter(t=>t.status===\'open\'&&valid891(t.entry)&&Number.isFinite(t.due)&&t.due<edge).sort((a,b)=>b.due-a.due)[0]||null}\nfunction drawCandles(s){\n const cv=surface(\'candles\');if(!cv)return;const {g,w,h}=cv,tf=Number($(\'tf610\').value),step=tf*60000,{all,end,r}=chartWindow891(s),liveView=chartView891.anchor===null;\n set(\'zoomRead891\',`${r.length}/${chartView891.limit}봉`);set(\'chartMode891\',liveView?\'실시간 위치\':\'과거 조회\');$(\'reset610\').disabled=liveView;chartHit610=null;\n if(!r.length){set(\'forecastState891\',\'유효 AI 예측 대기\');noChart(g,w,h,\'해당 시간대 캔들 수집 중\');html(\'charttrade610\',\'\');set(\'chartnote\',\'거래소 가격 데이터 대기 · 다른 시간대 선택 가능\');return}\n const first=r[0][0],last=r[r.length-1][0],right=w-70,top=18,bottom=h-59,volBottom=h-25,price=liveView?chartFresh891(s):null;\n const ai=s.intelligence890||{},forecasts=liveView&&lastGood>0&&Date.now()-lastGood<=15000&&$(\'forecast891\').checked?(ai.forecasts||[]).filter(f=>f.fresh&&f.origin===ai.origin&&Number.isFinite(f.origin)&&Number.isFinite(f.target)&&f.target>f.origin&&[f.ref,f.price,f.low,f.high].every(valid891)&&f.low<=f.price&&f.price<=f.high).sort((a,b)=>a.target-b.target):[];\n // Time-scaled price axis; reserve a separate future area only for targets beyond the candle area.\n const edge=last+step,forecastEnd=Math.max(edge,...forecasts.map(f=>f.target)),future=forecastEnd>edge,plotRight=future?Math.max(60,right-Math.min(right*.33,Math.max(70,right*(forecastEnd-edge)/(forecastEnd-first)))):right;\n const histSpace=Math.max(step,edge-first),X=t=>t<=edge?8+(t-first)/histSpace*(plotRight-8):plotRight+(t-edge)/Math.max(1,forecastEnd-edge)*(right-plotRight),CX=t=>X(t+step/2);\n const trades=[...(s.platform690?.recent||[]).map(t=>{const f=(s.fusion892?.recent||[]).find(x=>x.engine===\'v690\'&&x.start===t.start&&x.side===t.side);return {...t,engine:f?(f.qualified?\'AI 검증\':[\'research_agree\',\'verified_agree\'].includes(f.status)?\'AI 연구\':\'비교군\'):\'V6.9\'}}),...(s.details610?.trades||[]).map(t=>({...t,engine:\'V6.0\'}))],inView=trades.filter(t=>t.start+180000>=first&&t.start+180000<edge),showS=$(\'signals610\').checked,showM=$(\'smc610\').checked;\n const showHistory=$(\'history893\').checked,chartTrades=trades.filter(t=>showHistory||t.status===\'open\'||t.status===\'waiting\'),visibleTrade=showS?activeTrade893(trades,edge):null;\n const bounds=r.flatMap(a=>[a[2],a[3]]);if(price!==null)bounds.push(price);for(const f of forecasts)bounds.push(f.low,f.high,f.ref);if(visibleTrade)for(const p of [visibleTrade.entry,visibleTrade.tp,visibleTrade.sl,visibleTrade.exit])if(valid891(p))bounds.push(p);\n const low=Math.min(...bounds),high=Math.max(...bounds),pad=Math.max((high-low)*.09,1),L=low-pad,H=high+pad,Y=p=>bottom-(p-L)/(H-L)*(bottom-top),cw=Math.max(1,Math.min(14,(plotRight-8)*step/histSpace*.68));\n g.textAlign=\'right\';for(let i=0;i<=4;i++){const p=H-(H-L)*i/4,y=Y(p);g.strokeStyle=\'#2b3544\';g.beginPath();g.moveTo(5,y);g.lineTo(right,y);g.stroke();g.fillStyle=\'#a0aec1\';g.fillText(num(p,0),w-3,y+4)}g.textAlign=\'left\';\n g.save();g.beginPath();g.rect(4,top,right-4,bottom-top);g.clip();\n if(future){g.fillStyle=\'rgba(134,169,255,.045)\';g.fillRect(plotRight,top,right-plotRight,bottom-top);g.strokeStyle=\'#566988\';g.setLineDash([3,4]);g.beginPath();g.moveTo(plotRight,top);g.lineTo(plotRight,bottom);g.stroke();g.setLineDash([])}\n if(showM){const {events,zones}=structure610(all.filter(a=>a[0]<=last&&a[6]),step);for(const z of zones.filter(z=>z.start<edge&&(z.end??edge)>=first).slice(-12)){let x=Math.max(5,X(z.start)),x2=Math.min(plotRight,X(z.end??edge));if(x2<=x)continue;g.fillStyle=z.side===1?\'rgba(65,215,180,.12)\':\'rgba(255,116,130,.12)\';g.fillRect(x,Y(z.high),x2-x,Math.max(1,Y(z.low)-Y(z.high)));g.strokeStyle=z.side===1?\'rgba(65,215,180,.38)\':\'rgba(255,116,130,.38)\';g.strokeRect(x,Y(z.high),x2-x,Math.max(1,Y(z.low)-Y(z.high)));g.fillStyle=z.side===1?\'#41d7b4\':\'#ff7482\';g.fillText(z.kind,x+2,Y(z.high)+11)}for(const e of events.filter(e=>e.t>=first&&e.t<=last).slice(-12)){g.fillStyle=e.side===1?\'#41d7b4\':\'#ff7482\';g.fillText(e.label,Math.min(plotRight-38,CX(e.t)),Y(e.p)+(e.side===1?-5:13))}}\n for(const a of r){const x=CX(a[0]),color=a[4]>=a[1]?\'#41d7b4\':\'#ff7482\';g.globalAlpha=a[6]?1:.6;g.strokeStyle=g.fillStyle=color;g.beginPath();g.moveTo(x,Y(a[2]));g.lineTo(x,Y(a[3]));g.stroke();g.fillRect(x-cw/2,Math.min(Y(a[1]),Y(a[4])),cw,Math.max(1,Math.abs(Y(a[1])-Y(a[4]))));g.globalAlpha=1}\n function mark(x,y,side,filled,color){g.beginPath();g.moveTo(x,y-5*side);g.lineTo(x-5,y+5*side);g.lineTo(x+5,y+5*side);g.closePath();g.fillStyle=g.strokeStyle=color;if(filled)g.fill();else g.stroke()}\n if(showS){g.font=\'bold 10px system-ui\';for(const t of chartTrades){const color=t.side===1?\'#41d7b4\':\'#ff7482\',label=t.side===1?\'L\':\'S\';if(inView.includes(t)){const a=r.find(a=>a[0]<=t.start+180000&&t.start+180000<a[0]+step);if(a){const x=CX(a[0]),y=Math.max(top+8,Math.min(bottom-8,Y(t.side===1?a[3]:a[2])+t.side*10));mark(x,y,t.side,false,color)}}if(valid891(t.entry)&&t.due>=first&&t.due<edge){const x=X(t.due),y=Y(t.entry);mark(x,y,t.side,true,color);g.fillStyle=color;g.fillText(label,Math.min(plotRight-12,x+6),Math.max(top+9,y-5))}if(showHistory&&valid891(t.exit)&&Number.isFinite(t.last)&&t.last>=first&&t.last<edge){const x=CX(Math.floor(t.last/step)*step),y=Y(t.exit);g.fillStyle=t.net>0?\'#41d7b4\':\'#ff7482\';g.fillRect(x-3,y-3,6,6);g.fillText(t.status,Math.min(plotRight-35,x+5),Math.max(top+9,y-5))}}\n if(visibleTrade){const start=Math.max(5,X(visibleTrade.due)),stop=right;for(const [label,v,color] of [[\'진입\',visibleTrade.entry,\'#86a9ff\'],[\'TP\',visibleTrade.tp,\'#41d7b4\'],[\'SL\',visibleTrade.sl,\'#ff7482\']]){if(!valid891(v))continue;const y=Y(v);g.strokeStyle=color;g.setLineDash([5,4]);g.beginPath();g.moveTo(start,y);g.lineTo(Math.max(start,stop),y);g.stroke();g.setLineDash([]);g.fillStyle=color;g.fillText(label+\' \'+num(v,1),Math.max(5,Math.min(right-88,start+3)),y-3)}}}\n if(forecasts.length){const start=forecasts[0],points=[[start.origin,start.ref],...forecasts.map(f=>[f.target,f.price])];g.fillStyle=\'rgba(134,169,255,.10)\';g.beginPath();g.moveTo(X(start.origin),Y(start.ref));for(const f of forecasts)g.lineTo(X(f.target),Y(f.high));for(const f of [...forecasts].reverse())g.lineTo(X(f.target),Y(f.low));g.closePath();g.fill();g.strokeStyle=\'#86a9ff\';g.lineWidth=1.6;g.setLineDash([5,3]);g.beginPath();points.forEach((p,i)=>i?g.lineTo(X(p[0]),Y(p[1])):g.moveTo(X(p[0]),Y(p[1])));g.stroke();g.setLineDash([]);g.lineWidth=1;for(const f of forecasts){g.beginPath();g.arc(X(f.target),Y(f.price),2.5,0,Math.PI*2);g.fillStyle=\'#86a9ff\';g.fill()}}\n if(price!==null){const y=Y(price);g.strokeStyle=\'#dce6f3\';g.setLineDash([3,4]);g.beginPath();g.moveTo(5,y);g.lineTo(right,y);g.stroke();g.setLineDash([])}\n const selected=r.find(a=>a[0]===chartView891.selected);if(selected){g.strokeStyle=\'#a0aec1\';g.setLineDash([3,3]);g.beginPath();g.moveTo(CX(selected[0]),top);g.lineTo(CX(selected[0]),bottom);g.moveTo(5,Y(selected[4]));g.lineTo(right,Y(selected[4]));g.stroke();g.setLineDash([])}g.restore();\n const maxV=Math.max(1,...r.map(a=>a[5]||0));for(const a of r){const x=CX(a[0]),vh=(a[5]||0)/maxV*22;g.globalAlpha=.35;g.fillStyle=a[4]>=a[1]?\'#41d7b4\':\'#ff7482\';g.fillRect(x-cw/2,volBottom-vh,cw,vh);g.globalAlpha=1}\n g.font=\'11px system-ui\';if(price!==null){const y=Math.max(top,Math.min(bottom-16,Y(price)-8));g.fillStyle=\'#41d7b4\';g.fillRect(right,y,w-right,16);g.fillStyle=\'#10151e\';g.textAlign=\'center\';g.fillText(num(price,1),right+(w-right)/2,y+12)}g.textAlign=\'left\';g.fillStyle=\'#a0aec1\';g.fillText(time(first).slice(0,5),5,h-5);g.textAlign=\'right\';g.fillText(time(last).slice(0,5),plotRight,h-5);if(future){g.fillStyle=\'#86a9ff\';g.fillText(time(forecastEnd).slice(0,5),right,h-5)}g.textAlign=\'left\';\n chartHit610={r,X:CX,Y,top,bottom,plotRight,barPx:(plotRight-8)*step/histSpace};set(\'chartnote\',`${tf}분 · ${r.length}봉 · ${r.some(a=>!a[6])?\'진행봉 포함\':\'확정봉만\'} · 구조/구역은 추정${forecasts.length?\' · AI 점선=종가 예측 연결(실제 경로 아님)\':\'\'}`);\n const net=visibleTrade?.status===\'open\'&&price!==null?visibleTrade.side*(price/visibleTrade.entry-1)-.00095:null;\n html(\'charttrade610\',visibleTrade?row(\'진행 중 모의 거래\',visibleTrade.engine+\' · \'+(visibleTrade.side===1?\'LONG\':\'SHORT\')+\' · \'+visibleTrade.status)+row(\'진입 / TP / SL\',[visibleTrade.entry,visibleTrade.tp,visibleTrade.sl].map(v=>num(v,1)).join(\' / \'))+(net!==null?row(\'현재 모의 순수익 / 50배 ROI\',pct(net,2)+\' / \'+pct(net*50,2)):visibleTrade.status===\'open\'?row(\'현재 모의 순수익\',\'신선한 실시간 가격 대기\'):row(\'종료가 / 순수익\',num(visibleTrade.exit,1)+\' / \'+pct(visibleTrade.net,2)))+ \'<p class="note">비용 0.095% 가정 · 실제 체결/펀딩비/청산 미반영</p>\':empty(showS?\'표시 구간 진행 중 모의 거래 없음\':\'신호 표시 꺼짐\'));\n set(\'forecastState891\',!$(\'forecast891\').checked?\'AI 표시 꺼짐\':!liveView?\'과거 조회 · AI 숨김\':forecasts.length?`AI 종가 예측 ${forecasts.length}개 · 연구용`:\'유효 AI 예측 대기\');\n if(selected)set(\'chartdetail610\',date(selected[0])+\' · O \'+num(selected[1],1)+\' H \'+num(selected[2],1)+\' L \'+num(selected[3],1)+\' C \'+num(selected[4],1)+\' · V \'+num(selected[5],2)+(selected[6]?\' · 확정\':\' · 진행\'));\n}\nfunction render690(s){const f=s.fusion892||{},labels={verified_agree:\'검증 AI 방향 일치\',research_agree:\'연구 AI 방향 일치\',conflict:\'방향 충돌\',insufficient:\'예측 부족\',neutral:\'중립\',stale:\'연결/시점 불일치\'};html(\'fusion892\',table([\'엔진\',\'비교 종료\',\'융합 종료\',\'검증 방향 종료\',\'평균 순수익\'],Object.entries(f.audits||{}).map(([k,a])=>[k,count(a.base_n),count(a.research_n),count(a.verified_n),pct(a.research_net,3)]))+table([\'최근 후보\',\'방향\',\'일치 점수\',\'판정\'],(f.recent||[]).map(x=>[date(x.start+180000)+\' · \'+x.engine,x.side===1?\'LONG\':\'SHORT\',pct(x.score),x.qualified?\'융합 검증 통과\':(labels[x.status]||x.status)]))+table([\'엔진\',\'판정\',\'횟수\'],(f.counts||[]).map(x=>[x[0],labels[x[1]]||x[1],count(x[2])])));const z=s.platform690||{},r=z.report||{},b=r.bundle||z.last_test||{},a=z.audit||{},q=b.test_result||{},v=b.val_result||{},latest=(z.recent||[])[0],reg=x=>x===1?\'상승\':x===-1?\'하락\':\'횡보\',strategy=x=>x===\'reversal\'?\'반전\':\'추세\';\n html(\'v690status\',row(\'엔진\',z.reason||\'대기\')+row(\'학습 상태\',z.error||r.reason||\'첫 백테스트 대기\')+row(\'가격 아카이브\',count(z.archive)+\'봉\')+row(\'활성 모델\',z.model||\'미검증 · 규칙 연구\')+progress(\'실시간 독립 검증\',a.n||0,40)+row(\'검증 결과\',a.ready?\'통과 · 모의 후보\':\'미통과 / 대기\')+row(\'실시간 평균 순수익 / 고정\',pct(a.net,3)+\' / \'+pct(a.fixed,3))+row(\'실시간 Brier / 기준\',num(a.brier,4)+\' / \'+num(a.base_brier,4))+(latest?row(\'최근 후보\',strategy(latest.strategy)+\' \'+(latest.side===1?\'LONG\':\'SHORT\')+\' · \'+reg(latest.regime))+row(\'실제 수급 입력\',latest.flags?.flow?\'관측됨 (가격 모델과 분리)\':\'미확보\')+row(\'4봉 / 12봉 체결 델타 비율\',pct(latest.flags?.cvd4)+\' / \'+pct(latest.flags?.cvd12))+row(\'대량 체결 순비율\',pct(latest.flags?.whale))+row(\'정책 / TP 추정\',latest.policy+\' · \'+pct(latest.p))+row(\'비용 포함 기대수익 추정\',pct(latest.ev,3))+table([\'목적별 확률\',\'추정값\'],Object.entries(latest.aux||{}).map(([k,p])=>[({direction:\'예정 진입 15분 후 방향 (신호가 대비)\',entry:\'예정 진입 시가 유리\',risk:\'고정 정책 SL 도달\',exit:\'조기청산 정책 우위\'})[k]||k,pct(p)])):\'\'));\n html(\'v690test\',row(\'과거 학습용 가격봉\',count(r.history_bars))+row(\'검증된 일별 캐시 / 오류\',count(r.cached_days)+\' / \'+count(r.invalid_days))+row(\'독립 과거 표본\',count(r.samples))+row(\'신규 최종검증 표본\',count(r.test)+\' / 40\')+row(\'학습 / 검증\',count(b.train)+\' / \'+count(b.val))+row(\'선택 정책 검증 순수익\',pct(v.net,3))+row(\'최종검증 순수익 / 고정\',pct(q.net,3)+\' / \'+pct(q.fixed,3))+row(\'최종 Brier / 기준\',num(q.brier,4)+\' / \'+num(q.base_brier,4))+row(\'최근 모델 교체\',b.passed===true?\'통과\':b.passed===false?\'미통과\':\'대기\')+table([\'전체 과거 기술통계\',\'표본\',\'TP율\',\'순수익\'],Object.entries(r.backtest||{}).map(([k,x])=>[k,count(x.n),pct(x.tp),pct(x.net,3)]))+table([\'최종 보조모델\',\'Brier\',\'기준\'],Object.entries(q.aux||{}).map(([k,x])=>[k,num(x.brier,4),num(x.base,4)])));\n html(\'v690fail\',table([\'실시간 정책\',\'종료\',\'수익 거래율\',\'평균 순수익\'],(z.policies||[]).map(x=>[x[0],count(x[1]),pct(x[2]),pct(x[3],3)]))+table([\'전략·국면\',\'결과\',\'횟수\',\'순수익\'],Object.entries(z.failures||{}).flatMap(([k,v])=>v.map(x=>[k,x[0],count(x[1]),pct(x[2],3)])))+table([\'24시간 차단/상태\',\'횟수\'],z.scans||[])+table([\'최근 후보\',\'정책\',\'상태\',\'순수익\'],(z.recent||[]).map(x=>[date(x.start+180000)+\' \'+strategy(x.strategy)+\' \'+(x.side===1?\'LONG\':\'SHORT\'),x.policy,x.status,pct(x.net,3)])));}\nfunction render610(s){const d=s.details610||{},a=s.auto556||{},q=s.diagnostics610||{};\n if(active===\'ai\'){html(\'scan610\',row(\'최근 확정봉 분석\',date(d.scan?.[0]))+progress(\'연속 가격 입력\',d.scan?.[1]||0,32)+table([\'최근 24시간 사유\',\'분석봉\',\'후보\',\'차단\',\'등록\'],(d.counts||[]).map(x=>[x[0],count(x[1]),count(x[2]),count(x[3]),count(x[4])]))+row(\'독립 AI 별도 상태\',s.independent567?.wait_reason||\'대기\'));\n html(\'frames610\',table([\'시간대\',\'연속봉 / 220\',\'마지막 확정봉\',\'복구 상태\'],Object.entries(q).map(([k,v])=>[k+\'분\',count(v.contiguous)+\' / 220\',date(v.last==null?null:v.last+Number(k)*60000),v.error||(v.contiguous>=220?\'준비\':\'수집 중\')])));\n html(\'learn610\',progress(\'과거 일별 수집\',a.collected||0,a.days||a.configured_days||180)+progress(\'모델 과제\',a.models||0,a.total_tasks||32)+row(\'온라인 가격 학습\',count(s.price_ai610?.train||0)+\' / \'+count(s.price_ai610?.min_train||200))+progress(\'온라인 가격 검증\',s.price_ai610?.audit||0,s.price_ai610?.min_audit||100)+progress(\'온라인 수급 학습\',s.flow510?.train||0,s.flow510?.min_train||200)+progress(\'온라인 수급 검증\',s.flow510?.audit||0,s.flow510?.min_audit||100));}\n if(active===\'trades\')html(\'trades610\',table([\'신호\',\'상태\',\'진입\',\'TP / SL\',\'순수익\'],(d.trades||[]).map(t=>[date(t.start+180000)+\' · \'+(t.strategy===\'trend\'?\'추세\':\'반전\')+\' \'+(t.side===1?\'LONG\':\'SHORT\'),t.status,num(t.entry,1),num(t.tp,1)+\' / \'+num(t.sl,1),pct(t.net,2)])));\n if(active===\'settings\')html(\'rest610\',row(\'TradingView 신규 입력\',d.legacy?\'허용\':\'비활성화\')+row(\'가격 복구 오류\',s.recovery553?.error||\'없음\')+row(\'다중 시간대 REST\',Object.values(q).find(v=>v.error)?.error||\'오류 보고 없음\')+row(\'다음 REST 요청 가능\',date(Math.max(0,...Object.values(q).map(v=>v.next_rest||0)))));\n}\nfunction init610(){\n const c=$(\'candles\'),panel=$(\'chartPanel891\');const redraw=()=>{if(state)drawCandles(state)},clear=()=>{chartView891.selected=null;set(\'chartdetail610\',\'캔들 터치: OHLC · 드래그: 과거 이동 · 두 손가락: 확대/축소\')};\n for(const id of [\'smc610\',\'signals610\',\'forecast891\'])$(id).checked=true;\n $(\'tf610\').onchange=()=>{chartView891.anchor=null;clear();redraw()};for(const id of [\'smc610\',\'signals610\',\'history893\',\'forecast891\'])$(id).onchange=redraw;\n $(\'zoomIn891\').onclick=()=>chartZoom891(.75,1);$(\'zoomOut891\').onclick=()=>chartZoom891(1.33,1);\n $(\'reset610\').onclick=()=>{chartView891.anchor=null;clear();redraw()};$(\'legacy610\').onchange=e=>document.body.classList.toggle(\'showlegacy610\',e.target.checked);\n function full(on){chartView891.full=on;panel.classList.toggle(\'full891\',on);document.body.classList.toggle(\'chartLock891\',on);$(\'full891\').textContent=on?\'전체 화면 닫기\':\'전체 화면\';$(\'full891\').setAttribute(\'aria-pressed\',String(on));if(on)$(\'full891\').focus({preventScroll:true});requestAnimationFrame(redraw)}\n $(\'full891\').onclick=()=>full(!chartView891.full);document.addEventListener(\'keydown\',e=>{if(e.key===\'Escape\'&&chartView891.full)full(false)});\n function gesture(){const p=[...chartPointers891.values()],v=chartWindow891(state);if(!p.length){chartGesture891=null;return}const a=p[0],b=p[1],rect=c.getBoundingClientRect(),x=b?(a.x+b.x)/2:a.x,frac=Math.max(0,Math.min(1,(x-rect.left-8)/Math.max(1,(chartHit610?.plotRight||rect.width)-8)));chartGesture891={x,y:a.y,dist:b?Math.hypot(a.x-b.x,a.y-b.y):0,end:v.end,limit:chartView891.limit,frac,barPx:chartHit610?.barPx||1,moved:p.length>1,all:v.all}}\n c.addEventListener(\'pointerdown\',e=>{if(!state||!chartHit610||chartPointers891.size>=2||e.pointerType===\'mouse\'&&e.button!==0)return;e.preventDefault();c.setPointerCapture(e.pointerId);chartPointers891.set(e.pointerId,{x:e.clientX,y:e.clientY});gesture()});\n c.addEventListener(\'pointermove\',e=>{if(!chartPointers891.has(e.pointerId)||!chartGesture891)return;chartPointers891.set(e.pointerId,{x:e.clientX,y:e.clientY});const p=[...chartPointers891.values()],g=chartGesture891;if(p.length===2){const d=Math.hypot(p[0].x-p[1].x,p[0].y-p[1].y);if(d>8&&g.dist>8){g.moved=true;const n=Math.max(15,Math.min(300,Math.round(g.limit*g.dist/d)));chartSet891(g.end+(n-g.limit)*(1-g.frac),n,g.all)}}else{const dx=p[0].x-g.x;if(Math.abs(dx)>5||Math.abs(p[0].y-g.y)>8)g.moved=true;if(g.moved)chartSet891(g.end-Math.round(dx/Math.max(1,g.barPx)),g.limit,g.all)}});\n function release(e,cancel=false){if(!chartPointers891.has(e.pointerId))return;const g=chartGesture891,wasTwo=chartPointers891.size>1;chartPointers891.delete(e.pointerId);if(!cancel&&!wasTwo&&g&&!g.moved&&chartHit610){const x=e.clientX-c.getBoundingClientRect().left,{r,X,plotRight}=chartHit610;if(x<=plotRight){const a=r.reduce((best,v)=>Math.abs(X(v[0])-x)<Math.abs(X(best[0])-x)?v:best,r[0]);chartView891.selected=a[0];redraw()}}gesture();if(chartGesture891)chartGesture891.moved=true}\n c.addEventListener(\'pointerup\',e=>release(e));c.addEventListener(\'pointercancel\',e=>release(e,true));c.addEventListener(\'lostpointercapture\',e=>release(e,true));\n c.addEventListener(\'wheel\',e=>{if(!state||!chartHit610)return;e.preventDefault();const x=e.clientX-c.getBoundingClientRect().left,at=Math.max(0,Math.min(1,(x-8)/Math.max(1,chartHit610.plotRight-8)));chartZoom891(e.deltaY>0?1.15:.87,at)},{passive:false});\n c.tabIndex=0;c.addEventListener(\'keydown\',e=>{if(!state)return;const {all,end}=chartWindow891(state);if(e.key===\'ArrowLeft\'||e.key===\'ArrowRight\'){e.preventDefault();chartSet891(end+(e.key===\'ArrowLeft\'?-5:5),chartView891.limit,all)}else if(e.key===\'+\'||e.key===\'-\'||e.key===\'=\'){e.preventDefault();chartZoom891(e.key===\'-\'?1.25:.8,1)}});\n}\nfunction drawDepth(l){const cv=surface(\'depth\');if(!cv)return;const {g,w,h}=cv;[5,20,50].forEach((k,i)=>{const v=l[\'imb\'+k],y=15+i*(h-15)/3,x=43,width=w-105,mid=x+width/2;g.fillStyle=\'#a0aec1\';g.fillText(k+\'단계\',4,y+12);g.fillStyle=\'#2a3544\';g.fillRect(x,y,width,15);g.fillStyle=\'#8795a7\';g.fillRect(mid,y-2,1,19);if(v!=null){g.fillStyle=v>=0?\'#41d7b4\':\'#ff7482\';g.fillRect(mid+Math.min(0,v)*width/2,y,Math.abs(v)*width/2,15)}g.fillStyle=\'#a0aec1\';g.textAlign=\'right\';g.fillText(pct(v),w-4,y+12);g.textAlign=\'left\'})}\nfunction drawHeat(hs){const cv=surface(\'heat\');if(!cv)return;const {g,w,h}=cv;if(!hs.length){noChart(g,w,h,\'실제 주문장 관측 대기\');return}const low=Math.floor(Math.min(...hs.map(a=>a[2]))/5)*5,high=Math.ceil(Math.max(...hs.map(a=>a[3]))/5)*5+5,first=hs[0][0],last=hs[hs.length-1][0]+60000,right=w-63,bottom=h-25,top=14,dx=(right-8)*60000/Math.max(60000,last-first),Y=p=>bottom-(p-low)/Math.max(5,high-low)*(bottom-top),max=Math.max(.001,...hs.flatMap(a=>a[4].map(v=>v[1]+v[2])));for(const a of hs){const x=5+(a[0]-first)/Math.max(60000,last-first)*(right-8);for(const v of a[4]){let n=Math.log1p(v[1]+v[2])/Math.log1p(max);g.fillStyle=v[1]>=v[2]?`rgba(65,215,180,${n})`:`rgba(241,150,75,${n})`;g.fillRect(x,Y(v[0]+5),Math.max(1,dx-.5),Math.max(1,Y(v[0])-Y(v[0]+5)))}g.fillStyle=\'#edf2f9\';g.fillRect(x,Y(a[1]),Math.max(1,dx-.5),1.5)}g.fillStyle=\'#a0aec1\';g.textAlign=\'right\';for(let i=0;i<=4;i++){let p=low+(high-low)*i/4;g.fillText(num(p,0),w-4,Y(p)+4)}g.textAlign=\'left\';g.fillText(time(first).slice(0,5),5,h-6);g.textAlign=\'right\';g.fillText(time(last).slice(0,5),right,h-6)}\nconst renderers={market:renderMarket,ai:renderAI,trades:renderTrades,liquidity:renderLiquidity,settings:renderSettings};\nfunction render(){if(!state)return;const s=state;set(\'version610\',s.version||\'V8.9.3\');const open=[...$(active).querySelectorAll(\'details\')].map(d=>d.open);renderers[active](s);render610(s);$(active).querySelectorAll(\'details\').forEach((d,i)=>{if(open[i])d.open=true});$(\'connection\').className=\'status \'+(s.connected?\'good\':\'warn\');set(\'connection\',s.connected?\'거래소 연결\':\'거래소 대기\');set(\'updated\',\'· \'+time(lastGood)+\' 갱신 (KST)\')}\nfunction tab(k){active=k;document.querySelectorAll(\'[role=tab]\').forEach(b=>b.setAttribute(\'aria-selected\',String(b.dataset.tab===k)));document.querySelectorAll(\'[role=tabpanel]\').forEach(p=>p.hidden=p.id!==k);window.scrollTo(0,0);render()}\ndocument.querySelectorAll(\'[role=tab]\').forEach(b=>b.addEventListener(\'click\',()=>tab(b.dataset.tab)));let testing=false;$(\'tgtest\').onclick=async()=>{if(testing)return;testing=true;$(\'tgtest\').disabled=true;try{const r=await fetch(\'/api/telegram-test\',{method:\'POST\',headers:{\'X-SmartMoney-Test\':\'1\'}});set(\'tgresult\',r.ok?\'전송 대기열 등록 · 실제 성공은 전송 상태 확인\':\'요청 실패 (\'+r.status+\')\')}catch(e){set(\'tgresult\',\'연결 실패\')}finally{testing=false;if(state)renderSettings(state)}};\nasync function update(){if(busy)return;busy=true;const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),10000);try{const r=await fetch(\'/api/state\',{cache:\'no-store\',signal:controller.signal});if(!r.ok)throw Error(\'HTTP \'+r.status);state=await r.json();lastGood=Date.now();render();$(\'error\').hidden=true}catch(e){$(\'connection\').className=\'status bad\';set(\'connection\',\'갱신 실패\');$(\'error\').hidden=false;set(\'error\',\'서버 응답 또는 화면 갱신 실패 · \'+(lastGood?\'마지막 정상 수치 \'+time(lastGood)+\' 유지\':\'연결 확인 필요\'));if(state&&active===\'market\'){try{drawCandles(state)}catch(_){}}}finally{clearTimeout(timer);busy=false}}\ninit610();window.addEventListener(\'resize\',()=>{if(!state)return;if(active===\'market\')drawCandles(state);if(active===\'liquidity\'){drawDepth(state.depth519?.live||{});drawHeat(state.research530?.heat||[])}});document.addEventListener(\'visibilitychange\',()=>{if(!document.hidden)update()});update();setInterval(()=>{if(!document.hidden)update()},2000);\n</script></body></html>\n'

def make_app(c,password,token,run_ws=True):
    @web.middleware
    async def auth(req,handler):
        # Public read-only dashboard. Webhooks and every other endpoint retain authentication.
        if req.method in ('GET','HEAD') and req.path in ('/','/api/state','/health'): return await handler(req)
        if req.path.startswith('/hook/'):
            if not secrets.compare_digest(req.path.removeprefix('/hook/'),token): raise web.HTTPNotFound()
        else:
            expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
            if not secrets.compare_digest(req.headers.get('Authorization',''),expected): raise web.HTTPUnauthorized(headers={'WWW-Authenticate':'Basic realm="SmartMoney"'})
        return await handler(req)
    app=web.Application(middlewares=[auth],client_max_size=4000000)
    async def home(req):
        page=PAGE.replace('<body>','<body class="public-view">',1) if req.path=='/' else PAGE
        return web.Response(text=page,content_type='text/html',headers={'Cache-Control':'no-store'})
    async def state(req):
        payload=c.state()
        private_values=tuple(v for v in (password,token,os.getenv('TELEGRAM_BOT_TOKEN','')) if v)
        def scrub(v):
            if isinstance(v,str):
                for secret in private_values: v=v.replace(secret,'[redacted]')
                return v
            if isinstance(v,dict): return {k:scrub(x) for k,x in v.items()}
            if isinstance(v,(list,tuple)): return [scrub(x) for x in v]
            return v
        return web.json_response(scrub(payload),headers={'Cache-Control':'no-store'})
    async def hook(req):
        if os.getenv('ENABLE_LEGACY_TV','0')!='1':return web.json_response({'ok':True,'ignored':'external only'})
        raw=(await req.text()).strip()
        if len(raw.encode())>4096: raise web.HTTPRequestEntityTooLarge(max_size=4096,actual_size=len(raw.encode()))
        if raw.startswith('{'):
            try:
                envelope=json.loads(raw)
                if not isinstance(envelope,dict) or set(envelope)-{'chat_id','text'} or not isinstance(envelope.get('text'),str):raise ValueError()
                raw=envelope['text'].strip()
            except (ValueError,TypeError):raise web.HTTPBadRequest(text='Unexpected JSON alert format')
        # Existing V4.26 B alert() message. Display only; not an order or training input.
        is_b=bool(re.fullmatch(r'V4\.27 (LONG|SHORT) \| [^|\r\n]{1,60} \| [0-9.]+ \| P [^|\r\n]{1,30} \| [^\r\n]{1,80}',raw))
        is_a=bool(re.fullmatch(r'(반전|추세) (롱|숏) \| AI TP 선도달 확률 추정 [0-9.]+% \| [^|\r\n]{1,60} \| 신호가 [0-9.]+ \| TP [0-9.]+% SL [0-9.]+% \| ROI567',raw))
        research=re.fullmatch(r'ROI567_RESEARCH \| (LONG|SHORT) \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| ([0-9.]+) \| P ([0-9.]+)%',raw)
        if research:
            try: ref=finite(research[3]); p=finite(research[4])/100
            except ValueError:raise web.HTTPBadRequest(text='Invalid research values')
            if not (ref>0 and 0<=p<=1):raise web.HTTPBadRequest(text='Invalid research values')
            t=now(); side=1 if research[1]=='LONG' else -1; model=c.research530
            event=f'A_research:{bucket(t)}:{side}'
            if c.db.execute('SELECT 1 FROM memory567 WHERE at>=? AND at<? AND side=?',(bucket(t),bucket(t)+STEP,side)).fetchone():return web.json_response({'ok':True,'research':'duplicate'})
            if c.db.execute("SELECT count(*) FROM paper567 WHERE strategy='TV_train' AND status IN ('waiting','open')").fetchone()[0]>=120:return web.json_response({'ok':True,'research':'capacity'})
            x=model.features(t,side,p)
            if x[3]!=1:return web.json_response({'ok':True,'research':'flow unavailable'})
            if model.add(event,'TV_train','A_research',t,side,ref):
                c.db.execute('INSERT INTO memory567 VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL)',(event,t,'A_research',side,json.dumps(x),p,json.dumps(model.probs(x)),-1,0,0))
                c.db.commit()
            return web.json_response({'ok':True,'research':'training only'})
        if not (is_a or is_b): raise web.HTTPBadRequest(text='Unexpected alert format')
        t=now()
        if is_b:
            m=re.fullmatch(r'V4\.27 (LONG|SHORT) \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| ([0-9.]+) \| P ([0-9.]+)% \| [^\r\n]{1,80}',raw)
            if not m or not (math.isfinite(float(m[3])) and float(m[3])>0 and BE567<float(m[4])/100<=1):raise web.HTTPBadRequest(text='Invalid B ROI567 signal')
        if is_a and not c.confirm567.receive(raw,t):raise web.HTTPBadRequest(text='Invalid A signal or symbol')
        if is_a: c.a561.receive(raw,t)
        if not any(a['text']==raw and t-a['at']<60000 for a in c.alerts):
            c.db.execute('INSERT INTO tv58_alerts(at,text) VALUES(?,?)',(t,raw))
            c.db.execute('DELETE FROM tv58_alerts WHERE id <= (SELECT COALESCE(MAX(id),0)-1000 FROM tv58_alerts)')
            side=raw.split()[1] if is_b else ('LONG' if raw.split()[1]=='롱' else 'SHORT'); decision=c.research530.receive(raw,t); c.risk546.receive(raw,t,decision); paths=c.path519.state(t,c.connected and c.acks and t-c.last<30000); ext=next((v for v in paths if v['h']==5),{}); p=ext.get('p_up')
            agreement='외부 AI 검증 대기' if p is None else '방향 일치' if (p>=.5)==(side=='LONG') else '방향 불일치'
            context=dict(direction=side,agreement=agreement,p_up=p,target=ext.get('target'),model=ext.get('winner'),kind='15분 종가 방향과 비교 · TP/SL 아님',research530=decision)
            c.db.execute('INSERT INTO tv519_context(at,text,context) VALUES(?,?,?)',(t,raw,json.dumps(context,ensure_ascii=False)))
            if (is_b and c.confirm567.braw) or (is_a and c.confirm567.raw): c.notify519.enqueue('tv',format_tv_alert(raw,agreement,p,decision['decision'] if decision else None)); c.db.commit()
            c.alerts.append({'at':t,'text':raw}); c.alerts=c.alerts[-50:]
        c.db.commit()
        return web.json_response({'ok':True})
    async def export(req):
        table={'bars.csv':'bars','forecasts.csv':'ai58_forecasts','flow510.csv':'flow510_bars','flow_forecasts.csv':'ai510_flow_forecasts','price_forecasts.csv':'ai510_price_forecasts','depth519.csv':'depth519_bars','path519.csv':'path519_forecasts','tv519.csv':'tv519_context','telegram519.csv':'notify519','paper567.csv':'paper567','memory567.csv':'memory567','legacy_paper530.csv':'paper530','legacy_memory530.csv':'memory530','heat530.csv':'heat530','advanced545.csv':'adv545_forecasts','adjusted545.csv':'adv545_adjusted','risk_events.csv':'risk567_events','risk_trades.csv':'risk567_trades','risk_moves.csv':'risk567_moves','a_confirm.csv':'confirm567','a_audit.csv':'audit567_events','a_audit_trades.csv':'audit567_trades','a_shadow.csv':'audit567_choices','exit_warnings.csv':'exit567_events','exit_shadow.csv':'exit567_shadow','a_plan.csv':'a567_plans','a_plan_trades.csv':'a567_trades'}.get(req.match_info['filename'])
        if table is None: raise web.HTTPNotFound()
        cur=c.db.execute('SELECT * FROM '+table+' ORDER BY '+('id' if table in ('tv519_context','notify519','paper567','paper530','risk567_moves') else 'at' if table in ('memory567','memory530','heat530','risk567_events','confirm567') else 'event,policy' if table=='risk567_trades' else 'close,side' if table in ('audit567_events','audit567_trades','audit567_choices','a567_plans','a567_trades') else 'start'))
        buf=io.StringIO(); writer=csv.writer(buf); writer.writerow([d[0] for d in cur.description]); writer.writerows(cur)
        return web.Response(text=buf.getvalue(),content_type='text/csv',headers={'Content-Disposition':'attachment; filename='+req.match_info['filename'],'Cache-Control':'no-store'})
    async def health(req): return web.json_response({'server':'ok','version':VERSION})
    async def telegram_test(req):
        if req.headers.get('X-SmartMoney-Test')!='1': raise web.HTTPForbidden()
        if not c.notify519.enabled: raise web.HTTPBadRequest(text='Telegram variables missing')
        if c.db.execute("SELECT 1 FROM notify519 WHERE kind='test' AND at>?",(now()-60000,)).fetchone(): raise web.HTTPTooManyRequests()
        c.notify519.enqueue('test','SmartMoney · 연결 테스트\n텔레그램 연결 확인용 · 자동 주문 없음'); c.db.commit(); return web.json_response({'queued':True})
    async def pretrain_import(req):
        if req.headers.get('X-SmartMoney-Import')!='1' or req.content_type!='application/json': raise web.HTTPForbidden()
        try:
            if len(await req.read())>32768:raise ValueError('파일 크기 초과')
            return web.json_response(c.pre533.install(await req.json(),now()))
        except (ValueError,TypeError,KeyError,OverflowError) as e: return web.json_response({'error':str(e)[:180]},status=400)
    async def advanced_import(req):
        if req.headers.get('X-SmartMoney-Import')!='1' or req.content_type!='application/json': raise web.HTTPForbidden()
        try:return web.json_response(c.adv545.install(await req.json(),now()))
        except (ValueError,TypeError,KeyError,OverflowError,RecursionError) as e:return web.json_response({'error':str(e)[:180]},status=400)
    async def roi_import(req):
        if req.headers.get('X-SmartMoney-Import')!='1' or req.content_type!='application/json':raise web.HTTPForbidden()
        try:return web.json_response(c.roi554.install(await req.json(),now()))
        except (ValueError,TypeError,KeyError,OverflowError,RecursionError) as e:return web.json_response({'error':str(e)[:180]},status=400)
    app.router.add_post('/api/roi554',roi_import)
    app.router.add_post('/api/advanced545',advanced_import)
    app.router.add_post('/api/pretrain533',pretrain_import)
    app.router.add_post('/api/telegram-test',telegram_test); app.router.add_get('/',home); app.router.add_get('/admin',home); app.router.add_get('/api/state',state); app.router.add_get('/health',health); app.router.add_get('/export/{filename}',export); app.router.add_post('/hook/{token}',hook)
    async def lifecycle(app):
        tasks=[asyncio.create_task(collect(c)),asyncio.create_task(recover553(c)),asyncio.create_task(c.notify519.run()),asyncio.create_task(c.confirm567.run()),asyncio.create_task(c.auto556.run()),asyncio.create_task(c.exit560.run()),asyncio.create_task(c.a561.run()),asyncio.create_task(c.trend565.run()),asyncio.create_task(c.platform690.run()),asyncio.create_task(c.market790.run()),asyncio.create_task(c.intelligence890.run())] if run_ws else []
        yield
        for task in tasks: task.cancel()
        if tasks: await asyncio.gather(*tasks,return_exceptions=True)
        c.db.close()
    app.cleanup_ctx.append(lifecycle)
    return app
if __name__=='__main__':
    if len(sys.argv)==3 and sys.argv[1]=='--auto556-worker':raise SystemExit(auto_worker(Path(sys.argv[2])))
    password=os.environ.get('DASH_PASSWORD',''); token=os.environ.get('WEBHOOK_TOKEN','')
    if len(password)<16 or len(token)<24 or not re.fullmatch(r'[A-Za-z0-9_-]+',token): raise SystemExit('Set DASH_PASSWORD (16+ chars) and WEBHOOK_TOKEN (24+ URL-safe chars).')
    folder=Path(os.environ.get('DATA_DIR','/data')); folder.mkdir(parents=True,exist_ok=True)
    web.run_app(make_app(Collector(folder/'live.sqlite3'),password,token),host='0.0.0.0',port=int(os.environ.get('PORT','8080')),access_log=None)
