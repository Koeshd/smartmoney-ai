import asyncio, os, json, time, secrets, base64, sqlite3, re, math, csv, io
from collections import OrderedDict
from pathlib import Path
from aiohttp import web, ClientSession, WSMsgType

SYMBOL='BTCUSDT'; STEP=180000
URL='wss://stream.bybit.com/v5/public/linear'
TOPICS=[f'publicTrade.{SYMBOL}',f'orderbook.1.{SYMBOL}',f'kline.3.{SYMBOL}']
def now(): return int(time.time()*1000)
def bucket(t): return t//STEP*STEP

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
TOPICS += [DEPTH,TICKER,LIQ]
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
        if self.enabled: self.db.execute('INSERT INTO notify519(at,kind,body) VALUES(?,?,?)',(now(),kind,body[:3500]))
    def state(self):
        counts=dict(self.db.execute('SELECT status,count(*) FROM notify519 GROUP BY status').fetchall()); return dict(enabled=self.enabled,research=self.research,counts=counts)
    async def run(self):
        if not self.enabled: return
        async with ClientSession() as session:
            while True:
                t=now(); self.db.execute("UPDATE notify519 SET status='expired' WHERE status='pending' AND at<?",(t-300000,)); self.db.commit()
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
TP530=.0015; SL530=.0045; COST530=.00095; HOLD530=120
OFFSETS530=(0.0005,0.001,0.0015)
class Research530:
    names=('short','medium','long'); rates=(.12,.04,.012); dim=34
    def __init__(self,c):
        self.c=c; self.db=c.db
        self.db.executescript('''CREATE TABLE IF NOT EXISTS paper530(id INTEGER PRIMARY KEY, event TEXT NOT NULL, strategy TEXT NOT NULL, source TEXT, at INTEGER, side INTEGER, ref REAL, due INTEGER, limit_px REAL, entry REAL, entered INTEGER, last_bar INTEGER, status TEXT, exit_px REAL, ended INTEGER, net REAL, UNIQUE(event,strategy));
        CREATE INDEX IF NOT EXISTS paper530_active ON paper530(status,strategy);
        CREATE TABLE IF NOT EXISTS memory530(event TEXT PRIMARY KEY, at INTEGER, source TEXT, side INTEGER, x TEXT, tv_p REAL, probs TEXT, pick INTEGER, accepted INTEGER, audit INTEGER, outcome INTEGER, net REAL, ended INTEGER);
        CREATE TABLE IF NOT EXISTS model530(id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT);
        CREATE TABLE IF NOT EXISTS heat530(at INTEGER PRIMARY KEY, mid REAL, lo REAL, hi REAL, levels TEXT);''')
        row=self.db.execute('SELECT payload FROM model530 WHERE id=1').fetchone()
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
        rows=self.db.execute("SELECT tv_p,probs,outcome,net,accepted,pick FROM memory530 WHERE audit=1 AND outcome IS NOT NULL AND json_extract(x,'$[3]')=1 ORDER BY ended DESC LIMIT 500").fetchall()
        n=len(rows); out=[]; recent=rows[:50]
        for i in range(3):
            pp=[(r[0],json.loads(r[1])[i],r[2],r[3]) for r in rows]; rr=pp[:50]
            chosen=[r for r in pp if r[1]>=.70]; rc=[r for r in rr if r[1]>=.70]
            avg=lambda a,j:sum(v[j] for v in a)/len(a) if a else None
            bs=lambda a,j:sum((v[j]-v[2])**2 for v in a)/len(a) if a else None
            b=bs(pp,1); base=bs(pp,0); rb=bs(rr,1); rbase=bs(rr,0)
            ok=n>=100 and len(chosen)>=max(40,math.ceil(.7*n)) and len(rc)>=35 and b<base and rb<rbase and avg(chosen,2)>=avg(pp,2) and avg(chosen,3)>=avg(pp,3) and avg(rc,3)>=avg(rr,3)
            out.append(dict(name=self.names[i],n=n,kept=len(chosen),brier=b,base_brier=base,recent_brier=rb,win=avg(chosen,2),net=avg(chosen,3),ready=bool(ok)))
        return out
    def add(self,event,strategy,source,t,side,ref,limit=None):
        if self.db.execute("SELECT 1 FROM paper530 WHERE strategy=? AND status IN ('waiting','open')",(strategy,)).fetchone(): return False
        # Strictly future full bar, not the already elapsed signal candle.
        due=bucket(t)+STEP
        return bool(self.db.execute('INSERT OR IGNORE INTO paper530(event,strategy,source,at,side,ref,due,limit_px,status) VALUES(?,?,?,?,?,?,?,?,?)',(event,strategy,source,t,side,ref,due,limit,'waiting')).rowcount)
    def receive(self,raw,t):
        b=re.fullmatch(r'V4\.26 (LONG|SHORT) \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| ([0-9.]+) \| P ([0-9.]+)% \| ([^\r\n]{1,80})',raw)
        a=re.fullmatch(r'(반전|추세) (롱|숏) \| AI 승리 확률 추정 ([0-9.]+)% \| (BTCUSDT(?:\.P)?|BYBIT:BTCUSDT(?:\.P)?) \| 신호가 ([0-9.]+) \| TP ([0-9.]+)% SL ([0-9.]+)%',raw)
        try:
            if b: side=1 if b[1]=='LONG' else -1; ref=finite(b[3]); p=finite(b[4])/100; source='A_relay' if b[5]=='A 기본 대체' else 'B_verified'
            elif a and abs(float(a[6])-.15)<1e-9 and abs(float(a[7])-.45)<1e-9: side=1 if a[2]=='롱' else -1; ref=finite(a[5]); p=finite(a[3])/100; source='A_direct'
            else: return None
        except ValueError: return None
        if not (ref>0 and 0<=p<=1): return None
        event=f'{source}:{bucket(t)}:{side}'
        self.add(event,source,source,t,side,ref)
        # One pooled baseline to avoid overlapping labels or duplicated A relay/direct signals.
        if not self.add(event,'TV_pool',source,t,side,ref): return dict(source=source,decision='기존 모의 포지션 추적 중')
        x=self.features(t,side,p); pp=self.probs(x); stats=self.comparison(); choices=[i for i,v in enumerate(stats) if v['ready']]
        pick=min(choices,key=lambda i:stats[i]['recent_brier']) if choices else -1
        accepted=pick>=0 and pp[pick]>=.70 and self.m['n']>=200 and x[3]==1 and self.c.connected and self.c.acks and 0<=t-self.c.last<30000
        self.db.execute('INSERT INTO memory530 VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL)',(event,t,source,side,json.dumps(x),p,json.dumps(pp),pick,int(accepted),int(self.m['n']>=200)))
        if accepted: self.add(event,'integrated',source,t,side,ref)
        if not self.db.execute("SELECT 1 FROM paper530 WHERE strategy LIKE 'limit_%' AND status IN ('waiting','open')").fetchone():
            self.add(event,'limit_market',source,t,side,ref)
            for off in OFFSETS530: self.add(event,f'limit_{off*10000:.0f}bp',source,t,side,ref,ref*(1-side*off))
        return dict(source=source,decision='통합 모의 후보' if accepted else '통합 검증 대기/보류',p=pp[pick] if pick>=0 else None,model=self.names[pick] if pick>=0 else None)
    def settle(self,s):
        row=self.db.execute('SELECT o,h,l,c,usable FROM bars WHERE start=?',(s,)).fetchone()
        if not row: return
        o,h,l,c,usable=row
        for id,event,strategy,side,due,limit,entry,entered,last,status in self.db.execute("SELECT id,event,strategy,side,due,limit_px,entry,entered,last_bar,status FROM paper530 WHERE status IN ('waiting','open') AND due<=?",(s,)).fetchall():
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
            self.db.execute('UPDATE paper530 SET entry=?,entered=?,last_bar=?,status=?,exit_px=?,ended=?,net=? WHERE id=?',(entry,entered,s,reason or status,px,s+STEP if reason else None,net,id))
            if strategy=='TV_pool' and reason:
                if net is not None:
                    mem=self.db.execute('SELECT x FROM memory530 WHERE event=? AND outcome IS NULL',(event,)).fetchone()
                    if mem:
                        y=int(net>0); x=json.loads(mem[0]); pp=self.probs(x)
                        for i,lr in enumerate(self.rates): self.m['w'][i]=[max(-8,min(8,w+lr*((y-pp[i])*v-.001*w))) for w,v in zip(self.m['w'][i],x)]
                        self.m['n']+=1; self.db.execute('UPDATE memory530 SET outcome=?,net=?,ended=? WHERE event=?',(y,net,s+STEP,event)); self.db.execute('INSERT OR REPLACE INTO model530 VALUES(1,?)',(json.dumps(self.m),))
                else: self.db.execute('UPDATE memory530 SET ended=? WHERE event=?',(s+STEP,event))
    def external(self,t,s):
        if not self.c.connected or not self.c.acks or not 0<=t-self.c.last<30000: return
        r=self.c.path519.state(t,True)[0]
        if r['start']!=s+STEP or r['p_up'] is None or max(r['p_up'],1-r['p_up'])<.70: return
        side=1 if r['p_up']>=.5 else -1
        self.add(f'ext:{s}','external','external',t,side,r['origin'])
    def state(self,t):
        stats={}
        for strategy in ('A_direct','A_relay','B_verified','TV_pool','external','integrated','limit_market','limit_5bp','limit_10bp','limit_15bp'):
            rows=self.db.execute('SELECT status,net,entry,ended FROM paper530 WHERE strategy=? ORDER BY ended,id',(strategy,)).fetchall(); valid=[r[1] for r in rows if r[1] is not None]; counts={k:sum(r[0]==k for r in rows) for k in ('waiting','open','TP','SL','timeout','gap','unfilled')}
            eq=peak=dd=0.; streak=maxstreak=0
            for v in valid:
                eq+=v; peak=max(peak,eq); dd=max(dd,peak-eq); streak=streak+1 if v<=0 else 0; maxstreak=max(maxstreak,streak)
            resolved=len(valid)+counts['unfilled']; stats[strategy]=dict(n=len(rows),settled=len(valid),win=sum(v>0 for v in valid)/len(valid) if valid else None,avg=sum(valid)/len(valid) if valid else None,net=eq,drawdown=dd,max_loss_streak=maxstreak,fill=len(valid)/resolved if resolved else None,per_intent=eq/resolved if resolved else None,**counts)
        # Only compare fully resolved common intents; do not silently drop missed fills.
        groups={}
        for event,k,status,net in self.db.execute("SELECT event,strategy,status,net FROM paper530 WHERE strategy LIKE 'limit_%'"):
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
            n,w,loss=self.db.execute('SELECT count(*),coalesce(sum(outcome),0),coalesce(sum(1-outcome),0) FROM memory530 WHERE outcome IS NOT NULL AND (? IS NULL OR ended>=?)',(duration,t-duration if duration else 0)).fetchone(); memory[key]=dict(n=n,win=w,loss=loss)
        failure=self.db.execute("SELECT source,side,CASE WHEN json_extract(x,'$[3]')=0 THEN 'missing' WHEN json_extract(x,'$[6]')>.15 THEN 'up' WHEN json_extract(x,'$[6]')<-.15 THEN 'down' ELSE 'flat' END AS regime,count(*),sum(outcome) FROM memory530 WHERE outcome IS NOT NULL GROUP BY source,side,regime").fetchall()
        recent=self.db.execute('SELECT strategy,source,side,at,entry,status,net FROM paper530 ORDER BY id DESC LIMIT 15').fetchall()
        last=self.db.execute('SELECT at,source,probs,pick,accepted FROM memory530 ORDER BY at DESC LIMIT 1').fetchone()
        lr=self.db.execute("SELECT at,side,ref FROM paper530 WHERE strategy='limit_market' ORDER BY id DESC LIMIT 1").fetchone()
        limit_levels=dict(at=lr[0],side=lr[1],ref=lr[2],prices={f'limit_{off*10000:.0f}bp':lr[2]*(1-lr[1]*off) for off in OFFSETS530},expires=bucket(lr[0])+6*STEP) if lr else None
        return dict(stats=stats,limit_compare=lc,limit_pick=limit_pick,limit_levels=limit_levels,heat=[[a,m,l,h,json.loads(v)] for a,m,l,h,v in reversed(heat)],memory=memory,models=self.comparison(),trained=self.m['n'],failure=failure,recent=recent,last=dict(at=last[0],source=last[1],probs=json.loads(last[2]),pick=last[3],accepted=bool(last[4])) if last else None)

class Collector:
    def __init__(self, path):
        self.db=sqlite3.connect(path)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('CREATE TABLE IF NOT EXISTS bars (start INTEGER PRIMARY KEY, o REAL,h REAL,l REAL,c REAL,volume REAL,buy REAL,sell REAL,delta REAL,trades INTEGER,book_imb REAL,book_n INTEGER,usable INTEGER,reason TEXT)')
        self.db.execute('CREATE TABLE IF NOT EXISTS tv58_alerts (id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER, text TEXT)')
        self.db.commit()
        self.ai=FlowAI(self.db)
        self.db.execute('CREATE TABLE IF NOT EXISTS flow510_bars (start INTEGER PRIMARY KEY, large_buy REAL NOT NULL, large_sell REAL NOT NULL, large_n INTEGER NOT NULL)')
        self.flow510=Flow510(self.db,'flow'); self.price510=Flow510(self.db,'price')
        self.depth519=Depth519(self.db); self.path519=Path519(self.db,self.flow510); self.notify519=Notify519(self.db); self.db.commit()
        self.storage_mounted=bool(os.path.ismount(Path(path).parent))
        self.bars={}; self.klines={}; self.book={}; self.seen=OrderedDict(); self.live={}; self.connected=False; self.start=0; self.last=0; self.error=''; self.alerts=[dict(at=a,text=x) for a,x in reversed(self.db.execute('SELECT at,text FROM tv58_alerts ORDER BY id DESC LIMIT 50').fetchall())]; self.acks=False
        self.research530=Research530(self); self.db.commit()
    def begin(self,t):
        self.depth519.reset(); self.connected=True; self.start=t; self.last=t; self.acks=False; self.live={}; self.bars.clear(); self.klines.clear(); self.book.clear()
    def end(self): self.depth519.reset(); self.connected=False; self.acks=False; self.bars.clear(); self.klines.clear(); self.book.clear()
    def feed(self,m,t):
        self.last=t
        if m.get('op')=='subscribe':
            if m.get('success') is not True: raise ValueError('subscribe failed')
            self.acks=True; self.start=t
        topic=m.get('topic',''); data=m.get('data')
        if topic in (DEPTH,TICKER,LIQ):
            self.depth519.feed(m,t,self.start)
            if topic==DEPTH: self.research530.heat(t)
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
        elif topic==TOPICS[2]:
            for k in data:
                if k.get('confirm') is True: self.klines[int(k['start'])]=k
    def flush(self,t):
        # Allow a 15-second arrival grace; compare aggregate size to exchange bar volume.
        for s,k in sorted(self.klines.items()):
            if t<s+STEP+15000: continue
            a=self.bars.pop(s,newbar()); b=self.book.pop(s,{})
            volume=float(k['volume']); tot=a['buy']+a['sell']; reasons=[]
            if not self.connected or not self.acks or self.start>s: reasons.append('partial_session')
            if len(b)<120: reasons.append('book_sparse')
            if abs(tot-volume)>max(0.00001,volume*0.001): reasons.append('volume_mismatch')
            values=[s,*[float(k[x]) for x in ('open','high','low','close','volume')],a['buy'],a['sell'],a['buy']-a['sell'],a['trades'],sum(b.values())/len(b) if b else None,len(b),int(not reasons),','.join(reasons) or 'checks_passed']
            old=self.db.execute('SELECT MAX(start) FROM bars').fetchone()[0]
            inserted=self.db.execute('INSERT OR IGNORE INTO bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',values).rowcount
            if inserted:
                self.db.execute('INSERT INTO flow510_bars VALUES(?,?,?,?)',(s,a['large_buy'],a['large_sell'],a['large_n']))
                self.depth519.settle(s,not reasons)
                if old is None or s>old:
                    self.ai.step(s); self.flow510.step(s); self.price510.step(s); self.path519.step(s)
                    self.research530.settle(s); self.research530.external(t,s)
                    if self.notify519.enabled and self.notify519.research:
                        r=self.path519.state(t,self.connected and self.acks and t-self.last<30000)[0]
                        if r['start']==s+STEP and r['p_up'] is not None:
                            self.notify519.enqueue('research','SmartMoney V5.19 연구용 방향 예측 | 15분 후 상승 %.1f%% | 모델 %s | TP/SL 승률 아님 · 자동 주문 없음'%(r['p_up']*100,r['winner']))
            self.db.commit(); del self.klines[s]
        self.depth519.prune(t)
        for d in (self.bars,self.book):
            for s in list(d):
                if s<t-3*STEP: del d[s]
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
        return {'research530':self.research530.state(t),'depth519':depth,'path519':paths,'candles519':candles,'tv519':dict(at=context[0],text=context[1],context=json.loads(context[2])) if context else None,'telegram519':self.notify519.state(),'flow510':f,'cvd510':cvd,'connected':self.connected and self.acks and t-self.last<30000,'last_ms':self.last,'error':self.error,'live':self.live,'bar':dict(a,delta=a['buy']-a['sell'],buy_pct=100*a['buy']/total if total else None,partial=self.start>start or not self.connected),'stored':n,'checks_passed':u,'rows':rows,'alerts':self.alerts[-10:],'ai':ai,'storage_mounted':self.storage_mounted,'volume_env':os.environ.get('RAILWAY_VOLUME_MOUNT_PATH','')}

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

PAGE='''<!doctype html><html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>SmartMoney V5.31 UI</title><style>
:root{--bg:#09111d;--bg2:#0f1728;--card:#162235;--card2:#1b2a40;--line:rgba(255,255,255,.08);--txt:#eef4ff;--muted:#98a8c3;--teal:#59d5bd;--blue:#67aefc;--green:#1fd08a;--amber:#f7b955;--red:#ee6b6b;--shadow:0 12px 30px rgba(0,0,0,.25)}
*{box-sizing:border-box}html,body{margin:0;padding:0}body{font:15px/1.55 system-ui,-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;background:linear-gradient(180deg,#08101b,#0e1627 35%,#0a1220);color:var(--txt);padding:16px}a{color:var(--teal);text-decoration:none}a:hover{text-decoration:underline}.sm-wrap{max-width:1120px;margin:0 auto}h1{font-size:30px;line-height:1.15;margin:0 0 6px}h2{font-size:18px;margin:0 0 12px}small{color:var(--muted)}p{margin:8px 0}.num{font-size:42px;font-weight:800;letter-spacing:-.03em}
section,details.sm-details{background:var(--card);padding:18px;border-radius:24px;margin:14px 0;border:1px solid var(--line);box-shadow:var(--shadow)}
body>.sm-wrap>section:first-of-type{background:linear-gradient(135deg,rgba(89,213,189,.14),rgba(103,174,252,.10) 55%,rgba(255,255,255,.03));padding:22px 20px;border-radius:28px}
body>.sm-wrap>section:first-of-type #status{display:inline-flex;padding:8px 12px;border-radius:999px;background:rgba(31,208,138,.14);color:#caffed;font-weight:700;border:1px solid rgba(31,208,138,.22)}
body>.sm-wrap>section:first-of-type #status:before{content:'●';font-size:10px;margin-right:8px;color:#1fd08a}
body>.sm-wrap>section:first-of-type .num{margin-top:10px}
canvas{width:100%;height:200px;background:linear-gradient(180deg,rgba(255,255,255,.02),rgba(255,255,255,.01));border-radius:16px}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:13px;line-height:1.6;padding:14px;border-radius:16px;background:rgba(7,13,24,.46);border:1px solid rgba(255,255,255,.05)}
button{padding:11px 14px;background:linear-gradient(90deg,#2a3b56,#304868);color:#fff;border:0;border-radius:14px;font-weight:700}.linkrow a{display:inline-flex;align-items:center;padding:10px 12px;margin:6px 8px 0 0;border-radius:12px;background:rgba(255,255,255,.04);border:1px solid var(--line)}
summary{list-style:none;cursor:pointer;font-weight:800;font-size:17px;display:flex;justify-content:space-between;align-items:center}summary::-webkit-details-marker{display:none}summary:after{content:'열기';font-size:12px;color:var(--muted)}details[open]>summary:after{content:'접기'}.sm-detail-body{padding-top:14px}.sm-kicker{display:block;color:var(--muted);margin-bottom:14px}.sm-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}.sm-grid .wide{grid-column:1/-1}.sm-tags{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin-top:14px}.sm-tag{background:rgba(255,255,255,.04);border:1px solid var(--line);border-radius:18px;padding:12px 14px}.sm-tag b{display:block;font-size:12px;color:var(--muted);font-weight:600;margin-bottom:8px}.sm-tag span{font-size:19px;font-weight:800;letter-spacing:-.02em}.sm-sub{font-size:12px;color:var(--muted);margin-top:4px;display:block}.muted{color:var(--muted)}.mono-block{white-space:pre-wrap;overflow-wrap:anywhere;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:13px;line-height:1.6;padding:14px;border-radius:16px;background:rgba(7,13,24,.46);border:1px solid rgba(255,255,255,.05)}
@media (max-width:900px){.sm-grid{grid-template-columns:1fr}.sm-tags{grid-template-columns:repeat(2,minmax(0,1fr))}.num{font-size:36px}}@media (max-width:640px){body{padding:12px}section,details.sm-details{border-radius:18px;padding:16px}.num{font-size:32px}h1{font-size:25px}}
</style><h1>SmartMoney V5.30 Live AI</h1><small>BYBIT BTCUSDT perpetual · 3분봉 · 모의 연구 전용</small><section><div id="status">연결 확인 중</div><div class="num" id="price">—</div><small id="age"></small><p id="flow"></p><p id="book"></p><small>현재 봉 수치는 진행 중 집계이며 최종 학습값이 아닙니다.</small></section><section><h2>확정 3분봉</h2><canvas id="chart" width="720" height="360"></canvas><p id="counts"></p><small>품질 검사 통과는 무손실 보장이 아닙니다.</small></section><section><h2>실시간 수급 AI · 15분 뒤 방향</h2><p id="aistatus"></p><p id="aiprob"></p><p id="aimetrics"></p><small>상승 대 비상승 확률 연구용 · TP/SL 승률 아님 · 자동 주문 없음</small></section><section><h2>V5.10 실제 체결 수급 AI</h2><p id="cvd510"></p><p id="large510"></p><p id="model510"></p><p id="score510"></p><p id="prob510"></p><small>대량 체결: 개별 공개 체결 메시지 10만 USDT 이상 (고래 신원·주문 전체 크기 아님). CVD는 연속 확정봉 구간 합계. 기존 V5.8과 별도 학습.</small></section><section><h2>저장 및 백업</h2><p id="storage"></p><p><a style="color:#59d5bd" href="/export/bars.csv">확정봉 CSV</a> · <a style="color:#59d5bd" href="/export/forecasts.csv">AI 예측 기록 CSV</a> · <a style="color:#59d5bd" href="/export/flow510.csv">대량 체결 CSV</a> · <a style="color:#59d5bd" href="/export/flow_forecasts.csv">수급 예측 CSV</a> · <a style="color:#59d5bd" href="/export/price_forecasts.csv">가격 비교 CSV</a></p></section><section><h2>TradingView B 최근 알림</h2><pre id="alerts">수신 대기</pre><small>표시 전용 · DB 저장 · 자동 주문 없음</small></section><script>const $=x=>document.getElementById(x), f=(x,n=2)=>x==null?'—':Number(x).toFixed(n);async function update(){try{let r=await fetch('/api/state',{cache:'no-store'});if(!r.ok)throw Error(r.status);let s=await r.json(),l=s.live,b=s.bar;if(typeof draw519==='function')draw519(s);if(typeof draw530==='function')draw530(s);$('status').textContent=s.connected?'거래소 연결됨':'연결 끊김 / 대기 '+s.error;$('price').textContent=f(l.price);$('age').textContent='마지막 체결 '+(l.trade_ts?new Date(l.trade_ts).toLocaleTimeString('ko-KR'):'—');$('flow').textContent='매수 '+f(b.buy)+' BTC / 매도 '+f(b.sell)+' BTC / 델타 '+f(b.delta)+' BTC'+(b.partial?' (부분봉)':'');$('book').textContent='최우선 호가 불균형 '+f(l.imb==null?null:l.imb*100,1)+'% / 스프레드 '+f(l.spread,3)+' bps';$('counts').textContent='저장 '+s.stored+'봉 / 품질검사 통과 '+s.checks_passed+'봉';let a=s.ai;$('aistatus').textContent=a.status+' / 학습 '+a.train+'/'+a.min_train+' / 순차 예측 검증 '+a.audit+'/'+a.min_audit;$('aiprob').textContent=a.p_up==null?'예측 공개 대기':'상승 '+f(a.p_up*100,1)+'% / 비상승 '+f((1-a.p_up)*100,1)+'% · '+new Date(a.target).toLocaleTimeString('ko-KR');$('aimetrics').textContent='Brier AI/기준 '+f(a.brier,4)+' / '+f(a.baseline_brier,4)+' · 방향 적중률 '+f(a.accuracy==null?null:a.accuracy*100,1)+'% · 공백 제외 '+a.gaps;let m=s.flow510,d=s.cvd510;$('cvd510').textContent=[4,12].map(k=>k*3+'분 델타 '+(d[k]?f(d[k].delta)+' BTC / '+d[k].divergence:'데이터 대기')).join(' · ');$('large510').textContent='현재봉 대량 매수 '+f(b.large_buy)+' / 매도 '+f(b.large_sell)+' BTC · '+b.large_n+'건';$('model510').textContent=m.status+' / 학습 '+m.train+'/200 / 검증 '+m.audit+'/100';$('score510').textContent='Brier 수급/가격/기준 '+f(m.brier,4)+' / '+f(m.price_brier,4)+' / '+f(m.baseline_brier,4);$('prob510').textContent=m.p_up==null?'예측 공개 대기':'15분 후 상승 '+f(m.p_up*100,1)+'% · '+new Date(m.target).toLocaleTimeString('ko-KR');$('storage').textContent=s.storage_mounted?'저장 경로 마운트 감지':'영구 저장 확인 안 됨 — 재배포 전 백업 필요';$('alerts').textContent=s.alerts.length?s.alerts.map(a=>new Date(a.at).toLocaleString('ko-KR')+' '+a.text).reverse().join('\\n\\n'):'수신 대기';let c=$('chart'),g=c.getContext('2d'),rows=s.rows.slice().reverse(),p=rows.map(x=>x[1]);g.clearRect(0,0,c.width,c.height);if(p.length){let lo=Math.min(...p),hi=Math.max(...p);g.strokeStyle='#59d5bd';g.lineWidth=3;g.beginPath();p.forEach((v,i)=>{let x=20+i*680/Math.max(1,p.length-1),y=330-(v-lo)/Math.max(hi-lo,1)*300;i?g.lineTo(x,y):g.moveTo(x,y)});g.stroke();g.fillStyle='#aab6c6';g.font='23px system-ui';g.fillText(f(hi),20,24);g.fillText(f(lo),20,350)}}catch(e){$('status').textContent='서버 응답 없음'}}update();setInterval(update,2000)</script><section><h2>V5.11–14 · 50단계 주문장 / 파생상품</h2><p id="d519"></p><canvas id="depthchart519" width="720" height="220"></canvas><p id="walls519"></p><p id="drop519"></p><p id="deriv519"></p><p id="dq519"></p><small>가장 큰 표시 호가 기준. 전체 시장 유동성이나 실제 취소량은 아님. 청산은 수신 메시지 집계이며 무누락 보장 없음.</small></section>
<section><h2>V5.15 · 확정 캔들 및 미래 가격</h2><canvas id="candle519" width="720" height="420" style="height:260px"></canvas><p id="path519"></p><small>검증된 모델의 각각 독립적인 예상 종가만 점으로 표시. 미래 캔들을 생성하지 않음. 각 예측 시작 시각이 다를 수 있음.</small></section>
<section><h2>V5.17 · AI 경쟁 / 자동 학습</h2><pre id="models519"></pre><small>가격 / 수급 / 주문장 모델의 동일한 비중복 예측 표본 비교. Brier와 가격 오차는 낮을수록 좋음. 최근 50회와 전체 성능이 기준보다 좋은 경우에만 공개. 독립 연구용.</small></section>
<section><h2>V5.16 · TradingView + 외부 AI</h2><p id="tv519"></p><small>웹훅 수신 시점의 외부 예측과 방향 비교. 외부 AI는 15분 후 종가 방향이며 TP/SL 승률과 다름. 자동 주문 없음.</small></section>
<section><h2>V5.19 · 텔레그램</h2><p id="tg519"></p><button id="tgtest519" style="padding:10px;background:#354152;color:white;border:0;border-radius:8px">연결 테스트 보내기</button><p id="tgresult519"></p><small>TradingView 수신 알림 및 외부 방향 비교 전달. 전송 실패 시 제한 재시도, 5분 지난 대기 알림은 폐기.</small></section>
<section><h2>V5.19 추가 백업</h2><p><a href="/export/depth519.csv" style="color:#59d5bd">주문장·청산·OI CSV</a> · <a href="/export/path519.csv" style="color:#59d5bd">경로 예측 CSV</a> · <a href="/export/tv519.csv" style="color:#59d5bd">통합 기록 CSV</a> · <a href="/export/telegram519.csv" style="color:#59d5bd">전송 기록 CSV</a></p></section>
<script>
const e519=id=>document.getElementById(id), f519=(x,n=2)=>x==null?'—':Number(x).toFixed(n), time519=t=>t?new Date(t).toLocaleString('ko-KR'):'—';
const name519=n=>({price:'가격',flow:'수급',depth:'주문장'})[n]||'대기';
function draw519(s){let d=s.depth519,l=d.live, g=e519('depthchart519').getContext('2d');g.clearRect(0,0,720,220);g.font='24px system-ui';let v=[l.imb5,l.imb20,l.imb50];v.forEach((n,i)=>{let y=35+i*65;g.fillStyle='#aab6c6';g.fillText([5,20,50][i]+'단계',8,y+20);g.fillStyle='#354152';g.fillRect(160,y,520,24);if(n!=null){g.fillStyle=n>=0?'#59d5bd':'#f87171';g.fillRect(420+Math.min(0,n)*260,y,Math.abs(n)*260,24);g.fillStyle='#e9edf5';g.fillText(f519(n*100,1)+'%', 550,y-4)}g.fillStyle='#94a3b8';g.fillRect(419,y-3,2,30)});
 e519('d519').textContent=l.ts?'매수 '+f519(l.bid50)+' / 매도 '+f519(l.ask50)+' BTC · '+(l.bid_levels||0)+'/'+(l.ask_levels||0)+'단계':'주문장 수신 대기';e519('walls519').textContent='최대 매수호가 '+f519(l.bid_wall)+' ('+f519(l.bid_wall_qty)+' BTC) / 매도호가 '+f519(l.ask_wall)+' ('+f519(l.ask_wall_qty)+' BTC)';if(l.bid_zone&&l.ask_zone)e519('walls519').textContent+=' · 5호가 밀집 매수 '+f519(l.bid_zone[0])+'~'+f519(l.bid_zone[1])+' ('+f519(l.bid_zone[2])+' BTC) / 매도 '+f519(l.ask_zone[0])+'~'+f519(l.ask_zone[1])+' ('+f519(l.ask_zone[2])+' BTC)';e519('drop519').textContent='현재봉 표시 잔량 감소 추정 · 매수 '+f519(d.bid_drop)+' / 매도 '+f519(d.ask_drop)+' BTC';e519('deriv519').textContent='OI '+f519(l.oi)+' BTC / 펀딩 '+f519(l.funding==null?null:l.funding*100,4)+'% · 현재봉 롱 청산 '+f519(d.long_liq)+' / 숏 '+f519(d.short_liq)+' BTC ('+d.liq_n+'건)';e519('dq519').textContent='신규 저장 '+d.stored+'봉 / 품질검사 '+d.usable+'봉';
 let ps=s.path519; e519('path519').textContent=ps.map(p=>p.h*3+'분: '+(p.p_up==null?'방향 대기':'상승 '+f519(p.p_up*100,1)+'%')+' / '+(p.price==null?'가격 대기':f519(p.price)+' · '+time519(p.target))).join(' | ');
 e519('models519').textContent=ps.map(p=>p.h*3+'분 · 학습 '+p.train+'/200 · 검증 '+p.audit+'/100 · 방향 '+name519(p.winner)+' / 가격 '+name519(p.path_winner)+'\\nBrier '+p.brier.map(x=>f519(x,4)).join(' / ')+'\\n로그수익률 MAE(bps) '+p.mae.map(x=>f519(x==null?null:x*10000,2)).join(' / ')).join('\\n\\n');
 let c=e519('candle519'),ctx=c.getContext('2d'),r=s.candles519.slice().reverse();ctx.clearRect(0,0,720,420);if(r.length){let t0=r[0][0]+180000,t1=r[r.length-1][0]+180000, future=ps.filter(p=>p.price!=null&&p.target>t1);let end=Math.max(t1+180000,...future.map(p=>p.target)),lo=Math.min(...r.map(x=>x[3]),...future.map(p=>p.price)),hi=Math.max(...r.map(x=>x[2]),...future.map(p=>p.price));let X=t=>20+(t-t0)/Math.max(end-t0,180000)*670,Y=p=>375-(p-lo)/Math.max(hi-lo,1)*325;ctx.font='20px system-ui';for(let i=0;i<5;i++){let y=50+i*81;ctx.strokeStyle='#354152';ctx.beginPath();ctx.moveTo(0,y);ctx.lineTo(720,y);ctx.stroke();ctx.fillStyle='#aab6c6';ctx.fillText(f519(hi-i*(hi-lo)/4,0),4,y-5)}let w=Math.max(2,Math.min(12,670*180000/Math.max(end-t0,180000)*.65));r.forEach(a=>{let x=X(a[0]+180000);ctx.strokeStyle=ctx.fillStyle=a[4]>=a[1]?'#59d5bd':'#f87171';ctx.globalAlpha=a[5]?1:.4;ctx.beginPath();ctx.moveTo(x,Y(a[2]));ctx.lineTo(x,Y(a[3]));ctx.stroke();ctx.fillRect(x-w/2,Math.min(Y(a[1]),Y(a[4])),w,Math.max(2,Math.abs(Y(a[4])-Y(a[1]))))});ctx.globalAlpha=1;future.forEach((p,i)=>{ctx.fillStyle=['#38bdf8','#c084fc','#fbbf24','#f472b6'][i%4];ctx.beginPath();ctx.arc(X(p.target),Y(p.price),5,0,Math.PI*2);ctx.fill();ctx.fillText(p.h*3+'m',Math.max(3,X(p.target)-38),Math.max(20,Y(p.price)-10))});ctx.fillStyle='#aab6c6';ctx.fillText(new Date(t0).toLocaleTimeString('ko-KR'),8,410);}
 let tv=s.tv519;e519('tv519').textContent=tv?time519(tv.at)+' · '+tv.text+' · '+tv.context.agreement+(tv.context.p_up==null?'':' · 외부 상승 '+f519(tv.context.p_up*100,1)+'%'):'TradingView 신호 수신 대기';let tg=s.telegram519;e519('tg519').textContent=tg.enabled?'설정 감지 · 연구 알림 '+(tg.research?'켜짐':'꺼짐')+' · 전송 성공 '+(tg.counts.sent||0)+' / 대기 '+(tg.counts.pending||0)+' / 실패 '+(tg.counts.failed||0)+' / 만료 '+(tg.counts.expired||0):'미설정 · Railway Variables에 봇 토큰과 채팅 ID 필요';e519('tgtest519').disabled=!tg.enabled;
}
async function update519(){try{let r=await fetch('/api/state',{cache:'no-store'});if(r.ok)draw519(await r.json())}catch(e){e519('d519').textContent='서버 응답 대기'}}e519('tgtest519').onclick=async()=>{try{let r=await fetch('/api/telegram-test',{method:'POST',headers:{'X-SmartMoney-Test':'1'}});e519('tgresult519').textContent=r.ok?'전송 대기열에 등록됨. 성공 여부는 상태 확인.':'요청 실패 '+r.status}catch(e){e519('tgresult519').textContent='연결 실패'}};
</script>
<section><h2>V5.30 통합 AI · 모의 연구</h2><p id="decision530"></p><pre id="models530"></pre><small>동일 TV 후보의 순수익 성공 여부를 학습. 200개 학습 및 100개 비교 검증, 70% 후보 유지, 최근/전체 Brier 및 손익 개선 필요. 실제 주문 없음.</small></section>
<section><h2>실시간 독립 모의매매</h2><pre id="paper530"></pre><small>수신 다음 3분봉 시가 진입, TP 0.15% / SL 0.45% / 비용 0.095% / 최대 120봉. 동일 봉 양쪽 도달 시 SL 우선. 품질 공백은 별도 제외. 동일 금액 단순 누적 손익, 실체결 아님.</small><pre id="recent530"></pre></section>
<section><h2>지정가 진입 비교 · 15분 유효</h2><pre id="limit530"></pre><small>신호가 대비 5·10·15bp 유리한 가격. 엄격한 관통 기준 모의 체결, 체결 봉 TP 무시/SL 우선. 호가 대기열 미반영. 미체결을 포함한 후보당 손익 비교.</small></section>
<section><h2>실제 주문장 유동성 히트맵</h2><canvas id="heat530" width="720" height="420" style="height:280px"></canvas><p id="heatinfo530"></p><small>1분 간격 50단계 관측, 5 USDT 구간 합계. 밝을수록 잔량 많음. 미관측 구간은 공백, 숨겨진 주문/청산 지도 아님. 최대 7일 보존.</small></section>
<section><h2>영구 시장 기억</h2><pre id="memory530"></pre><pre id="fail530"></pre><small>실제 수집 이후 TV 후보 결과. 단기·중기·장기 적응률은 .12/.04/.012이며 1~5년 학습 모델을 의미하지 않음.</small><p><a href="/export/paper530.csv" style="color:#59d5bd">모의매매 CSV</a> · <a href="/export/memory530.csv" style="color:#59d5bd">학습 기억 CSV</a> · <a href="/export/heat530.csv" style="color:#59d5bd">히트맵 CSV</a></p></section>
<script>
function draw530(s){const z=s.research530;if(!z)return;let names={A_direct:'A 직접',A_relay:'A 대체',B_verified:'B 검증',TV_pool:'TV 통합 기준',external:'외부 방향 AI',integrated:'통합 AI',limit_market:'다음 시가 기준',limit_5bp:'0.05%',limit_10bp:'0.10%',limit_15bp:'0.15%'};let pct=v=>v==null?'—':(100*v).toFixed(2)+'%';let fmt=(k,v)=>names[k]+' · '+v.settled+'/'+v.n+'회 · 승 '+pct(v.win)+' · 평균 '+pct(v.avg)+' · 누적 '+pct(v.net)+' · 낙폭 '+pct(v.drawdown)+' · 연속손실 '+v.max_loss_streak+' · 대기/진행 '+v.waiting+'/'+v.open+' · 공백 '+v.gap;let rows=Object.entries(z.stats);document.getElementById('paper530').textContent=rows.filter(([k])=>!k.startsWith('limit')).map(([k,v])=>fmt(k,v)).join('\\n');document.getElementById('limit530').textContent=rows.filter(([k])=>k.startsWith('limit')).map(([k,v])=>fmt(k,v)+' · 모의 체결 '+pct(v.fill)+' · 미체결 '+v.unfilled+' · 후보당 '+pct(v.per_intent)).join('\\n');document.getElementById('limit530').textContent+='\\n공통 종료 후보 '+z.limit_compare.limit_market.n+'회 · 우세 지정가 '+(z.limit_pick?names[z.limit_pick]:'검증 대기')+'\\n'+Object.entries(z.limit_compare).map(([k,v])=>names[k]+' · 체결 '+pct(v.fill)+' · 체결 후 승률 '+pct(v.win)+' · 후보당 '+pct(v.net)).join('\\n');if(z.limit_levels){let a=z.limit_levels;document.getElementById('limit530').textContent+='\\n최근 비교 후보 '+time519(a.at)+' · '+(a.side>0?'LONG':'SHORT')+' · 신호가 '+f519(a.ref)+'\\n'+Object.entries(a.prices).map(([k,v])=>names[k]+' '+f519(v)).join(' / ')+' · 만료 '+time519(a.expires)}document.getElementById('decision530').textContent='학습 '+z.trained+'/200 · '+(z.last?(z.last.accepted?'최근 통합 후보 통과':'최근 통합 후보 보류'):'TV 신호 대기');document.getElementById('models530').textContent=z.models.map(m=>m.name+' · 검증 '+m.n+'/100 · 통과 '+m.kept+' · Brier '+f519(m.brier,4)+' / '+f519(m.base_brier,4)+' · 승 '+pct(m.win)+' · 평균 '+pct(m.net)+' · '+(m.ready?'검증 통과':'대기')).join('\\n');document.getElementById('recent530').textContent=z.recent.map(r=>names[r[0]]+' '+(r[2]>0?'LONG':'SHORT')+' '+time519(r[3])+' '+r[5]+' '+pct(r[6])).join('\\n');document.getElementById('memory530').textContent=Object.entries(z.memory).map(([k,v])=>k+' · '+v.n+'회 · 성공 '+v.win+' · 실패 '+v.loss).join('\\n');document.getElementById('fail530').textContent=z.failure.map(r=>names[r[0]]+' '+(r[1]>0?'LONG':'SHORT')+' '+r[2]+' · 실패 '+(r[3]-r[4])+'/'+r[3]).join('\\n');let cv=document.getElementById('heat530'),g=cv.getContext('2d'),h=z.heat;g.clearRect(0,0,720,420);document.getElementById('heatinfo530').textContent=h.length?'최근 '+h.length+'개 관측 · '+time519(h[h.length-1][0]):'실제 50단계 스냅샷 수신 대기';if(!h.length)return;let low=Math.floor(Math.min(...h.map(a=>a[2]))/5)*5,high=Math.ceil(Math.max(...h.map(a=>a[3]))/5)*5+5,first=h[0][0],last=h[h.length-1][0]+60000,dx=610*60000/Math.max(60000,last-first),Y=p=>385-(p-low)/Math.max(5,high-low)*355;let max=Math.max(.001,...h.flatMap(a=>a[4].map(v=>v[1]+v[2])));for(let a of h){let x=8+(a[0]-first)/Math.max(60000,last-first)*610;for(let v of a[4]){let n=Math.log1p(v[1]+v[2])/Math.log1p(max);g.fillStyle=v[1]>=v[2]?'rgba(45,212,191,'+n+')':'rgba(250,150,60,'+n+')';g.fillRect(x,Y(v[0]+5),Math.max(1,dx-1),Math.max(1,Y(v[0])-Y(v[0]+5)))}g.fillStyle='#e9edf5';g.fillRect(x,Y(a[1]),Math.max(1,dx-1),2)}g.fillStyle='#aab6c6';g.font='20px system-ui';for(let i=0;i<=4;i++){let p=low+(high-low)*i/4;g.fillText(f519(p,0),625,Y(p))}g.fillText('매수 청록 / 매도 주황 / 중간가격 흰색',8,412)}
</script>

<script>
(function(){
function wrap(){ if(document.querySelector('.sm-wrap')) return; const w=document.createElement('div'); w.className='sm-wrap'; while(document.body.firstChild) w.appendChild(document.body.firstChild); document.body.appendChild(w); }
function collapseSections(){
 const patterns=[/V5\.11/,/V5\.15/,/V5\.17/,/V5\.16/,/V5\.19 추가 백업/,/실시간 독립 모의매매/,/지정가 진입 비교/,/실제 주문장 유동성 히트맵/,/영구 시장 기억/];
 document.querySelectorAll('.sm-wrap > section').forEach(sec=>{ const h2=sec.querySelector('h2'); if(!h2) return; const t=h2.textContent.trim(); if(!patterns.some(r=>r.test(t))) return; const d=document.createElement('details'); d.className='sm-details'; const s=document.createElement('summary'); s.textContent=t; const body=document.createElement('div'); body.className='sm-detail-body'; h2.remove(); while(sec.firstChild) body.appendChild(sec.firstChild); d.appendChild(s); d.appendChild(body); sec.replaceWith(d); });
}
function decorate(){
 const sec=document.querySelector('.sm-wrap > section'); if(sec && !sec.querySelector('.sm-tags')){ const flow=document.getElementById('flow'), book=document.getElementById('book'), counts=document.getElementById('counts'); const tags=document.createElement('div'); tags.className='sm-tags'; const make=(title,id)=>{ const el=document.createElement('div'); el.className='sm-tag'; el.innerHTML='<b>'+title+'</b><span id="'+id+'">—</span><span class="sm-sub"></span>'; return el; }; tags.appendChild(make('매수/매도','tagFlow')); tags.appendChild(make('델타','tagDelta')); tags.appendChild(make('호가/스프레드','tagBook')); tags.appendChild(make('저장 현황','tagCount')); sec.appendChild(tags); const updateTags=()=>{ const tagFlow=document.getElementById('tagFlow'), tagDelta=document.getElementById('tagDelta'), tagBook=document.getElementById('tagBook'), tagCount=document.getElementById('tagCount'); if(flow && tagFlow){ const txt=flow.textContent||''; tagFlow.textContent=txt.replace(' BTC / 매도 ',' · ').replace('매수 ','').replace(' BTC / 델타.*',''); tagDelta.textContent=(txt.match(/델타 ([^B]+BTC)/)||[])[1]||'—'; } if(book && tagBook) tagBook.textContent=book.textContent.replace('최우선 호가 불균형 ',''); if(counts && tagCount) tagCount.textContent=counts.textContent; if(flow) flow.style.display='none'; if(book) book.style.display='none'; if(counts) counts.style.display='none'; };
 window.__sm_update_tags = updateTags; updateTags(); }
 const exports=[...document.querySelectorAll('section p')].find(p=>p.querySelector('a[href^="/export/"]')); if(exports) exports.classList.add('linkrow');
 document.querySelectorAll('pre').forEach(p=>p.classList.add('mono-block'));
}
wrap(); collapseSections(); decorate();
const oldUpdate = window.update; if(typeof oldUpdate==='function'){ window.update = async function(){ await oldUpdate(); if(window.__sm_update_tags) window.__sm_update_tags(); }; }
})();
</script></html>'''

def make_app(c,password,token,run_ws=True):
    @web.middleware
    async def auth(req,handler):
        if req.path=='/health': return await handler(req)
        if req.path.startswith('/hook/'):
            if not secrets.compare_digest(req.path.removeprefix('/hook/'),token): raise web.HTTPNotFound()
        else:
            expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
            if not secrets.compare_digest(req.headers.get('Authorization',''),expected): raise web.HTTPUnauthorized(headers={'WWW-Authenticate':'Basic realm="SmartMoney"'})
        return await handler(req)
    app=web.Application(middlewares=[auth],client_max_size=4096)
    async def home(req): return web.Response(text=PAGE,content_type='text/html')
    async def state(req): return web.json_response(c.state(),headers={'Cache-Control':'no-store'})
    async def hook(req):
        raw=(await req.text()).strip()
        # Existing V4.26 B alert() message. Display only; not an order or training input.
        is_b=bool(re.fullmatch(r'V4\.26 (LONG|SHORT) \| [^|\r\n]{1,60} \| [0-9.]+ \| P [^|\r\n]{1,30} \| [^\r\n]{1,80}',raw))
        is_a=bool(re.fullmatch(r'(반전|추세) (롱|숏) \| AI 승리 확률 추정 [0-9.]+% \| [^|\r\n]{1,60} \| 신호가 [0-9.]+ \| TP [0-9.]+% SL [0-9.]+%',raw))
        if not (is_a or is_b): raise web.HTTPBadRequest(text='Unexpected alert format')
        t=now()
        if not any(a['text']==raw and t-a['at']<60000 for a in c.alerts):
            c.db.execute('INSERT INTO tv58_alerts(at,text) VALUES(?,?)',(t,raw))
            c.db.execute('DELETE FROM tv58_alerts WHERE id <= (SELECT COALESCE(MAX(id),0)-1000 FROM tv58_alerts)')
            side=raw.split()[1] if is_b else ('LONG' if raw.split()[1]=='롱' else 'SHORT'); decision=c.research530.receive(raw,t); paths=c.path519.state(t,c.connected and c.acks and t-c.last<30000); ext=next((v for v in paths if v['h']==5),{}); p=ext.get('p_up')
            agreement='외부 AI 검증 대기' if p is None else '방향 일치' if (p>=.5)==(side=='LONG') else '방향 불일치'
            context=dict(direction=side,agreement=agreement,p_up=p,target=ext.get('target'),model=ext.get('winner'),kind='15분 종가 방향과 비교 · TP/SL 아님',research530=decision)
            c.db.execute('INSERT INTO tv519_context(at,text,context) VALUES(?,?,?)',(t,raw,json.dumps(context,ensure_ascii=False)))
            c.notify519.enqueue('tv','SmartMoney V5.30 | TradingView 신호 (모의 연구)\n'+raw+'\n'+agreement+((' · 외부 상승 %.1f%%'%(p*100)) if p is not None else '')+('\n통합: '+decision['decision'] if decision else '')+'\n자동 주문 없음'); c.db.commit()
            c.alerts.append({'at':t,'text':raw}); c.alerts=c.alerts[-50:]
        return web.json_response({'ok':True})
    async def export(req):
        table={'bars.csv':'bars','forecasts.csv':'ai58_forecasts','flow510.csv':'flow510_bars','flow_forecasts.csv':'ai510_flow_forecasts','price_forecasts.csv':'ai510_price_forecasts','depth519.csv':'depth519_bars','path519.csv':'path519_forecasts','tv519.csv':'tv519_context','telegram519.csv':'notify519','paper530.csv':'paper530','memory530.csv':'memory530','heat530.csv':'heat530'}.get(req.match_info['filename'])
        if table is None: raise web.HTTPNotFound()
        cur=c.db.execute('SELECT * FROM '+table+' ORDER BY '+('id' if table in ('tv519_context','notify519','paper530') else 'at' if table in ('memory530','heat530') else 'start'))
        buf=io.StringIO(); writer=csv.writer(buf); writer.writerow([d[0] for d in cur.description]); writer.writerows(cur)
        return web.Response(text=buf.getvalue(),content_type='text/csv',headers={'Content-Disposition':'attachment; filename='+req.match_info['filename'],'Cache-Control':'no-store'})
    async def health(req): return web.json_response({'server':'ok'})
    async def telegram_test(req):
        if req.headers.get('X-SmartMoney-Test')!='1': raise web.HTTPForbidden()
        if not c.notify519.enabled: raise web.HTTPBadRequest(text='Telegram variables missing')
        if c.db.execute("SELECT 1 FROM notify519 WHERE kind='test' AND at>?",(now()-60000,)).fetchone(): raise web.HTTPTooManyRequests()
        c.notify519.enqueue('test','SmartMoney V5.19 연결 테스트 · 자동 주문 없음'); c.db.commit(); return web.json_response({'queued':True})
    app.router.add_post('/api/telegram-test',telegram_test); app.router.add_get('/',home); app.router.add_get('/api/state',state); app.router.add_get('/health',health); app.router.add_get('/export/{filename}',export); app.router.add_post('/hook/{token}',hook)
    async def lifecycle(app):
        tasks=[asyncio.create_task(collect(c)),asyncio.create_task(c.notify519.run())] if run_ws else []
        yield
        for task in tasks: task.cancel()
        if tasks: await asyncio.gather(*tasks,return_exceptions=True)
        c.db.close()
    app.cleanup_ctx.append(lifecycle)
    return app
if __name__=='__main__':
    password=os.environ.get('DASH_PASSWORD',''); token=os.environ.get('WEBHOOK_TOKEN','')
    if len(password)<16 or len(token)<24 or not re.fullmatch(r'[A-Za-z0-9_-]+',token): raise SystemExit('Set DASH_PASSWORD (16+ chars) and WEBHOOK_TOKEN (24+ URL-safe chars).')
    folder=Path(os.environ.get('DATA_DIR','/data')); folder.mkdir(parents=True,exist_ok=True)
    web.run_app(make_app(Collector(folder/'live.sqlite3'),password,token),host='0.0.0.0',port=int(os.environ.get('PORT','8080')),access_log=None)
