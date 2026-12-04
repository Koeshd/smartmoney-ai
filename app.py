"""SmartMoney V9.0 clean research engine; no exchange orders or legacy model use."""
import asyncio, base64, json, math, os, re, secrets, sqlite3, time
from collections import OrderedDict, defaultdict
from pathlib import Path
from aiohttp import web, ClientSession, ClientTimeout, WSMsgType
VERSION='V9.0.2-SMC'; SYMBOL='BTCUSDT'; STEP=180000; TFS=(1,3,5,15,60,240)
WS='wss://stream.bybit.com/v5/public/linear'; REST='https://api.bybit.com/v5/market/kline'
COST=.00095; HOLD=120; MIN_LIVE=40

def now(): return int(time.time()*1000)
def bucket(t,tf=3): return t//(tf*60000)*(tf*60000)
def valid(o,h,l,c,v): return all(math.isfinite(x) for x in (o,h,l,c,v)) and 0<l<=min(o,c)<=max(o,c)<=h and v>=0
def sigmoid(x): return 1/(1+math.exp(-max(-35,min(35,x))))
def clip(x): return max(-1.,min(1.,x))
def avg(a): return sum(a)/len(a) if a else None

def pivots(rows,k=2):
    out=[]
    for i in range(k,len(rows)-k):
        r=rows[i]; others=rows[i-k:i]+rows[i+1:i+k+1]
        if all(r['h']>x['h'] for x in others):out.append((r['s'],1,r['h']))
        if all(r['l']<x['l'] for x in others):out.append((r['s'],-1,r['l']))
    return out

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
        targets=sorted({q[2] for q in p if q[1]==side and side*(q[2]-ref)>0},key=lambda x:side*(x-ref))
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

class Engine:
    def __init__(self,path):
        self.db=sqlite3.connect(path);self.db.row_factory=sqlite3.Row;self.db.execute('PRAGMA journal_mode=WAL');self.db.execute('PRAGMA synchronous=NORMAL')
        self.db.executescript('''CREATE TABLE IF NOT EXISTS candles(tf INTEGER,s INTEGER,o REAL,h REAL,l REAL,c REAL,v REAL,buy REAL,sell REAL,lb REAL,ls REAL,flow_ok INTEGER,imb REAL,oi REAL,funding REAL,source TEXT,PRIMARY KEY(tf,s));
CREATE TABLE IF NOT EXISTS trades(s INTEGER PRIMARY KEY,side INTEGER,sweep INTEGER,detail TEXT,x TEXT,p REAL,base REAL,approved INTEGER,due INTEGER,entry REAL,tp REAL,sl REAL,last INTEGER,status TEXT,net REAL,y INTEGER,closed INTEGER,exit REAL);
CREATE UNIQUE INDEX IF NOT EXISTS once_sweep ON trades(side,sweep);
CREATE TABLE IF NOT EXISTS model(id INTEGER PRIMARY KEY,w TEXT,n INTEGER,win INTEGER);
CREATE TABLE IF NOT EXISTS diagnostic(reason TEXT PRIMARY KEY,n INTEGER);
CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY,at INTEGER,msg TEXT,status TEXT DEFAULT 'pending',attempt INTEGER DEFAULT 0,next INTEGER DEFAULT 0);''')
        self.db.execute('INSERT OR IGNORE INTO model VALUES(1,?,0,0)',(json.dumps([0.]*9),));self.db.commit()
        self.connected=False;self.ack=False;self.last=0;self.since=0;self.error='';self.rest_error='';self.rest_retry=0;self.live={};self.pending={};self.flows={};self.seen=OrderedDict();self.bids={};self.asks={};self.u=None;self.seq=None;self.book_last=0;self.ticker={};self.reason='확정봉 대기';self.detail=None
        self.imported_prices=0;self.import_error='';self.rest_errors={};self.rest_due={};self.import_prices(Path(path).parent/'live.sqlite3')
        self.token=os.getenv('TELEGRAM_BOT_TOKEN','');self.chat=os.getenv('TELEGRAM_CHAT_ID','');self.telegram=bool(re.fullmatch(r'\d+:[A-Za-z0-9_-]+',self.token) and re.fullmatch(r'-?\d+',self.chat)) and os.getenv('TELEGRAM_RESEARCH','1')=='1'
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
    def note(self,reason):
        self.reason=reason;self.db.execute('INSERT INTO diagnostic VALUES(?,1) ON CONFLICT(reason) DO UPDATE SET n=n+1',(reason,))
    def queue(self,msg):
        if self.telegram:self.db.execute('INSERT INTO outbox(at,msg) VALUES(?,?)',(now(),msg))
    def rows(self,tf=3,cut=None,n=160):
        cut=now() if cut is None else cut
        return [dict(r) for r in reversed(self.db.execute('SELECT * FROM candles WHERE tf=? AND s+?<=? ORDER BY s DESC LIMIT ?',(tf,tf*60000,cut,n)).fetchall())]
    def contiguous(self,tf,cut,n):
        rs=self.rows(tf,cut,n); step=tf*60000; last=bucket(cut,tf)-step
        if not rs or rs[-1]['s']!=last:return []
        i=len(rs)-1
        while i>0 and rs[i]['s']-rs[i-1]['s']==step:i-=1
        return rs[i:]
    def flow(self,s):return self.flows.setdefault(s,dict(buy=0.,sell=0.,lb=0.,ls=0.,books={},bad=False))
    def begin(self,t):
        self.connected=True;self.ack=False;self.since=t;self.last=t;self.flows={};self.bids={};self.asks={};self.u=self.seq=None;self.book_last=0;self.ticker={};self.live={}
    def feed(self,m,t):
        self.last=t; topic=m.get('topic','');d=m.get('data')
        if m.get('op')=='subscribe':
            if not m.get('success'):raise ValueError('구독 실패')
            self.ack=True;self.since=t;return
        if topic==f'publicTrade.{SYMBOL}':
            for x in d:
                ts=int(x['T']);p=float(x['p']);q=float(x['v']);side=x['S'];ident=str(x['i'])
                if abs(ts-t)>60000 or not (math.isfinite(p) and math.isfinite(q) and p>0 and q>0 and side in ('Buy','Sell')):continue
                if ident in self.seen:continue
                self.seen[ident]=1
                if len(self.seen)>100000:self.seen.popitem(last=False)
                if ts>=self.since:
                    a=self.flow(bucket(ts));k='buy' if side=='Buy' else 'sell';a[k]+=q
                    if p*q>=100000:a['lb' if side=='Buy' else 'ls']+=q
                if ts>=self.live.get('ts',0):self.live.update(price=p,ts=ts)
        elif topic==f'orderbook.50.{SYMBOL}':
            ts=int(m.get('cts',m['ts']));u=int(d['u']);seq=int(d['seq']);snapshot=m.get('type')=='snapshot' or u==1
            if abs(ts-t)>60000:return
            if snapshot:
                if self.u is not None:self.flow(bucket(ts))['bad']=True
                self.bids={};self.asks={}
            elif self.u is None or u<=self.u or seq<self.seq:return
            for key,book in (('b',self.bids),('a',self.asks)):
                for p,q in d.get(key,[]):
                    p,q=float(p),float(q)
                    if not(math.isfinite(p) and math.isfinite(q) and p>0 and q>=0):raise ValueError('호가 값 오류')
                    if q==0:book.pop(p,None)
                    else:book[p]=q
            self.u,self.seq=u,seq
            if not self.bids or not self.asks or max(self.bids)>=min(self.asks):self.flow(bucket(ts))['bad']=True;self.u=None;return
            if ts//1000<=self.book_last:return
            self.book_last=ts//1000
            b=sorted(self.bids.items(),reverse=True)[:20];a=sorted(self.asks.items())[:20];bv=sum(v for _,v in b);av=sum(v for _,v in a)
            if min(len(b),len(a))>=20 and bv+av>0 and ts>=self.since:
                im=(bv-av)/(bv+av);self.flow(bucket(ts))['books'][ts//1000]=im;self.live.update(imb=im,book_ts=ts,bid_wall=max(b,key=lambda x:x[1])[0],ask_wall=max(a,key=lambda x:x[1])[0])
        elif topic==f'tickers.{SYMBOL}':
            if m.get('type')=='snapshot':self.ticker={}
            for k in ('openInterest','fundingRate'):
                if d.get(k) not in (None,''):
                    v=float(d[k]);
                    if math.isfinite(v):self.ticker[k]=(v,int(m['ts']))
        elif topic.startswith('kline.'):
            tf=int(topic.split('.')[1]);
            if tf not in TFS:return
            for x in d:
                s=int(x['start']); vals=tuple(float(x[k]) for k in ('open','high','low','close','volume'))
                if s% (tf*60000) or not valid(*vals):continue
                if not x.get('confirm'):
                    if tf==3:self.live['forming']=[s,*vals]
                    continue
                if s+tf*60000>t+5000:continue
                if tf==3:self.pending[s]=vals
                else:self.insert(tf,s,vals,source='ws')
    def insert(self,tf,s,vals,source='rest',flow=None,imb=None,oi=None,funding=None):
        if not valid(*vals):return False
        flow=flow or {};ok=int(bool(flow))
        row=(tf,s,*vals,flow.get('buy'),flow.get('sell'),flow.get('lb'),flow.get('ls'),ok,imb,oi,funding,source)
        return bool(self.db.execute('INSERT INTO candles VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(tf,s) DO UPDATE SET o=excluded.o,h=excluded.h,l=excluded.l,c=excluded.c,v=excluded.v,buy=excluded.buy,sell=excluded.sell,lb=excluded.lb,ls=excluded.ls,flow_ok=excluded.flow_ok,imb=excluded.imb,oi=excluded.oi,funding=excluded.funding,source=excluded.source WHERE candles.source=\'rest\' AND excluded.source=\'ws\'',row).rowcount)
    def flush(self,t):
        for s,vals in sorted(list(self.pending.items())):
            if t<s+STEP+15000:continue
            a=self.flows.pop(s,{});v=vals[-1];flow=None;imb=None
            if a and self.connected and self.ack and self.since<=s and v>0 and abs(a['buy']+a['sell']-v)<=max(1e-5,v*.001):flow=a
            if flow and not a['bad']:
                keys=sorted(a['books']);
                if len(keys)>=120 and keys[0]<=s//1000+5 and keys[-1]>=(s+STEP)//1000-6 and all(y-x<=10 for x,y in zip(keys,keys[1:])):imb=avg(list(a['books'].values()))
            def observed(k):
                q=self.ticker.get(k);return q[0] if q and s<=q[1]<=s+STEP else None
            self.insert(3,s,vals,'ws',flow,imb,observed('openInterest'),observed('fundingRate'))
            self.advance(s,t,live=True);self.pending.pop(s,None);self.db.commit()
        for s in list(self.flows):
            if s<t-4*STEP:self.flows.pop(s,None)
        self.db.commit()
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
        self.queue(f'SmartMoney SMC 연구 · {"LONG" if r["side"]==1 else "SHORT"} {status}\n'+(f'순수익률 {net*100:+.3f}% · 50배 단순 환산 {net*5000:+.2f}%' if net is not None else '평가 제외')+'\n모의매매 · 자동 주문 없음')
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
                self.queue(f'SMC 연구 모의진입 {"LONG" if r["side"]==1 else "SHORT"}\n진입 {e:,.2f} / TP {r["tp"]:,.2f} / SL {r["sl"]:,.2f}')
            side=r['side'];sl=r['sl'];tp=r['tp'];e=r['entry']
            if (b['l']<=sl if side==1 else b['h']>=sl):self.finish(r,'SL',s,min(b['o'],sl) if side==1 else max(b['o'],sl));break
            if (b['h']>=tp if side==1 else b['l']<=tp):self.finish(r,'TP',s,tp);break
            if s>=r['due']+(HOLD-1)*STEP:self.finish(r,'timeout',s,b['c']);break
            self.db.execute('UPDATE trades SET last=? WHERE s=?',(s,r['s']));r['last']=s
    def advance(self,s,t,live=False):
        self.settle(s)
        if not live or not(self.connected and self.ack and s+STEP<=t<s+2*STEP and 0<=t-self.last<30000):return
        if self.db.execute("SELECT 1 FROM trades WHERE status IN ('waiting','open')").fetchone():self.note('모의 포지션 진행 중');return
        rows=self.contiguous(3,s+STEP,180)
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
                self.note('스마트머니 연구 후보 등록');m=self.metrics();label='AI 검증 기준 충족 후보' if m['ready'] and approved else '연구용 (검증 전 또는 AI 미승인)';self.queue(f'SmartMoney {label}\nBTCUSDT {"LONG" if side==1 else "SHORT"} · {d["kind"]}\n스윕 {d["level"]:,.2f} · 기준가 {d["ref"]:,.2f}\nTP {d["tp"]:,.2f} / SL {d["sl"]:,.2f}\nAI TP 확률 추정 {p*100:.1f}% · 학습 {n}회\n다음 전체 3분봉 시가 모의평가 · 자동 주문 없음');return
            self.note('동일 스윕 중복 제외');return
        if not self.detail or self.detail.get('reason')=='후보':self.note('스윕 후 구조 돌파 대기')
    def state(self,tf=3):
        t=now();w,n,win=self.model();r=self.db.execute('SELECT * FROM trades ORDER BY s DESC LIMIT 40').fetchall();active=next((dict(x) for x in r if x['status'] in ('waiting','open')),None)
        rows=self.rows(tf,t,350); chart_rows=self.rows(tf,t,450); overlays=chart_structure(chart_rows,tf); first=rows[0]['s'] if rows else t; chart_signals=[dict(x) for x in self.db.execute('SELECT s,side,due,entry,closed,exit,status FROM trades WHERE s>=? OR closed>=? OR status IN (\'waiting\',\'open\') ORDER BY s',(first-STEP,first))]; price=self.live.get('price') if 0<=t-self.live.get('ts',0)<15000 and self.connected else None
        if active and active['status']=='open' and price:active['unrealized']=active['side']*(price/active['entry']-1)-COST
        return dict(version=VERSION,tf=tf,overlays=overlays,chart_signals=chart_signals,connected=self.connected and self.ack and t-self.last<30000,price=price,error=self.error,rest_error=self.rest_error,imported_prices=self.imported_prices,import_error=self.import_error,reason=self.reason,detail=self.detail,metrics=self.metrics(),train=n,active=active,history=[dict(x) for x in r],candles=rows,forming=self.live.get('forming') if tf==3 and self.connected and self.ack and self.live.get('forming',[0])[0]==bucket(t) else None,frames={str(f):dict(n=len(self.contiguous(f,t,350)),structure=structure(self.contiguous(f,t,120))) for f in TFS},flow_count=self.db.execute('SELECT count(*) FROM candles WHERE tf=3 AND flow_ok=1').fetchone()[0],book_count=self.db.execute('SELECT count(*) FROM candles WHERE tf=3 AND imb IS NOT NULL').fetchone()[0],blocks=[list(x) for x in self.db.execute('SELECT reason,n FROM diagnostic ORDER BY n DESC LIMIT 15')],telegram=self.telegram,notifications=dict(self.db.execute('SELECT status,count(*) FROM outbox GROUP BY status')),storage=bool(os.path.ismount(Path(os.environ.get('DATA_DIR','/data')))))

async def collect(e):
    args=[f'publicTrade.{SYMBOL}',f'orderbook.50.{SYMBOL}',f'tickers.{SYMBOL}']+[f'kline.{tf}.{SYMBOL}' for tf in TFS]
    async with ClientSession() as sess:
        delay=1
        while True:
            try:
                async with sess.ws_connect(WS,heartbeat=20,max_msg_size=4*1024*1024) as ws:
                    e.begin(now());await ws.send_json({'op':'subscribe','args':args});ping=time.monotonic();flush=0
                    while True:
                        try:m=await asyncio.wait_for(ws.receive(),timeout=4)
                        except asyncio.TimeoutError:m=None
                        t=now()
                        if m is not None:
                            if m.type!=WSMsgType.TEXT:raise ConnectionError('WebSocket 종료')
                            e.feed(json.loads(m.data),t)
                        if time.monotonic()-ping>=20:await ws.send_json({'op':'ping'});ping=time.monotonic()
                        if t-e.last>35000:raise ConnectionError('실시간 연결 지연')
                        if t-flush>=1000:e.flush(t);flush=t
                        if e.ack:e.error='';delay=1
            except asyncio.CancelledError:raise
            except Exception as ex:e.error=type(ex).__name__+' · '+str(ex)[:100]
            finally:e.connected=e.ack=False;e.flows={}
            await asyncio.sleep(delay);delay=min(60,delay*2)

async def recover(e):
    async with ClientSession(timeout=ClientTimeout(total=15)) as sess:
        while True:
            for tf in (3,1,5,15,60,240):
                if now()<e.rest_due.get(tf,0):continue
                try:
                    t=now();step=tf*60000;last=bucket(t-20000,tf)-step
                    if tf==3:last=min(last,bucket(t)-2*STEP)
                    async with sess.get(REST,params=dict(category='linear',symbol=SYMBOL,interval=str(tf),end=last+step-1,limit=350)) as resp:
                        resp.raise_for_status();p=await resp.json()
                    if p['retCode']!=0 or p['result']['symbol']!=SYMBOL or p['result']['category']!='linear':raise ValueError('REST 응답 불일치')
                    for r in p['result']['list']:
                        a=int(r[0]);v=tuple(map(float,r[1:6]))
                        if a%step==0 and a<=last and valid(*v):e.insert(tf,a,v)
                    e.db.commit();e.rest_errors.pop(tf,None);e.rest_due[tf]=now()+120000
                except asyncio.CancelledError:raise
                except Exception as ex:
                    status=getattr(ex,'status',0);e.rest_errors[tf]=f'{type(ex).__name__} · HTTP {status or "응답 오류"}';e.rest_due[tf]=now()+(3600000 if status==403 else 120000)
                    if status==403:
                        for other in TFS:
                            e.rest_due[other]=max(e.rest_due.get(other,0),e.rest_due[tf])
                        break
                await asyncio.sleep(.15)
            e.rest_error=' / '.join(f'{tf}분: {err}' for tf,err in sorted(e.rest_errors.items()))
            e.settle(bucket(now())-2*STEP);e.db.commit()
            # Retain 90 days of 3m price/flow, 3500 rows of other timeframes. Never delete old V8 DB.
            for tf in TFS:
                cutoff=bucket(now(),tf)-(43200 if tf==3 else 3500)*tf*60000
                e.db.execute('DELETE FROM candles WHERE tf=? AND s<?',(tf,cutoff))
            e.db.execute("DELETE FROM outbox WHERE status!='pending' AND at<?",(now()-7*86400000,));e.db.commit()
            await asyncio.sleep(30)

async def notify(e):
    if not e.telegram:return
    async with ClientSession(timeout=ClientTimeout(total=12)) as sess:
        while True:
            t=now();e.db.execute("UPDATE outbox SET status='expired' WHERE status='pending' AND at<?",(t-300000,));e.db.commit()
            r=e.db.execute("SELECT * FROM outbox WHERE status='pending' AND next<=? ORDER BY id LIMIT 1",(t,)).fetchone()
            if r:
                ok=False;wait=15
                try:
                    async with sess.post('https://api.telegram.org/bot'+e.token+'/sendMessage',json={'chat_id':e.chat,'text':r['msg']}) as res:
                        j=await res.json();ok=res.status==200 and j.get('ok') is True;wait=max(15,min(120,int(j.get('parameters',{}).get('retry_after',15))))
                except asyncio.CancelledError:raise
                except Exception:pass
                e.db.execute('UPDATE outbox SET status=?,attempt=attempt+1,next=? WHERE id=?',('sent' if ok else 'failed' if r['attempt']>=2 else 'pending',now()+wait*1000,r['id']));e.db.commit()
            await asyncio.sleep(2)

PAGE=r'''<!doctype html><html lang="ko"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>SmartMoney SMC</title><style>
:root{color-scheme:dark;--bg:#10151e;--panel:#1a2230;--fg:#e9eff8;--mut:#a3afc0;--green:#41d7b4;--red:#ff7482}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.5 system-ui,sans-serif}main{max-width:1100px;margin:auto;padding:12px}h1{font-size:22px;margin:0}h2{font-size:16px;margin:0 0 10px}article{background:var(--panel);border-radius:12px;padding:14px;margin:12px 0}small,.muted{color:var(--mut)}button,select{background:#283448;border:1px solid #41516a;color:var(--fg);border-radius:7px;padding:8px;font:inherit}button{cursor:pointer}.bar{display:flex;flex-wrap:wrap;align-items:center;gap:8px}.right{margin-left:auto}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:10px}.kv{display:flex;justify-content:space-between;gap:10px;padding:5px 0;border-bottom:1px solid #303b4a}.kv span:last-child{text-align:right;overflow-wrap:anywhere}canvas{width:100%;height:390px;display:block;touch-action:none}#chart.full{position:fixed;inset:0;z-index:10;margin:0;border-radius:0;overflow:auto}#chart.full canvas{height:calc(100dvh - 125px)}.pos{color:var(--green)}.neg{color:var(--red)}table{border-collapse:collapse;width:100%;font-size:12px}td,th{text-align:left;padding:7px 5px;border-bottom:1px solid #303b4a;white-space:nowrap}.scroll{overflow-x:auto}#price{font-size:26px;font-weight:700}label{font-size:12px} @media(max-width:600px){canvas{height:320px}main{padding:8px}article{padding:10px}}
</style></head><body><main><div class="bar"><h1>SmartMoney SMC</h1><span class="right" id="conn">연결 중</span></div><small id="version"></small><article id="chart"><div class="bar"><span id="price">—</span><span class="right muted">BTCUSDT · Bybit</span></div><div class="bar"><select id="tf"><option value="1">1분</option><option value="3" selected>3분</option><option value="5">5분</option><option value="15">15분</option><option value="60">1시간</option><option value="240">4시간</option></select><button id="minus">−</button><button id="plus">+</button><button id="latest">최신</button><button id="full">전체화면</button></div><div class="bar" style="margin-top:8px"><label><input id="structure" type="checkbox" checked>SMC 구조·구역</label><label><input id="signals" type="checkbox" checked>롱·숏 신호</label><label><input id="history" type="checkbox">종료 위치</label></div><canvas id="cv"></canvas><small id="ohlc">드래그 · 핀치 확대 · 확정봉 기반</small><small class="muted" style="display:block">BOS / CHoCH / BREAK · SWEEP · OB 후보 / FVG · 점선: 유동성 후보 · LONG/SHORT: 기록된 연구 신호</small></article><article><h2>SMC 판단 순서</h2><div id="steps"></div><small>스마트머니 의도는 공개 데이터로 확인할 수 없으며, 흡수·유동성 구역은 관측 기반 후보입니다.</small></article><div class="grid"><article><h2>AI 독립 검증</h2><div id="ai"></div></article><article><h2>모의 포지션</h2><div id="position"></div></article><article><h2>데이터 수집</h2><div id="data"></div></article><article><h2>신호 차단 통계</h2><div id="blocks"></div></article></div><article><h2>연구 거래 이력</h2><div class="scroll"><table><thead><tr><th>시각</th><th>방향</th><th>AI TP 추정</th><th>상태</th><th>순수익</th></tr></thead><tbody id="trades"></tbody></table></div></article><small>자동 실거래 없음 · 수수료 및 슬리피지 가정 0.095% · 펀딩비 및 청산 미반영</small></main><script>
const $=id=>document.getElementById(id),num=(v,n=2)=>v==null?'—':Number(v).toLocaleString('en-US',{minimumFractionDigits:n,maximumFractionDigits:n}),pct=v=>v==null?'—':num(v*100,2)+'%',esc=v=>String(v??'—').replace(/[&<>"']/g,x=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[x])),kv=(a,b)=>'<div class="kv"><span>'+esc(a)+'</span><span>'+esc(b)+'</span></div>',date=v=>new Date(v).toLocaleString('ko-KR',{timeZone:'Asia/Seoul',month:'numeric',day:'numeric',hour:'2-digit',minute:'2-digit'});
let state=null,n=80,offset=0,loading=false,points=new Map(),lastX=null,lastDist=null;
function draw(){
 if(!state||state.tf!==Number($('tf').value))return;
 const cv=$('cv'),w=cv.clientWidth,h=cv.clientHeight,d=devicePixelRatio||1;if(!w||!h)return;cv.width=w*d;cv.height=h*d;const c=cv.getContext('2d');c.scale(d,d);
 let all=state.candles.slice();if(state.forming){let [s,o,hi,l,cl,v]=state.forming;if(!all.some(a=>a.s===s))all.push({s,o,h:hi,l,c:cl,v})}
 offset=Math.max(0,Math.min(offset,Math.max(0,all.length-10)));let end=all.length-offset,r=all.slice(Math.max(0,end-n),end);if(!r.length){c.fillStyle='#a3afc0';c.fillText('캔들 수집 중',20,30);return}
 let left=5,right=w-73,top=24,bottom=h-63,low=Math.min(...r.map(a=>a.l)),high=Math.max(...r.map(a=>a.h)),ms=state.tf*60000;
 let a=state.active,showSignals=$('signals').checked,showStructure=$('structure').checked;
 if(!offset&&showSignals&&a?.status==='open'){for(let v of [a.entry,a.tp,a.sl])if(v!=null){low=Math.min(low,v);high=Math.max(high,v)}}
 let span=Math.max(high-low,1);low-=span*.12;high+=span*.12;let y=v=>top+(high-v)/(high-low)*(bottom-top),dx=(right-left)/Math.max(15,r.length),x=i=>right-(r.length-i-.5)*dx;
 const index=t=>r.findIndex(v=>v.s<=t&&t<v.s+ms),first=r[0].s,last=r[r.length-1].s+ms;
 function xp(t){if(t<=first)return Math.max(left,x(0)-dx/2);if(t>=last)return right;let i=index(t);if(i>=0)return x(i)-dx/2+(t-r[i].s)/ms*dx;let j=r.findIndex(v=>v.s>t);return j<0?right:x(j)-dx/2}
 c.font='11px system-ui';for(let i=0;i<=5;i++){let v=high-(high-low)*i/5,yy=y(v);c.strokeStyle='#303b4a';c.beginPath();c.moveTo(left,yy);c.lineTo(right,yy);c.stroke();c.fillStyle='#a3afc0';c.fillText(num(v,1),right+3,yy+3)}
 if(r.length<15){c.fillStyle='#a3afc0';c.fillText('캔들 부족 · '+r.length+'개',left+4,top+13)}
 const ov=state.overlays||{};const color=side=>side===1?'#41d7b4':'#ff7482';
 c.save();c.beginPath();c.rect(left,top,right-left,bottom-top);c.clip();
 if(showStructure){
   const zones=(ov.zones||[]).filter(z=>z.start<last&&(z.end==null||z.end>first)&&z.hi>=low&&z.lo<=high).slice(-18);
   for(let z of zones){let xx=xp(z.start),xe=xp(z.end??last),yy=y(z.hi),yb=y(z.lo);if(xe<=xx)continue;c.fillStyle=color(z.side);c.globalAlpha=z.kind==='FVG'?.09:.14;c.fillRect(xx,yy,xe-xx,yb-yy);c.globalAlpha=.65;c.setLineDash(z.kind==='FVG'?[2,3]:[]);c.strokeStyle=color(z.side);c.strokeRect(xx,yy,xe-xx,yb-yy);c.setLineDash([]);c.globalAlpha=1;if(xe-xx>30)c.fillText(z.kind,xx+2,Math.max(top+10,yy+10))}
   for(let l of (ov.levels||[]).filter(z=>z.start<last&&(z.end==null||z.end>first)&&z.price>=low&&z.price<=high).slice(-8)){c.strokeStyle=color(-l.side);c.globalAlpha=.5;c.setLineDash([2,4]);c.beginPath();c.moveTo(xp(l.start),y(l.price));c.lineTo(xp(l.end??last),y(l.price));c.stroke();c.setLineDash([]);c.globalAlpha=1}
 }
 let mv=Math.max(...r.map(a=>a.v),1);r.forEach((a,i)=>{let col=color(a.c>=a.o?1:-1);c.strokeStyle=c.fillStyle=col;c.beginPath();c.moveTo(x(i),y(a.h));c.lineTo(x(i),y(a.l));c.stroke();c.fillRect(x(i)-Math.max(1,dx*.3),Math.min(y(a.o),y(a.c)),Math.max(2,dx*.6),Math.max(1,Math.abs(y(a.o)-y(a.c))))});
 if(showStructure){for(let e of (ov.events||[]).filter(e=>e.s>=first&&e.s<last).slice(-24)){let i=index(e.s);if(i<0||e.price<low||e.price>high)continue;let col=e.kind==='SWEEP'?'#f1be75':color(e.side);c.strokeStyle=c.fillStyle=col;c.setLineDash([3,3]);c.beginPath();c.moveTo(xp(e.pivot),y(e.price));c.lineTo(x(i),y(e.price));c.stroke();c.setLineDash([]);c.font='10px system-ui';c.fillText(e.kind,Math.max(left,Math.min(right-42,x(i)-12)),Math.max(top+10,y(e.price)-4))}}
 function line(v,label,col){if(v==null||v<low||v>high)return;c.setLineDash([4,3]);c.strokeStyle=col;c.beginPath();c.moveTo(left,y(v));c.lineTo(right,y(v));c.stroke();c.setLineDash([]);c.fillStyle=col;c.font='11px system-ui';c.fillText(label+' '+num(v,1),left+4,Math.max(top+11,y(v)-3))}
 if(!offset)line(state.price,'현재가','#dce5f4');if(!offset&&showSignals&&a?.status==='open'){line(a.entry,'ENTRY','#86a9ff');line(a.tp,'TP','#41d7b4');line(a.sl,'SL','#ff7482')}
 if(showSignals){const counts=new Map();for(let t of state.chart_signals||[]){let i=index(t.s+180000-1);if(i<0)continue;let k=i+':'+t.side,j=counts.get(k)||0;counts.set(k,j+1);let xx=x(i),yy=t.side===1?Math.min(bottom-14,y(r[i].l)+13+j*13):Math.max(top+13,y(r[i].h)-13-j*13);let col=color(t.side);c.fillStyle=col;c.strokeStyle=col;c.beginPath();c.moveTo(xx,yy+(t.side===1?-5:5));c.lineTo(xx-4,yy+(t.side===1?2:-2));c.lineTo(xx+4,yy+(t.side===1?2:-2));c.closePath();c.fill();c.font='bold 10px system-ui';let label=t.side===1?'LONG':'SHORT';c.fillText(label,Math.max(left,Math.min(right-c.measureText(label).width,xx-c.measureText(label).width/2)),yy+(t.side===1?12:-7))}}
 if($('history').checked){for(let t of state.chart_signals||[]){if(t.closed==null||t.exit==null)continue;let i=index(t.closed);if(i<0||t.exit<low||t.exit>high)continue;c.fillStyle=t.status==='TP'?'#41d7b4':t.status==='SL'?'#ff7482':'#a3afc0';c.font='bold 10px system-ui';c.fillText('× '+t.status,Math.max(left,Math.min(right-50,x(i)+3)),Math.max(top+10,y(t.exit)-3))}}
 c.restore();r.forEach((a,i)=>{let col=color(a.c>=a.o?1:-1);c.fillStyle=col;c.globalAlpha=.35;c.fillRect(x(i)-dx*.3,h-23-a.v/mv*25,dx*.6,a.v/mv*25);c.globalAlpha=1;if(i%Math.max(1,Math.floor(r.length/4))===0){c.fillStyle='#a3afc0';c.font='10px system-ui';let label=date(a.s).split(' ').slice(-2).join(' ');c.fillText(label,Math.max(left,Math.min(right-c.measureText(label).width,x(i))),h-5)}});
}
function render(s){state=s;$('version').textContent=s.version+' · 독립 SMC 연구';$('conn').textContent=s.connected?'Bybit 연결':'연결 대기';$('conn').className=s.connected?'pos':'neg';$('price').textContent=num(s.price);let d=s.detail||{},m=s.metrics||{},a=s.active;let flow=d.cvd==null?'—':pct(d.cvd)+' / 대량 '+pct(d.large)+' / 호가 '+pct(d.book);$('steps').innerHTML=kv('1 매집·분산/흡수',d.absorption?'후보 확인':'대기')+kv('2 유동성 스윕',d.sweep?date(d.sweep):'대기')+kv('3 구조 돌파',d.kind||'대기')+kv('4 실제 수급',flow)+kv('5 AI 판단',a?pct(a.p):'후보 대기')+kv('6 모의 진입',a?a.status:'대기')+kv('7 유동성 TP / SL',a?num(a.tp)+' / '+num(a.sl):'—')+kv('8 결과 검증·학습',s.train+'회')+kv('현재 상태',s.reason);$('ai').innerHTML=kv('온라인 학습',s.train+'회')+kv('최근 검증',m.n+' / 40')+kv('Brier AI / 기준',num(m.brier,4)+' / '+num(m.baseline,4))+kv('TP 도달률',pct(m.tp_rate))+kv('평균 순수익',pct(m.avg_net))+kv('AI 승인 비교',m.approved_n+'회 / '+pct(m.approved_net))+kv('검증 상태',m.ready?'기준 충족':'검증 중');$('position').innerHTML=a?kv('방향',a.side===1?'LONG':'SHORT')+kv('상태',a.status)+kv('AI TP 추정',pct(a.p))+kv('진입',num(a.entry))+kv('TP',num(a.tp))+kv('SL',num(a.sl))+kv('현재 순수익',pct(a.unrealized)):kv('진행 중','없음');$('data').innerHTML=Object.entries(s.frames).map(([k,v])=>kv(k+'분 연속봉',v.n+' / '+(v.structure?.trend===1?'상승':v.structure?.trend===-1?'하락':'혼조/대기'))).join('')+kv('이전 확정 가격봉 복구',s.imported_prices+'개'+(s.import_error?' · '+s.import_error:''))+kv('정상 실제 체결봉',s.flow_count)+kv('정상 호가봉',s.book_count)+kv('REST',s.rest_error||'오류 없음')+kv('WS',s.error||'오류 없음')+kv('텔레그램',s.telegram?'활성':'비활성')+kv('알림 전송',JSON.stringify(s.notifications))+kv('볼륨',s.storage?'마운트 확인':'확인 필요');$('blocks').innerHTML=s.blocks.map(x=>kv(x[0],x[1])).join('')||'대기';$('trades').innerHTML=s.history.map(t=>'<tr>'+[date(t.s),t.side===1?'LONG':'SHORT',pct(t.p),t.status,pct(t.net)].map(x=>'<td>'+esc(x)+'</td>').join('')+'</tr>').join('');draw()}
async function refresh(){if(loading)return;loading=true;try{let tf=$('tf').value,r=await fetch('/api/state?tf='+tf,{cache:'no-store'});if(!r.ok)throw Error();let s=await r.json();if(tf===$('tf').value)render(s)}catch(e){$('conn').textContent='서버 응답 지연'}finally{loading=false}}$('tf').onchange=()=>{offset=0;refresh()};$('history').onchange=$('structure').onchange=$('signals').onchange=draw;$('minus').onclick=()=>{n=Math.min(350,n+15);draw()};$('plus').onclick=()=>{n=Math.max(15,n-15);draw()};$('latest').onclick=()=>{offset=0;draw()};$('full').onclick=()=>{$('chart').classList.toggle('full');draw()};let cv=$('cv');cv.onpointerdown=e=>{cv.setPointerCapture(e.pointerId);points.set(e.pointerId,[e.clientX,e.clientY]);lastX=e.clientX;if(points.size===2){let v=[...points.values()];lastDist=Math.hypot(v[0][0]-v[1][0],v[0][1]-v[1][1])}};cv.onpointermove=e=>{if(!points.has(e.pointerId))return;points.set(e.pointerId,[e.clientX,e.clientY]);if(points.size===2){let v=[...points.values()],dist=Math.hypot(v[0][0]-v[1][0],v[0][1]-v[1][1]);if(lastDist>10&&dist>10){n=Math.max(15,Math.min(350,Math.round(n*lastDist/dist)));draw()}lastDist=dist}else if(lastX!=null){let dx=e.clientX-lastX,step=Math.trunc(dx/Math.max(2,(cv.clientWidth-78)/n));if(step){offset=Math.max(0,offset+step);lastX=e.clientX;draw()}}};cv.onpointerup=cv.onpointercancel=e=>{points.delete(e.pointerId);lastX=points.size===1?[...points.values()][0][0]:null;lastDist=null};cv.onwheel=e=>{e.preventDefault();n=Math.max(15,Math.min(350,n+(e.deltaY>0?10:-10)));draw()};window.addEventListener('resize',draw);refresh();setInterval(refresh,3000);
</script></body></html>'''

def make_app(e,password='',run=True):
    app=web.Application(client_max_size=65536)
    async def home(req):return web.Response(text=PAGE,content_type='text/html',headers={'Cache-Control':'no-store'})
    async def state(req):
        try:tf=int(req.query.get('tf','3'))
        except ValueError:raise web.HTTPBadRequest()
        if tf not in TFS:raise web.HTTPBadRequest()
        return web.json_response(e.state(tf),headers={'Cache-Control':'no-store'})
    async def health(req):return web.json_response(dict(server='ok',version=VERSION))
    async def test(req):
        expected='Basic '+base64.b64encode(('admin:'+password).encode()).decode()
        if not password or not secrets.compare_digest(req.headers.get('Authorization',''),expected):raise web.HTTPUnauthorized(headers={'WWW-Authenticate':'Basic realm="SmartMoney"'})
        if not e.telegram:raise web.HTTPBadRequest(text='Telegram 비활성')
        if e.db.execute("SELECT 1 FROM outbox WHERE msg='SMC 연결 테스트' AND at>?",(now()-60000,)).fetchone():raise web.HTTPTooManyRequests()
        e.queue('SMC 연결 테스트');e.db.commit();return web.json_response({'queued':True})
    async def lifecycle(app):
        tasks=[asyncio.create_task(f(e)) for f in (collect,recover,notify)] if run else []
        yield
        for t in tasks:t.cancel()
        await asyncio.gather(*tasks,return_exceptions=True);e.db.close()
    app.router.add_get('/',home);app.router.add_get('/admin',home);app.router.add_get('/api/state',state);app.router.add_get('/health',health);app.router.add_post('/api/telegram-test',test);app.cleanup_ctx.append(lifecycle);return app

if __name__=='__main__':
    folder=Path(os.getenv('DATA_DIR','/data'));folder.mkdir(parents=True,exist_ok=True)
    web.run_app(make_app(Engine(folder/'smc900.sqlite3'),os.getenv('DASH_PASSWORD','')),host='0.0.0.0',port=int(os.getenv('PORT','8080')),access_log=None)
