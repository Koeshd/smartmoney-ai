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
        self.storage_mounted=bool(os.path.ismount(Path(path).parent))
        self.bars={}; self.klines={}; self.book={}; self.seen=OrderedDict(); self.live={}; self.connected=False; self.start=0; self.last=0; self.error=''; self.alerts=[dict(at=a,text=x) for a,x in reversed(self.db.execute('SELECT at,text FROM tv58_alerts ORDER BY id DESC LIMIT 50').fetchall())]; self.acks=False
    def begin(self,t):
        self.connected=True; self.start=t; self.last=t; self.acks=False; self.live={}; self.bars.clear(); self.klines.clear(); self.book.clear()
    def end(self): self.connected=False; self.acks=False; self.bars.clear(); self.klines.clear(); self.book.clear()
    def feed(self,m,t):
        self.last=t
        if m.get('op')=='subscribe':
            if m.get('success') is not True: raise ValueError('subscribe failed')
            self.acks=True; self.start=t
        topic=m.get('topic',''); data=m.get('data')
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
                if old is None or s>old:
                    self.ai.step(s); self.flow510.step(s); self.price510.step(s)
            self.db.commit(); del self.klines[s]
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
        return {'flow510':f,'cvd510':cvd,'connected':self.connected and self.acks and t-self.last<30000,'last_ms':self.last,'error':self.error,'live':self.live,'bar':dict(a,delta=a['buy']-a['sell'],buy_pct=100*a['buy']/total if total else None,partial=self.start>start or not self.connected),'stored':n,'checks_passed':u,'rows':rows,'alerts':self.alerts[-10:],'ai':ai,'storage_mounted':self.storage_mounted,'volume_env':os.environ.get('RAILWAY_VOLUME_MOUNT_PATH','')}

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

PAGE='''<!doctype html><html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>SmartMoney V5.10</title><style>body{font:16px system-ui;background:#10151d;color:#e9edf5;margin:16px}section{background:#1a2331;padding:14px;border-radius:12px;margin:12px 0}h1{font-size:23px}h2{font-size:17px}small{color:#aab6c6}pre{white-space:pre-wrap;overflow-wrap:anywhere}canvas{width:100%;height:180px}p{margin:8px 0}.num{font-size:28px}</style><h1>SmartMoney V5.10 Live AI</h1><small>BYBIT BTCUSDT perpetual · 3분봉 · 모의 연구 전용</small><section><div id="status">연결 확인 중</div><div class="num" id="price">—</div><small id="age"></small><p id="flow"></p><p id="book"></p><small>현재 봉 수치는 진행 중 집계이며 최종 학습값이 아닙니다.</small></section><section><h2>확정 3분봉</h2><canvas id="chart" width="720" height="360"></canvas><p id="counts"></p><small>품질 검사 통과는 무손실 보장이 아닙니다.</small></section><section><h2>실시간 수급 AI · 15분 뒤 방향</h2><p id="aistatus"></p><p id="aiprob"></p><p id="aimetrics"></p><small>상승 대 비상승 확률 연구용 · TP/SL 승률 아님 · 자동 주문 없음</small></section><section><h2>V5.10 실제 체결 수급 AI</h2><p id="cvd510"></p><p id="large510"></p><p id="model510"></p><p id="score510"></p><p id="prob510"></p><small>대량 체결: 개별 공개 체결 메시지 10만 USDT 이상 (고래 신원·주문 전체 크기 아님). CVD는 연속 확정봉 구간 합계. 기존 V5.8과 별도 학습.</small></section><section><h2>저장 및 백업</h2><p id="storage"></p><p><a style="color:#59d5bd" href="/export/bars.csv">확정봉 CSV</a> · <a style="color:#59d5bd" href="/export/forecasts.csv">AI 예측 기록 CSV</a> · <a style="color:#59d5bd" href="/export/flow510.csv">대량 체결 CSV</a> · <a style="color:#59d5bd" href="/export/flow_forecasts.csv">수급 예측 CSV</a> · <a style="color:#59d5bd" href="/export/price_forecasts.csv">가격 비교 CSV</a></p></section><section><h2>TradingView B 최근 알림</h2><pre id="alerts">수신 대기</pre><small>표시 전용 · DB 저장 · 자동 주문 없음</small></section><script>const $=x=>document.getElementById(x), f=(x,n=2)=>x==null?'—':Number(x).toFixed(n);async function update(){try{let r=await fetch('/api/state',{cache:'no-store'});if(!r.ok)throw Error(r.status);let s=await r.json(),l=s.live,b=s.bar;$('status').textContent=s.connected?'거래소 연결됨':'연결 끊김 / 대기 '+s.error;$('price').textContent=f(l.price);$('age').textContent='마지막 체결 '+(l.trade_ts?new Date(l.trade_ts).toLocaleTimeString('ko-KR'):'—');$('flow').textContent='매수 '+f(b.buy)+' BTC / 매도 '+f(b.sell)+' BTC / 델타 '+f(b.delta)+' BTC'+(b.partial?' (부분봉)':'');$('book').textContent='최우선 호가 불균형 '+f(l.imb==null?null:l.imb*100,1)+'% / 스프레드 '+f(l.spread,3)+' bps';$('counts').textContent='저장 '+s.stored+'봉 / 품질검사 통과 '+s.checks_passed+'봉';let a=s.ai;$('aistatus').textContent=a.status+' / 학습 '+a.train+'/'+a.min_train+' / 순차 예측 검증 '+a.audit+'/'+a.min_audit;$('aiprob').textContent=a.p_up==null?'예측 공개 대기':'상승 '+f(a.p_up*100,1)+'% / 비상승 '+f((1-a.p_up)*100,1)+'% · '+new Date(a.target).toLocaleTimeString('ko-KR');$('aimetrics').textContent='Brier AI/기준 '+f(a.brier,4)+' / '+f(a.baseline_brier,4)+' · 방향 적중률 '+f(a.accuracy==null?null:a.accuracy*100,1)+'% · 공백 제외 '+a.gaps;let m=s.flow510,d=s.cvd510;$('cvd510').textContent=[4,12].map(k=>k*3+'분 델타 '+(d[k]?f(d[k].delta)+' BTC / '+d[k].divergence:'데이터 대기')).join(' · ');$('large510').textContent='현재봉 대량 매수 '+f(b.large_buy)+' / 매도 '+f(b.large_sell)+' BTC · '+b.large_n+'건';$('model510').textContent=m.status+' / 학습 '+m.train+'/200 / 검증 '+m.audit+'/100';$('score510').textContent='Brier 수급/가격/기준 '+f(m.brier,4)+' / '+f(m.price_brier,4)+' / '+f(m.baseline_brier,4);$('prob510').textContent=m.p_up==null?'예측 공개 대기':'15분 후 상승 '+f(m.p_up*100,1)+'% · '+new Date(m.target).toLocaleTimeString('ko-KR');$('storage').textContent=s.storage_mounted?'저장 경로 마운트 감지':'영구 저장 확인 안 됨 — 재배포 전 백업 필요';$('alerts').textContent=s.alerts.length?s.alerts.map(a=>new Date(a.at).toLocaleString('ko-KR')+' '+a.text).reverse().join('\\n\\n'):'수신 대기';let c=$('chart'),g=c.getContext('2d'),rows=s.rows.slice().reverse(),p=rows.map(x=>x[1]);g.clearRect(0,0,c.width,c.height);if(p.length){let lo=Math.min(...p),hi=Math.max(...p);g.strokeStyle='#59d5bd';g.lineWidth=3;g.beginPath();p.forEach((v,i)=>{let x=20+i*680/Math.max(1,p.length-1),y=330-(v-lo)/Math.max(hi-lo,1)*300;i?g.lineTo(x,y):g.moveTo(x,y)});g.stroke();g.fillStyle='#aab6c6';g.font='23px system-ui';g.fillText(f(hi),20,24);g.fillText(f(lo),20,350)}}catch(e){$('status').textContent='서버 응답 없음'}}update();setInterval(update,2000)</script></html>'''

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
        if not re.fullmatch(r'V4\.26 (LONG|SHORT) \| [^|\r\n]{1,60} \| [0-9.]+ \| P [^|\r\n]{1,30} \| [^\r\n]{1,80}',raw): raise web.HTTPBadRequest(text='Unexpected B alert format')
        t=now()
        if not any(a['text']==raw and t-a['at']<60000 for a in c.alerts):
            c.db.execute('INSERT INTO tv58_alerts(at,text) VALUES(?,?)',(t,raw))
            c.db.execute('DELETE FROM tv58_alerts WHERE id <= (SELECT COALESCE(MAX(id),0)-1000 FROM tv58_alerts)'); c.db.commit()
            c.alerts.append({'at':t,'text':raw}); c.alerts=c.alerts[-50:]
        return web.json_response({'ok':True})
    async def export(req):
        table={'bars.csv':'bars','forecasts.csv':'ai58_forecasts','flow510.csv':'flow510_bars','flow_forecasts.csv':'ai510_flow_forecasts','price_forecasts.csv':'ai510_price_forecasts'}.get(req.match_info['filename'])
        if table is None: raise web.HTTPNotFound()
        cur=c.db.execute('SELECT * FROM '+table+' ORDER BY start')
        buf=io.StringIO(); writer=csv.writer(buf); writer.writerow([d[0] for d in cur.description]); writer.writerows(cur)
        return web.Response(text=buf.getvalue(),content_type='text/csv',headers={'Content-Disposition':'attachment; filename='+req.match_info['filename'],'Cache-Control':'no-store'})
    async def health(req): return web.json_response({'server':'ok'})
    app.router.add_get('/',home); app.router.add_get('/api/state',state); app.router.add_get('/health',health); app.router.add_get('/export/{filename}',export); app.router.add_post('/hook/{token}',hook)
    async def lifecycle(app):
        task=asyncio.create_task(collect(c)) if run_ws else None
        yield
        if task:
            task.cancel(); await asyncio.gather(task,return_exceptions=True)
        c.db.close()
    app.cleanup_ctx.append(lifecycle)
    return app
if __name__=='__main__':
    password=os.environ.get('DASH_PASSWORD',''); token=os.environ.get('WEBHOOK_TOKEN','')
    if len(password)<16 or len(token)<24 or not re.fullmatch(r'[A-Za-z0-9_-]+',token): raise SystemExit('Set DASH_PASSWORD (16+ chars) and WEBHOOK_TOKEN (24+ URL-safe chars).')
    folder=Path(os.environ.get('DATA_DIR','/data')); folder.mkdir(parents=True,exist_ok=True)
    web.run_app(make_app(Collector(folder/'live.sqlite3'),password,token),host='0.0.0.0',port=int(os.environ.get('PORT','8080')),access_log=None)
