import asyncio, os, json, time, secrets, base64, sqlite3, re, math
from collections import OrderedDict
from pathlib import Path
from aiohttp import web, ClientSession, WSMsgType

SYMBOL='BTCUSDT'; STEP=180000
URL='wss://stream.bybit.com/v5/public/linear'
TOPICS=[f'publicTrade.{SYMBOL}',f'orderbook.1.{SYMBOL}',f'kline.3.{SYMBOL}']
def now(): return int(time.time()*1000)
def bucket(t): return t//STEP*STEP

def newbar(): return dict(buy=0.,sell=0.,trades=0)
class Collector:
    def __init__(self, path):
        self.db=sqlite3.connect(path)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('CREATE TABLE IF NOT EXISTS bars (start INTEGER PRIMARY KEY, o REAL,h REAL,l REAL,c REAL,volume REAL,buy REAL,sell REAL,delta REAL,trades INTEGER,book_imb REAL,book_n INTEGER,usable INTEGER,reason TEXT)')
        self.db.commit()
        self.bars={}; self.klines={}; self.book={}; self.seen=OrderedDict(); self.live={}; self.connected=False; self.start=0; self.last=0; self.error=''; self.alerts=[]; self.acks=False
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
        for s,k in list(self.klines.items()):
            if t<s+STEP+15000: continue
            a=self.bars.pop(s,newbar()); b=self.book.pop(s,{})
            volume=float(k['volume']); tot=a['buy']+a['sell']; reasons=[]
            if not self.connected or not self.acks or self.start>s: reasons.append('partial_session')
            if len(b)<120: reasons.append('book_sparse')
            if abs(tot-volume)>max(0.00001,volume*0.001): reasons.append('volume_mismatch')
            values=[s,*[float(k[x]) for x in ('open','high','low','close','volume')],a['buy'],a['sell'],a['buy']-a['sell'],a['trades'],sum(b.values())/len(b) if b else None,len(b),int(not reasons),','.join(reasons) or 'checks_passed']
            self.db.execute('INSERT OR IGNORE INTO bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',values); self.db.commit(); del self.klines[s]
        for d in (self.bars,self.book):
            for s in list(d):
                if s<t-3*STEP: del d[s]
    def state(self):
        t=now(); start=bucket(t); a=self.bars.get(start,newbar()); total=a['buy']+a['sell']
        n,u=self.db.execute('SELECT COUNT(*),COALESCE(SUM(usable),0) FROM bars').fetchone()
        rows=self.db.execute('SELECT start,c,delta,usable,reason FROM bars ORDER BY start DESC LIMIT 40').fetchall()
        return {'connected':self.connected and self.acks and t-self.last<30000,'last_ms':self.last,'error':self.error,'live':self.live,'bar':dict(a,delta=a['buy']-a['sell'],buy_pct=100*a['buy']/total if total else None,partial=self.start>start or not self.connected),'stored':n,'checks_passed':u,'rows':rows,'alerts':self.alerts[-10:]}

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

PAGE='''<!doctype html><html lang="ko"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>SmartMoney Live Bridge</title><style>body{font:16px system-ui;background:#10151d;color:#e9edf5;margin:16px}section{background:#1a2331;padding:14px;border-radius:12px;margin:12px 0}h1{font-size:23px}h2{font-size:17px}small{color:#aab6c6}pre{white-space:pre-wrap;overflow-wrap:anywhere}canvas{width:100%;height:180px}p{margin:8px 0}.num{font-size:28px}</style><h1>SmartMoney V5 Live</h1><small>BYBIT BTCUSDT perpetual · 3분봉 · 모의 연구 전용</small><section><div id="status">연결 확인 중</div><div class="num" id="price">—</div><small id="age"></small><p id="flow"></p><p id="book"></p><small>현재 봉 수치는 진행 중 집계이며 최종 학습값이 아닙니다.</small></section><section><h2>확정 3분봉</h2><canvas id="chart" width="720" height="360"></canvas><p id="counts"></p><small>품질 검사 통과는 무손실 보장이 아닙니다.</small></section><section><h2>TradingView B 최근 알림</h2><pre id="alerts">수신 대기</pre><small>표시 전용 · 서버 재시작 시 알림 목록 초기화 · 자동 주문 없음</small></section><script>const $=x=>document.getElementById(x), f=(x,n=2)=>x==null?'—':Number(x).toFixed(n);async function update(){try{let r=await fetch('/api/state',{cache:'no-store'});if(!r.ok)throw Error(r.status);let s=await r.json(),l=s.live,b=s.bar;$('status').textContent=s.connected?'거래소 연결됨':'연결 끊김 / 대기 '+s.error;$('price').textContent=f(l.price);$('age').textContent='마지막 체결 '+(l.trade_ts?new Date(l.trade_ts).toLocaleTimeString('ko-KR'):'—');$('flow').textContent='매수 '+f(b.buy)+' BTC / 매도 '+f(b.sell)+' BTC / 델타 '+f(b.delta)+' BTC'+(b.partial?' (부분봉)':'');$('book').textContent='최우선 호가 불균형 '+f(l.imb==null?null:l.imb*100,1)+'% / 스프레드 '+f(l.spread,3)+' bps';$('counts').textContent='저장 '+s.stored+'봉 / 품질검사 통과 '+s.checks_passed+'봉';$('alerts').textContent=s.alerts.length?s.alerts.map(a=>new Date(a.at).toLocaleString('ko-KR')+' '+a.text).reverse().join('\\n\\n'):'수신 대기';let c=$('chart'),g=c.getContext('2d'),rows=s.rows.slice().reverse(),p=rows.map(x=>x[1]);g.clearRect(0,0,c.width,c.height);if(p.length){let lo=Math.min(...p),hi=Math.max(...p);g.strokeStyle='#59d5bd';g.lineWidth=3;g.beginPath();p.forEach((v,i)=>{let x=20+i*680/Math.max(1,p.length-1),y=330-(v-lo)/Math.max(hi-lo,1)*300;i?g.lineTo(x,y):g.moveTo(x,y)});g.stroke();g.fillStyle='#aab6c6';g.font='23px system-ui';g.fillText(f(hi),20,24);g.fillText(f(lo),20,350)}}catch(e){$('status').textContent='서버 응답 없음'}}update();setInterval(update,2000)</script></html>'''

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
        if not any(a['text']==raw and t-a['at']<60000 for a in c.alerts): c.alerts.append({'at':t,'text':raw}); c.alerts=c.alerts[-50:]
        return web.json_response({'ok':True})
    async def health(req): return web.json_response({'server':'ok'})
    app.router.add_get('/',home); app.router.add_get('/api/state',state); app.router.add_get('/health',health); app.router.add_post('/hook/{token}',hook)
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
