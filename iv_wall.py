"""IV Wall calculator: the page, its calculation script and the data service behind it.

The calculation runs in the browser (iv-wall-calc.js). This module only serves the files and answers
`/api/iv-wall/quote`, the one place where prices and IV are looked up. It knows the live price of the coins this site
already follows and their Deribit DVOL; the user types the rest. To connect another price or IV API,
add a provider below. A provider that needs a key reads it from a server environment variable, never from
the page."""
import asyncio, math, re, time
from pathlib import Path
from aiohttp import web, ClientError, ClientSession, ClientTimeout

PAGE=Path(__file__).with_name('iv-wall-page.html')
SCRIPT=Path(__file__).with_name('iv-wall-calc.js')
SYMBOL=re.compile(r'[A-Z0-9][A-Z0-9._/\-]{0,19}')
FRESH_MS=15_000

class Quote(dict):
    """What a provider knows about a symbol: price and/or iv (annualised %, or None), each with its source name."""

def engine_price_provider(engines,clock=time.time):
    """Live price of the symbols this site already collects (its own exchange feed, no key needed)."""
    async def provider(symbol):
        e=engines.get(symbol)
        if e is None:return None
        price=live_price(e,clock)
        if price is None:return Quote(price=None,price_note='실시간 가격을 아직 받지 못했습니다. 잠시 뒤 다시 시도하세요.')
        return Quote(price=price,price_source='사이트 실시간 가격')
    return provider

DVOL_URL='https://www.deribit.com/api/v2/public/get_volatility_index_data'
DVOL={'BTCUSDT':'BTC','ETHUSDT':'ETH'}
DVOL_CACHE_S=60

def dvol_provider(fetch=None,clock=time.time):
    """Deribit DVOL: the 30-day implied volatility index of BTC and ETH options (annualised %). Public, no key.
    The last value is kept for a minute so the page cannot make this server hammer Deribit.

    A source that needs a key is added the same way: read the key with os.getenv(...) here, on the server."""
    cache={}
    async def http(currency,t):
        params=dict(currency=currency,start_timestamp=str(t-600_000),end_timestamp=str(t),resolution='60')
        async with ClientSession(timeout=ClientTimeout(total=6)) as session:
            async with session.get(DVOL_URL,params=params) as r:
                r.raise_for_status();return await r.json()
    fetch=fetch or http
    async def provider(symbol):
        currency=DVOL.get(symbol)
        if currency is None:return None
        t=clock();hit=cache.get(currency)
        if hit is None or t-hit[0]>=DVOL_CACHE_S:
            try:
                rows=(await fetch(currency,int(t*1000)))['result']['data'];iv=float(rows[-1][4])
                if not math.isfinite(iv) or not 0<iv<1000:raise ValueError
                hit=cache[currency]=(t,round(iv,2))
            except (ClientError,asyncio.TimeoutError,KeyError,IndexError,TypeError,ValueError):
                if hit is None or t-hit[0]>3600:return Quote(iv=None,iv_note='Deribit에서 IV를 받지 못했습니다. 직접 입력하세요.')
        return Quote(iv=hit[1],iv_source='Deribit DVOL · 30일 내재변동성')
    return provider

Z={68:1.0,80:1.282,90:1.645,95:1.96}
DAY_MS=86_400_000
WINDOW_MS=4*3_600_000      # the chart walls are recomputed every 4 hours (01, 05, 09, 13, 17, 21 h in Korea)

def walls(price,iv,days=1.0,basis=365,confidence=90):
    """Same formula as iv-wall-calc.js: 1σ = S × σ × √(days / basis), wall = S ± z × 1σ."""
    sigma1=price*iv/100*math.sqrt(days/basis);move=Z[confidence]*sigma1
    outer=Z[95]*sigma1      # the wall is drawn as a zone from the chosen confidence out to 95%
    return dict(base=price,iv=iv,confidence=confidence,sigma1=sigma1,upper=price+move,lower=price-move,upper68=price+sigma1,lower68=price-sigma1,
                upper80=price+Z[80]*sigma1,lower80=price-Z[80]*sigma1,upper95=price+outer,lower95=price-outer)

def live_price(e,clock=time.time):
    """The engine's live price, or None when it is missing or older than FRESH_MS."""
    live=getattr(e,'live',None) or {};price=live.get('price')
    if not getattr(e,'connected',False) or not isinstance(price,(int,float)) or not math.isfinite(price) or price<=0:return None
    return float(price) if 0<=clock()*1000-live.get('ts',0)<FRESH_MS else None

class DailyWalls:
    """The current IV Wall for each followed coin, shown on its heatmap chart. A whole day's range is too wide to
    trade inside, so the walls cover 4-hour windows: base = the window's opening price, IV = Deribit DVOL when
    first computed in that window, period 4 hours, 365-day year. Two zones on each side: the inner wall from the
    68% line (1σ) to the 80% line, the outer wall from the 90% line to the 95% line. Kept in memory only.

    on_touch(engine, side, levels, price, tier) is called when the price reaches a wall: side -1 above
    (fade = short), 1 below (fade = long); tier 1 = inner wall, 2 = outer wall. One call per touch: it re-arms
    only after the price has come back within half a σ of the base. A price already past a wall when first seen
    (after a restart) is not a touch."""
    def __init__(self,engines,iv_provider,clock=time.time,on_touch=None):
        self.engines=engines;self.iv_provider=iv_provider;self.clock=clock;self.on_touch=on_touch;self.levels={};self.armed={}
    def day_open(self,e,day):
        """The window's opening price: the close of the hour before it (known the moment the window starts)."""
        for row in e.rows(60,None,30):
            if row['s']==day-3_600_000:return row['c']
        return None
    def touch(self,symbol,e,w):
        price=live_price(e,self.clock)
        if price is None:return
        key=(symbol,w['day']);armed=self.armed.get(key);off=(price-w['base'])/w['sigma1'];side=-1 if off>0 else 1
        tier=2 if abs(off)>=Z[w['confidence']] else 1 if abs(off)>=1 else 0
        if armed is None:
            armed={(sd,tr):not (sd==side and tier>=tr) for sd in (-1,1) for tr in (1,2)}
            self.armed={key:armed,**{k:v for k,v in self.armed.items() if k[0]!=symbol}};return
        if abs(off)<=.5:
            for k in armed:armed[k]=True
            return
        if tier and armed[side,tier]:
            for tr in range(1,tier+1):armed[side,tr]=False       # reaching the outer wall also uses up the inner one
            if self.on_touch:self.on_touch(e,side,w,price,tier)
    async def refresh(self):
        day=int(self.clock()*1000)//WINDOW_MS*WINDOW_MS
        for symbol,e in self.engines.items():
            found=self.levels.get(symbol)
            if found is None or found['day']!=day:
                found=None;base=self.day_open(e,day)
                if base and base>0:
                    iv=((await self.iv_provider(symbol)) or {}).get('iv')
                    if iv:found=self.levels[symbol]=dict(walls(float(base),float(iv),WINDOW_MS/DAY_MS),day=day,until=day+WINDOW_MS,
                                                         hours=WINDOW_MS//3_600_000,source='Deribit DVOL')
            heat=getattr(e,'heat',None)
            if heat is not None:heat.ivwall=found
            if found:self.touch(symbol,e,found)
    async def loop(self,every=10):
        while True:
            try:await self.refresh()
            except asyncio.CancelledError:raise
            except Exception as ex:print('iv wall',type(ex).__name__,ex,flush=True)
            await asyncio.sleep(every)

class QuoteService:
    """Asks each provider in turn and merges what they know. The page calls this through /api/iv-wall/quote."""
    def __init__(self,providers):self.providers=list(providers)
    async def lookup(self,symbol):
        out=Quote(symbol=symbol,price=None,iv=None)
        for provider in self.providers:
            try:found=await provider(symbol)
            except Exception as ex:      # one broken source must not hide the others
                out.setdefault('errors',[]).append(type(ex).__name__);continue
            for k,v in (found or {}).items():
                if out.get(k) is None:out[k]=v
        if out['price'] is None and 'price_note' not in out:out['price_note']='이 종목은 가격 자동 조회를 지원하지 않습니다. 직접 입력하세요.'
        if out['iv'] is None and 'iv_note' not in out:out['iv_note']='이 종목은 IV 자동 조회를 지원하지 않습니다. 직접 입력하세요.'
        return out

def add_iv_wall(app,engines=None,service=None,run=False,on_touch=None):
    """Routes: /iv-wall (page), /assets/iv-wall-calc.js (calculation), /api/iv-wall/quote?symbol= (data service).
    With run=True it also keeps today's walls on each engine's heatmap."""
    engines=engines or {};dvol=dvol_provider()
    service=service or QuoteService([engine_price_provider(engines),dvol])
    if run:
        async def life(app):
            task=asyncio.create_task(DailyWalls(engines,dvol,on_touch=on_touch).loop())
            yield
            task.cancel();await asyncio.gather(task,return_exceptions=True)
        app.cleanup_ctx.append(life)
    async def page(req):
        return web.Response(text=PAGE.read_text(encoding='utf-8'),content_type='text/html',headers={'Cache-Control':'no-store'})
    async def script(req):
        return web.Response(text=SCRIPT.read_text(encoding='utf-8'),content_type='application/javascript',headers={'Cache-Control':'no-cache'})
    async def quote(req):
        symbol=req.query.get('symbol','').strip().upper()
        if not SYMBOL.fullmatch(symbol):raise web.HTTPBadRequest(text='종목명을 확인하세요.')
        return web.json_response(await service.lookup(symbol),headers={'Cache-Control':'no-store'})
    app.router.add_get('/iv-wall',page)
    app.router.add_get('/assets/iv-wall-calc.js',script)
    app.router.add_get('/api/iv-wall/quote',quote)
