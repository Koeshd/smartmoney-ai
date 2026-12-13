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
        live=getattr(e,'live',None) or {};price=live.get('price');age=clock()*1000-live.get('ts',0)
        if not getattr(e,'connected',False) or not isinstance(price,(int,float)) or not math.isfinite(price) or price<=0 or not 0<=age<FRESH_MS:
            return Quote(price=None,price_note='실시간 가격을 아직 받지 못했습니다. 잠시 뒤 다시 시도하세요.')
        return Quote(price=float(price),price_source='사이트 실시간 가격')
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

def add_iv_wall(app,engines=None,service=None):
    """Routes: /iv-wall (page), /assets/iv-wall-calc.js (calculation), /api/iv-wall/quote?symbol= (data service)."""
    service=service or QuoteService([engine_price_provider(engines or {}),dvol_provider()])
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
