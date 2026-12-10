"""ETH order-book liquidity heatmap.

Polls public REST order books (Bybit linear, OKX swap, Binance spot via the public
market-data mirror) every ten seconds, bins resting liquidity in USD by price and keeps
the columns in memory only. Nothing is written to the database, so history restarts
with the process.
"""
import asyncio, base64, math, time
from array import array
from collections import deque

BIN = 0.5            # USD per price row
HALF = 200           # rows kept on each side of the mid price (about +-100 USD)
STEP_MS = 10_000     # one column every 10 seconds
KEEP = 6 * 360       # six hours of columns
OKX_CT = 0.1         # ETH per OKX ETH-USDT-SWAP contract

SOURCES = {
    'bybit': 'https://api.bybit.com/v5/market/orderbook?category=linear&symbol=ETHUSDT&limit=500',
    'okx': 'https://www.okx.com/api/v5/market/books-full?instId=ETH-USDT-SWAP&sz=5000',
    'spot': 'https://data-api.binance.vision/api/v3/depth?symbol=ETHUSDT&limit=5000',
}
CANDLES = 'https://www.okx.com/api/v5/market/candles?instId=ETH-USDT-SWAP&bar=1m&limit={n}'
NAMES = {'bybit': '바이비트 선물', 'okx': 'OKX 선물', 'spot': '바이낸스 현물'}


def _levels(rows, mult=1.0):
    out = []
    for row in rows or ():
        try:
            p, q = float(row[0]), float(row[1]) * mult
        except (TypeError, ValueError, IndexError):
            continue
        if p > 0 and q > 0 and math.isfinite(p) and math.isfinite(q):
            out.append((p, q))
    return out


def parse(venue, payload):
    """Return (bids, asks) as lists of (price, ETH quantity) or None when the payload is not a book."""
    try:
        if venue == 'bybit':
            if payload.get('retCode') != 0:
                return None
            r = payload['result']
            bids, asks = _levels(r.get('b')), _levels(r.get('a'))
        elif venue == 'okx':
            if str(payload.get('code')) != '0':
                return None
            r = payload['data'][0]
            bids, asks = _levels(r.get('bids'), OKX_CT), _levels(r.get('asks'), OKX_CT)
        elif venue == 'spot':
            bids, asks = _levels(payload.get('bids')), _levels(payload.get('asks'))
        else:
            return None
    except (AttributeError, KeyError, IndexError, TypeError):
        return None
    if not bids or not asks or max(p for p, _ in bids) >= min(p for p, _ in asks):
        return None
    return bids, asks


def mid_of(book):
    bids, asks = book
    return (max(p for p, _ in bids) + min(p for p, _ in asks)) / 2


def bin_book(book, center):
    """USD notional per price row, rows center-HALF .. center+HALF (row = round(price / BIN))."""
    vals = array('f', bytes(4 * (2 * HALF + 1)))
    lo = center - HALF
    for side in book:
        for p, q in side:
            k = int(round(p / BIN)) - lo
            if 0 <= k <= 2 * HALF:
                vals[k] += p * q
    return vals


class Heatmap:
    def __init__(self, clock=time.time):
        self.clock = clock
        self.cols = deque(maxlen=KEEP)   # dict(t, c0, mid, venues={name: array})
        self.candles = {}                # minute ms -> [o, h, l, c, vol ETH]
        self.ok = {k: None for k in SOURCES}
        self.errors = {k: None for k in SOURCES}
        self.started = int(clock() * 1000)

    def add_column(self, t, books):
        mids = [mid_of(books[k]) for k in ('okx', 'bybit', 'spot') if books.get(k)]
        if not mids:
            return None
        mid = mids[0]
        c0 = int(round(mid / BIN))
        col = dict(t=t, c0=c0, mid=mid, venues={k: bin_book(b, c0) for k, b in books.items() if b})
        self.cols.append(col)
        return col

    def add_candles(self, payload):
        try:
            rows = payload['data'] if str(payload.get('code')) == '0' else []
        except (AttributeError, TypeError):
            rows = []
        for r in rows:
            try:
                ts = int(r[0]); self.candles[ts] = [float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[6])]
            except (TypeError, ValueError, IndexError):
                continue
        cut = int(self.clock() * 1000) - KEEP * STEP_MS - 60_000
        for ts in [k for k in self.candles if k < cut]:
            del self.candles[ts]

    def payload(self, minutes=60, venues=('bybit', 'okx', 'spot'), since=None, vmax=None, step=None):
        now = int(self.clock() * 1000)
        venues = [v for v in venues if v in SOURCES] or list(SOURCES)
        start = now - int(minutes) * 60_000
        cols = [c for c in list(self.cols) if c['t'] >= start and (since is None or c['t'] > since)]
        step = step or (10 if minutes <= 60 else 30 if minutes <= 180 else 60)
        groups = {}
        for c in cols:
            groups.setdefault(c['t'] // (step * 1000) * step * 1000, []).append(c)
        merged = []
        for t, g in sorted(groups.items()):
            c0 = g[-1]['c0']; n = 2 * HALF + 1; acc = [0.0] * n; cnt = 0; have = set()
            for c in g:
                shift = c['c0'] - c0
                used = False
                for v in venues:
                    arr = c['venues'].get(v)
                    if arr is None:
                        continue
                    used = True; have.add(v)
                    for k in range(n):
                        j = k + shift
                        if 0 <= j < n and arr[k]:
                            acc[j] += arr[k]
                cnt += used
            if cnt:
                merged.append((t, c0, [x / cnt for x in acc], sorted(have)))
        if vmax is None:
            nz = sorted(x for _, _, a, _ in merged for x in a if x > 0)
            vmax = nz[int(len(nz) * 0.995)] if nz else 1.0
        vmax = max(float(vmax), 1.0)
        top = math.log1p(vmax / 1000.0)
        out = []
        for t, c0, a, have in merged:
            q = bytes(min(255, int(255 * math.log1p(x / 1000.0) / top)) if x > 0 else 0 for x in a)
            out.append(dict(t=t, lo=c0 - HALF, q=base64.b64encode(q).decode(), v=have))
        cs = sorted(list(self.candles.items()))
        if since is not None:
            cs = [x for x in cs if x[0] >= since - 120_000]
        else:
            cs = [x for x in cs if x[0] >= start - 60_000]
        return dict(bin=BIN, rows=2 * HALF + 1, step=step, vmax=vmax, now=now, started=self.started,
                    cols=out, candles=[[k] + v for k, v in cs],
                    sources={k: dict(name=NAMES[k], ok=self.ok[k], error=self.errors[k]) for k in SOURCES})

    async def fetch(self, session, venue, url):
        try:
            async with session.get(url) as r:
                if r.status != 200:
                    self.errors[venue] = f'HTTP {r.status}'
                    return venue, None
                data = await r.json(content_type=None)
        except Exception as ex:  # network errors must not stop the loop
            self.errors[venue] = type(ex).__name__
            return venue, None
        book = parse(venue, data)
        if book is None:
            self.errors[venue] = '형식 오류'
        else:
            self.errors[venue] = None
            self.ok[venue] = int(self.clock() * 1000)
        return venue, book

    async def loop(self, session_factory):
        async with session_factory() as session:
            try:
                async with session.get(CANDLES.format(n=300)) as r:
                    self.add_candles(await r.json(content_type=None))
            except Exception:
                pass
            while True:
                now = self.clock()
                t = int(now * 1000) // STEP_MS * STEP_MS + STEP_MS
                await asyncio.sleep(max(0.0, t / 1000 - now))
                res = await asyncio.gather(*(self.fetch(session, v, u) for v, u in SOURCES.items()))
                self.add_column(t, {v: b for v, b in res if b})
                try:
                    async with session.get(CANDLES.format(n=3)) as r:
                        self.add_candles(await r.json(content_type=None))
                except Exception:
                    pass
