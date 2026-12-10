"""ETH order-book liquidity heatmap.

Polls public REST order books (Bybit linear, OKX swap, Binance spot via the public
market-data mirror) every ten seconds, bins resting liquidity in USD by price and keeps
the columns in memory only. Nothing is written to the database, so history restarts
with the process.
"""
import asyncio, base64, math, sys, time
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
BYBIT_WS = 'wss://stream.bybit.com/v5/public/linear'
BYBIT_TOPIC = 'orderbook.1000.ETHUSDT'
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
    """ETH resting per price row for bids and asks, rows center-HALF .. center+HALF (row = round(price / BIN))."""
    out = []
    lo = center - HALF
    for side in book:
        vals = array('f', bytes(4 * (2 * HALF + 1)))
        for p, q in side:
            k = int(round(p / BIN)) - lo
            if 0 <= k <= 2 * HALF:
                vals[k] += q
        out.append(vals)
    return tuple(out)


QK = 2000.0          # code = round(log1p(ETH) * QK): about 0.05% resolution, up to ~13M ETH


def encode(bids, asks):
    """One little-endian uint16 per row: low 15 bits = log-scaled ETH, top bit set when asks dominate."""
    codes = array('H', bytes(2 * len(bids)))
    for k, (b, a) in enumerate(zip(bids, asks)):
        x = b + a
        if x > 0:
            codes[k] = min(32767, max(1, int(round(math.log1p(x) * QK)))) | (0x8000 if a > b else 0)
    if sys.byteorder != 'little':
        codes.byteswap()
    return base64.b64encode(codes.tobytes()).decode()


def decode(b64):
    codes = array('H'); codes.frombytes(base64.b64decode(b64))
    if sys.byteorder != 'little':
        codes.byteswap()
    return [(math.expm1((c & 0x7FFF) / QK) if c else 0.0, bool(c & 0x8000)) for c in codes]


def _add_shifted(acc, arr, shift):
    n = len(acc)
    if shift >= 0:
        acc[shift:] = [x + y for x, y in zip(acc[shift:], arr[:n - shift])]
    else:
        acc[:n + shift] = [x + y for x, y in zip(acc[:n + shift], arr[-shift:])]


class Heatmap:
    def __init__(self, clock=time.time):
        self.clock = clock
        self.cols = deque(maxlen=KEEP)   # dict(t, c0, mid, venues={name: (bid array, ask array)})
        self.candles = {}                # minute ms -> [o, h, l, c, vol ETH]
        self.ok = {k: None for k in SOURCES}
        self.errors = {k: None for k in SOURCES}
        self.started = int(clock() * 1000)
        self._cache = {}
        self.ws_bids = {}; self.ws_asks = {}; self.ws_at = 0.0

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

    def _bucket(self, g, venues):
        n = 2 * HALF + 1; c0 = g[-1]['c0']; B = [0.0] * n; A = [0.0] * n; cnt = 0; have = set()
        for c in g:
            used = False
            for v in venues:
                pair = c['venues'].get(v)
                if pair is None:
                    continue
                used = True; have.add(v)
                _add_shifted(B, pair[0], c['c0'] - c0); _add_shifted(A, pair[1], c['c0'] - c0)
            cnt += used
        if not cnt:
            return None
        return c0, [x / cnt for x in B], [x / cnt for x in A], sorted(have)

    def payload(self, minutes=60, venues=('bybit', 'okx', 'spot'), since=None, step=None):
        """Columns averaged per step-second bucket. `since` is a bucket start: buckets from it on are rebuilt."""
        now = int(self.clock() * 1000)
        venues = tuple(v for v in SOURCES if v in venues) or tuple(SOURCES)
        step = step if step in (10, 30, 60) else (10 if minutes <= 60 else 30 if minutes <= 180 else 60)
        sm = step * 1000
        start = now - int(minutes) * 60_000
        lo_t = start // sm * sm if since is None else max(start // sm * sm, int(since) // sm * sm)
        groups = {}
        for c in list(self.cols):
            if c['t'] >= lo_t:
                groups.setdefault(c['t'] // sm * sm, []).append(c)
        cur = now // sm * sm
        out = []; tot = []
        for t, g in sorted(groups.items()):
            key = (step, venues, t)
            done = t + sm <= (self.cols[-1]['t'] if self.cols else 0)
            hit = self._cache.get(key) if done else None
            if hit is None or hit[0] != len(g):
                b = self._bucket(g, venues)
                if b is None:
                    continue
                hit = (len(g), b)
                if done:
                    self._cache[key] = hit
            c0, B, A, have = hit[1]
            out.append(dict(t=t, lo=c0 - HALF, q=encode(B, A), v=have))
            if since is None:
                tot.extend(x + y for x, y in zip(B, A) if x + y > 0)
        if self.cols:
            old = self.cols[0]['t']
            for k in [k for k in self._cache if k[2] < old]:
                del self._cache[k]
        tot.sort()
        vmax = tot[int(len(tot) * 0.995)] if tot else None
        cs = sorted(list(self.candles.items()))
        cs = [x for x in cs if x[0] >= (lo_t - 120_000 if since is not None else start - 60_000)]
        return dict(bin=BIN, rows=2 * HALF + 1, step=step, qk=QK, vmax=vmax, now=now, started=self.started,
                    cols=out, candles=[[k] + v for k, v in cs],
                    sources={k: dict(name=NAMES[k], ok=self.ok[k], error=self.errors[k]) for k in SOURCES})

    def apply_ws(self, msg):
        """Apply one Bybit public order-book message (snapshot or delta). Returns True when the book changed."""
        if not isinstance(msg, dict) or msg.get('topic') != BYBIT_TOPIC:
            return False
        d = msg.get('data') or {}
        if msg.get('type') == 'snapshot':
            self.ws_bids = {}; self.ws_asks = {}
        elif msg.get('type') != 'delta':
            return False
        for book, rows in ((self.ws_bids, d.get('b')), (self.ws_asks, d.get('a'))):
            for row in rows or ():
                try:
                    p, q = float(row[0]), float(row[1])
                except (TypeError, ValueError, IndexError):
                    continue
                if q > 0:
                    book[p] = q
                else:
                    book.pop(p, None)
        self.ws_at = self.clock()
        return True

    def ws_book(self, max_age=15.0):
        if self.clock() - self.ws_at > max_age or not self.ws_bids or not self.ws_asks:
            return None
        bids, asks = list(self.ws_bids.items()), list(self.ws_asks.items())
        if max(p for p, _ in bids) >= min(p for p, _ in asks):
            return None
        return bids, asks

    async def bybit_ws(self, session):
        """Bybit REST is geo-blocked from some regions; the public WebSocket feed is used instead."""
        while True:
            try:
                async with session.ws_connect(BYBIT_WS, heartbeat=20) as ws:
                    await ws.send_json({'op': 'subscribe', 'args': [BYBIT_TOPIC]})
                    async for m in ws:
                        if m.type.name != 'TEXT':
                            break
                        try:
                            self.apply_ws(m.json())
                        except ValueError:
                            continue
            except asyncio.CancelledError:
                raise
            except Exception as ex:
                self.errors['bybit'] = 'WS ' + type(ex).__name__
            self.ws_bids = {}; self.ws_asks = {}
            await asyncio.sleep(5)

    async def fetch(self, session, venue, url):
        if venue == 'bybit':
            book = self.ws_book()
            if book is not None:
                self.errors[venue] = None
                self.ok[venue] = int(self.clock() * 1000)
                return venue, book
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
            ws_task = asyncio.create_task(self.bybit_ws(session))
            try:
                await self._run(session)
            finally:
                ws_task.cancel()
                await asyncio.gather(ws_task, return_exceptions=True)

    async def _run(self, session):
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
