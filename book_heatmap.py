"""Order-book liquidity heatmap (ETH by default, BTC through BTC_MARKET).

Polls public REST order books (Bybit linear, OKX swap, Binance spot via the public
market-data mirror) every ten seconds, bins resting liquidity in USD by price and keeps
the columns in memory only. Nothing is written to the database, so history restarts
with the process.
"""
import asyncio, base64, gzip, io, math, os, pickle, shutil, sys, time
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
TRADE_TOPIC = 'publicTrade.ETHUSDT'
SPOT_KLINES = 'https://data-api.binance.vision/api/v3/klines?symbol=ETHUSDT&interval=1m&limit={n}'
FP_BIN = 0.5         # footprint price row for the bar POC
GAP_MIN_ATR = 0.3    # smallest gap kept, in ATR(14) of the displacement bar
IMB_BAND = 0.005     # order-book imbalance counts resting size within +-0.5% of the mid price
CANDLES = 'https://www.okx.com/api/v5/market/candles?instId=ETH-USDT-SWAP&bar=1m&limit={n}'
NAMES = {'bybit': '바이비트 선물', 'okx': 'OKX 선물', 'spot': '바이낸스 현물'}


class Market:
    """What differs between coins: price row size, how far the rows reach, and the venue addresses."""

    def __init__(self, coin, bin, half, okx_ct):
        symbol, swap = coin + 'USDT', coin + '-USDT-SWAP'
        self.coin, self.bin, self.half, self.okx_ct, self.fp_bin = coin, bin, half, okx_ct, bin
        self.sources = {name: url.replace('ETHUSDT', symbol).replace('ETH-USDT-SWAP', swap) for name, url in SOURCES.items()}
        self.book_topic, self.trade_topic = 'orderbook.1000.' + symbol, 'publicTrade.' + symbol
        self.spot_klines = SPOT_KLINES.replace('ETHUSDT', symbol)
        self.candles = CANDLES.replace('ETH-USDT-SWAP', swap)


ETH_MARKET = Market('ETH', BIN, HALF, OKX_CT)
BTC_MARKET = Market('BTC', 10.0, 200, 0.01)   # 10 USD rows: about the same share of price as ETH's 0.5 USD      # 5 USD rows, about +-1,000 USD; one OKX BTC-USDT-SWAP contract = 0.01 BTC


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


def parse(venue, payload, okx_ct=OKX_CT):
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
            bids, asks = _levels(r.get('bids'), okx_ct), _levels(r.get('asks'), okx_ct)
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


def bin_book(book, center, bin=BIN, half=HALF):
    """ETH resting per price row for bids and asks, rows center-HALF .. center+HALF (row = round(price / BIN))."""
    out = []
    lo = center - half
    for side in book:
        vals = array('f', bytes(4 * (2 * half + 1)))
        for p, q in side:
            k = int(round(p / bin)) - lo
            if 0 <= k <= 2 * half:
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


SNAP_VERSION = 1
SAVE_EVERY = 300     # seconds between snapshots on disk (one more is written at shutdown)
MIN_FREE = 100 * 1024 * 1024   # the volume is 500 MB; the trading stores guard themselves at 48 MB


class _PlainUnpickler(pickle.Unpickler):
    """Snapshots hold only dicts, lists, tuples, bytes, numbers and strings: refuse any class or function."""
    def find_class(self, module, name):
        raise pickle.UnpicklingError(f'{module}.{name} is not allowed in a heatmap snapshot')


class Heatmap:
    def __init__(self, clock=time.time, market=None):
        self.clock = clock
        self.m = market or ETH_MARKET
        self.cols = deque(maxlen=KEEP)   # dict(t, c0, mid, venues={name: (bid array, ask array)})
        self.candles = {}                # minute ms -> [o, h, l, c, vol ETH]
        self.ok = {k: None for k in SOURCES}
        self.errors = {k: None for k in SOURCES}
        self.started = int(clock() * 1000)
        self._cache = {}
        self.ws_bids = {}; self.ws_asks = {}; self.ws_at = 0.0
        self.flow = {}       # minute ms -> [buy ETH, sell ETH, {footprint row: ETH}] from Bybit trades
        self.rec = []        # [start ms, last ms] spans during which every Bybit trade was received
        self.spot_delta = {} # minute ms -> (taker buy - taker sell, volume) in ETH from Binance spot klines
        self.spot_error = None
        self.save_error = None
        self.restored = 0
        self.saved = None            # when the last snapshot reached the disk

    def add_column(self, t, books):
        mids = [mid_of(books[k]) for k in ('okx', 'bybit', 'spot') if books.get(k)]
        if not mids:
            return None
        mid = mids[0]
        c0 = int(round(mid / self.m.bin))
        imb = {}
        for k, b in books.items():
            if b:
                lo_p, hi_p = mid * (1 - IMB_BAND), mid * (1 + IMB_BAND)
                imb[k] = (sum(q for p, q in b[0] if p >= lo_p), sum(q for p, q in b[1] if p <= hi_p))
        col = dict(t=t, c0=c0, mid=mid, venues={k: bin_book(b, c0, self.m.bin, self.m.half) for k, b in books.items() if b}, imb=imb)
        self.cols.append(col)
        return col

    def snapshot(self):
        """Everything needed to resume after a restart, as plain built-in types."""
        return dict(
            v=SNAP_VERSION, bin=self.m.bin, saved=int(self.clock() * 1000), started=self.started,
            cols=[dict(t=c['t'], c0=c['c0'], mid=c['mid'], imb=dict(c.get('imb', {})),
                       venues={k: (b.tobytes(), a.tobytes()) for k, (b, a) in c['venues'].items()})
                  for c in list(self.cols)],
            candles=dict(self.candles), spot=dict(self.spot_delta), rec=[list(r) for r in self.rec],
            flow={m: [f[0], f[1], dict(f[2])] for m, f in list(self.flow.items())})

    def restore(self, snap):
        """Load a snapshot, keeping only what is still inside the six-hour window. Returns the columns restored."""
        if not isinstance(snap, dict) or snap.get('v') != SNAP_VERSION or snap.get('bin', BIN) != self.m.bin:
            return 0             # rows of another size cannot be lined up with these
        cut = int(self.clock() * 1000) - KEEP * STEP_MS - 60_000
        n = 2 * self.m.half + 1
        cols = []
        for c in snap.get('cols', ()):
            if c['t'] < cut:
                continue
            venues = {}
            for k, (b, a) in c['venues'].items():
                if k in SOURCES and len(b) == len(a) == 4 * n:
                    bb, aa = array('f'), array('f'); bb.frombytes(b); aa.frombytes(a)
                    venues[k] = (bb, aa)
            if venues:
                cols.append(dict(t=int(c['t']), c0=int(c['c0']), mid=float(c['mid']), venues=venues,
                                 imb={k: tuple(v) for k, v in c.get('imb', {}).items() if k in SOURCES}))
        cols.sort(key=lambda c: c['t'])
        have = {c['t'] for c in self.cols}
        merged = sorted([c for c in cols if c['t'] not in have] + list(self.cols), key=lambda c: c['t'])
        self.cols = deque(merged[-KEEP:], maxlen=KEEP)
        for ts, k in snap.get('candles', {}).items():
            if ts >= cut and ts not in self.candles:
                self.candles[int(ts)] = [float(x) for x in k]
        for ts, d in snap.get('spot', {}).items():
            if ts >= cut and ts not in self.spot_delta:
                self.spot_delta[int(ts)] = (float(d[0]), float(d[1]))
        for ts, f in snap.get('flow', {}).items():
            if ts >= cut and ts not in self.flow:
                self.flow[int(ts)] = [float(f[0]), float(f[1]), {int(r): float(q) for r, q in f[2].items()}]
        self.rec = sorted([list(map(int, r)) for r in snap.get('rec', ()) if r[1] >= cut] + self.rec)
        self._cache.clear()
        return len(cols)

    def save(self, path):
        """Write a gzip snapshot atomically. Skipped when the disk is nearly full."""
        folder = os.path.dirname(path)
        os.makedirs(folder, exist_ok=True)
        if shutil.disk_usage(folder).free < MIN_FREE:
            return False
        data = gzip.compress(pickle.dumps(self.snapshot(), protocol=pickle.HIGHEST_PROTOCOL), compresslevel=1)
        tmp = path + '.tmp'
        with open(tmp, 'wb') as fh:
            fh.write(data); fh.flush(); os.fsync(fh.fileno())
        os.replace(tmp, path)
        return True

    def load(self, path):
        try:
            with open(path, 'rb') as fh:
                raw = gzip.decompress(fh.read())
            return self.restore(_PlainUnpickler(io.BytesIO(raw)).load())
        except FileNotFoundError:
            return 0
        except (OSError, EOFError, ValueError, KeyError, TypeError, IndexError, pickle.UnpicklingError):
            return 0

    async def saver(self, path):
        while True:
            await asyncio.sleep(SAVE_EVERY)
            try:
                done = await asyncio.to_thread(self.save, path)
                self.save_error = None if done else 'disk nearly full'
                if done:
                    self.saved = int(self.clock() * 1000)
            except OSError as ex:
                self.save_error = type(ex).__name__

    def apply_trades(self, msg, new_span=False):
        if not isinstance(msg, dict) or msg.get('topic') != self.m.trade_topic:
            return False
        last = None
        for t in msg.get('data') or ():
            try:
                ts, v, p, side = int(t['T']), float(t['v']), float(t['p']), t['S']
            except (KeyError, TypeError, ValueError):
                continue
            m = ts // 60_000 * 60_000
            f = self.flow.setdefault(m, [0.0, 0.0, {}])
            f[0 if side == 'Buy' else 1] += v
            row = int(round(p / self.m.fp_bin)); f[2][row] = f[2].get(row, 0.0) + v
            last = ts if last is None else max(last, ts)
        if last is not None:
            if new_span or not self.rec:
                self.rec.append([last, last])
            else:
                self.rec[-1][1] = max(self.rec[-1][1], last)
        return last is not None

    def recorded(self, m):
        """True when the whole minute starting at m lies inside one uninterrupted trade recording."""
        return any(a <= m and b >= m + 60_000 for a, b in self.rec)

    def add_spot_klines(self, payload):
        for r in payload if isinstance(payload, list) else ():
            try:
                m, vol, tb = int(r[0]), float(r[5]), float(r[9])
            except (TypeError, ValueError, IndexError):
                continue
            self.spot_delta[m] = (2 * tb - vol, vol)

    def bar_flow(self, m):
        """(buy, sell, poc, source) for the minute m, or None."""
        f = self.flow.get(m)
        if f and self.recorded(m) and f[0] + f[1] > 0:
            poc = max(f[2].items(), key=lambda kv: kv[1])[0] * self.m.fp_bin if f[2] else None
            return f[0], f[1], poc, 'bybit'
        sd = self.spot_delta.get(m)
        if sd and sd[1] > 0:
            return (sd[1] + sd[0]) / 2, (sd[1] - sd[0]) / 2, None, 'spot'
        return None

    def flow_bars(self, start):
        """[minute, buy-sell, volume, source] per minute from start: 'b' Bybit trades (whole minute), 'p' Bybit
        trades for the minute still forming, 's' Binance spot klines where no Bybit recording covers the minute."""
        now = int(self.clock() * 1000)
        cur = now // 60_000 * 60_000
        keys = sorted(k for k in set(self.flow) | set(self.spot_delta) if start <= k <= cur)
        live = bool(self.rec) and self.ws_at and self.clock() - self.ws_at < 15
        out = []
        for m in keys:
            f = self.flow.get(m)
            if f and self.recorded(m):
                out.append([m, round(f[0] - f[1], 3), round(f[0] + f[1], 3), 'b'])
            elif f and m == cur and live and self.rec[-1][0] <= m:
                out.append([m, round(f[0] - f[1], 3), round(f[0] + f[1], 3), 'p'])
            elif m in self.spot_delta:
                d, v = self.spot_delta[m]
                out.append([m, round(d, 3), round(v, 3), 's'])
        return out

    def gaps(self, min_atr=GAP_MIN_ATR):
        """Fair-value gaps on confirmed 1-minute bars, newest first."""
        now = int(self.clock() * 1000)
        ks = sorted(list(self.candles.items()))
        if not ks:
            return []
        price = ks[-1][1][3]
        done = [(t, k) for t, k in ks if t + 60_000 <= now]
        n = len(done); out = []
        if n < 20:
            return out
        tr = [done[0][1][1] - done[0][1][2]] + [
            max(done[i][1][1] - done[i][1][2], abs(done[i][1][1] - done[i - 1][1][3]), abs(done[i][1][2] - done[i - 1][1][3]))
            for i in range(1, n)]
        atr = [None] * n
        atr[13] = sum(tr[:14]) / 14
        for i in range(14, n):
            atr[i] = (atr[i - 1] * 13 + tr[i]) / 14
        for i in range(16, n):
            (ta, a), (tm, mb), (tc, cb) = done[i - 2], done[i - 1], done[i]
            if cb[1] < a[2]:
                kind, lo, hi = 'bear', cb[1], a[2]
            elif cb[2] > a[1]:
                kind, lo, hi = 'bull', a[1], cb[2]
            else:
                continue
            A = atr[i - 1]
            if not A or hi - lo < min_atr * A:
                continue
            size = hi - lo
            vols = [done[j][1][4] for j in range(max(0, i - 21), i - 1)]
            avgv = sum(vols) / len(vols) if vols else 0
            fl = self.bar_flow(tm)
            if fl:
                buy, sell, poc, src = fl
                tot = buy + sell
                net = ((sell - buy) if kind == 'bear' else (buy - sell)) / tot if tot else 0.0
                delta = buy - sell
            else:
                net = delta = poc = src = None
            fill = 0.0; broken = None; retest = None; touched = False
            for j in range(i + 1, n):
                tj, (o, h, l, c, v) = done[j]
                pen = (h - lo) / size if kind == 'bear' else (hi - l) / size
                if pen > 0 and not touched:
                    touched = True
                    rf = self.bar_flow(tj)
                    retest = dict(t=tj, delta=(rf[0] - rf[1]) if rf else None)
                fill = max(fill, min(1.0, max(0.0, pen)))
                if (kind == 'bear' and c > hi) or (kind == 'bull' and c < lo):
                    broken = tj
                    break
            if broken is None and price is not None:   # forming bar counts for fill, not for breaks
                pen = ((ks[-1][1][1] - lo) if kind == 'bear' else (hi - ks[-1][1][2])) / size
                fill = max(fill, min(1.0, max(0.0, pen)))
            dist = (lo - price if price < lo else price - hi if price > hi else 0.0)
            body = abs(mb[3] - mb[0]) / A
            volx = mb[4] / avgv if avgv else None
            score = (30 * min(1, body / 2.5) + 20 * min(1, (volx or 0) / 2) + 25 * min(1, max(0, net or 0) / 0.6)
                     + 15 * min(1, size / A / 1.5) + 10 * (1 - fill))
            out.append(dict(kind=kind, t=tm, formed=tc + 60_000, lo=lo, hi=hi, mid=(lo + hi) / 2, size_atr=size / A,
                            body_atr=body, vol_x=volx, net=net, delta=delta, src=src, poc=poc, fill=fill,
                            status='broken' if broken else 'held' if touched else 'fresh', broken=broken,
                            retest=retest, dist=abs(dist), score=round(score)))
        out.reverse()
        return out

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
        for store in (self.candles, self.flow, self.spot_delta):
            for ts in [k for k in store if k < cut]:
                del store[ts]
        self.rec = [r for r in self.rec if r[1] >= cut]

    def _bucket(self, g, venues):
        n = 2 * self.m.half + 1; c0 = g[-1]['c0']; B = [0.0] * n; A = [0.0] * n; cnt = 0; have = set(); ibB = ibA = 0.0
        for c in g:
            used = False
            for v in venues:
                pair = c['venues'].get(v)
                if pair is None:
                    continue
                used = True; have.add(v)
                _add_shifted(B, pair[0], c['c0'] - c0); _add_shifted(A, pair[1], c['c0'] - c0)
                ib = c.get('imb', {}).get(v)
                if ib:
                    ibB += ib[0]; ibA += ib[1]
            cnt += used
        if not cnt:
            return None
        imb = round((ibB - ibA) / (ibB + ibA), 4) if ibB + ibA > 0 else None
        return c0, [x / cnt for x in B], [x / cnt for x in A], sorted(have), imb

    def resting(self, low, high, max_age=60.0):
        """ETH resting between two prices in the newest column, all venues added: dict(bid, ask, bid_x, ask_x).

        bid_x / ask_x compare the size per price row inside the range with that side's average row in the whole
        column. None when the newest column is older than max_age seconds or the range is off the recorded rows."""
        if not self.cols:
            return None
        col = self.cols[-1]
        if self.clock() * 1000 - col['t'] > max_age * 1000:
            return None
        first = max(0, int(round(low / self.m.bin)) - (col['c0'] - self.m.half))
        last = min(2 * self.m.half, int(round(high / self.m.bin)) - (col['c0'] - self.m.half))
        if first > last:
            return None
        out = {}
        for name, k in (('bid', 0), ('ask', 1)):
            rows = [sum(pair[k][i] for pair in col['venues'].values()) for i in range(2 * self.m.half + 1)]
            filled = [x for x in rows if x > 0]
            inside = sum(rows[first:last + 1])
            out[name] = inside
            out[name + '_x'] = inside / (last - first + 1) / (sum(filled) / len(filled)) if filled else None
        return out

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
            c0, B, A, have, imb = hit[1]
            out.append(dict(t=t, lo=c0 - self.m.half, q=encode(B, A), v=have, ib=imb))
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
        return dict(coin=self.m.coin, bin=self.m.bin, rows=2 * self.m.half + 1, step=step, qk=QK, vmax=vmax, now=now, started=self.started,
                    cols=out, candles=[[k] + v for k, v in cs], gaps=self.gaps(), bars=self.flow_bars(lo_t - 120_000 if since is not None else start - 60_000), flow=dict(spot_minutes=len(self.spot_delta), spot_error=self.spot_error, trade_minutes=len(self.flow), spans=len(self.rec), restored=self.restored, saved=self.saved, save_error=self.save_error),
                    sources={k: dict(name=NAMES[k], ok=self.ok[k], error=self.errors[k]) for k in SOURCES})

    def apply_ws(self, msg):
        """Apply one Bybit public order-book message (snapshot or delta). Returns True when the book changed."""
        if not isinstance(msg, dict) or msg.get('topic') != self.m.book_topic:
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
                    await ws.send_json({'op': 'subscribe', 'args': [self.m.book_topic, self.m.trade_topic]})
                    first = True
                    async for m in ws:
                        if m.type.name != 'TEXT':
                            break
                        try:
                            msg = m.json()
                            if self.apply_trades(msg, new_span=first):
                                first = False
                            else:
                                self.apply_ws(msg)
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
        book = parse(venue, data, self.m.okx_ct)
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
                async with session.get(self.m.candles.format(n=300)) as r:
                    self.add_candles(await r.json(content_type=None))
            except Exception:
                pass
            while True:
                now = self.clock()
                t = int(now * 1000) // STEP_MS * STEP_MS + STEP_MS
                await asyncio.sleep(max(0.0, t / 1000 - now))
                res = await asyncio.gather(*(self.fetch(session, v, u) for v, u in self.m.sources.items()))
                self.add_column(t, {v: b for v, b in res if b})
                try:
                    async with session.get(self.m.candles.format(n=3 if len(self.candles) >= 250 else 300)) as r:
                        self.add_candles(await r.json(content_type=None))
                except Exception:
                    pass
                try:
                    if len(self.spot_delta) < 300 or t % 30_000 == 0:   # backfill until it succeeds, then top up
                        async with session.get(self.m.spot_klines.format(n=400 if len(self.spot_delta) < 300 else 3)) as r:
                            self.spot_error = None if r.status == 200 else f'HTTP {r.status}'
                            self.add_spot_klines(await r.json(content_type=None))
                except Exception as ex:
                    self.spot_error = type(ex).__name__
