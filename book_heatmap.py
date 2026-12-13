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
OKX_WS = 'wss://ws.okx.com/ws/v5/public'                       # liquidation-orders channel (all swaps, filtered here)
BINANCE_LIQ_WS = 'wss://fstream.binance.com/ws/{}@forceOrder'   # may be closed to some server regions
LIQ_VENUES = {'bybit': '바이비트', 'okx': 'OKX', 'binance': '바이낸스'}
OI_HISTORY = 'https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-history?instId=ETH-USDT-SWAP&period=15m&limit=100'
OI_CANDLES = 'https://www.okx.com/api/v5/market/candles?instId=ETH-USDT-SWAP&bar=15m&limit=100'
OI_NOW = 'https://www.okx.com/api/v5/public/open-interest?instType=SWAP&instId=ETH-USDT-SWAP'
OI_KEEP_MS = 72 * 3_600_000     # open-interest minutes kept for the estimated liquidation map
LEVERAGES = (10, 25, 50, 100)   # assumed, in equal shares: nobody outside the exchange knows the real mix
MMR = 0.005                     # maintenance margin kept back before a position is liquidated
LIQ_REACH = 0.12                # estimated levels are reported within +-12% of the price
TAPE_MS = 10_000                # taker volume is kept per 10 seconds for the absorption check
ABSORB_WINDOW = 3               # tape buckets (30 s) of taker flow that must fail to move the wall
ABSORB_X = 3.0                  # taker volume against the wall, in multiples of a normal 30 s of one-sided flow
ABSORB_WALL_X = 4.0             # a wall is a row holding at least this many average rows (as on the page)
ABSORB_SHARE = 0.1              # taker volume must be at least this share of the wall
FOOT_SENT_MS = 180 * 60_000     # the footprint (buy and sell volume per price in each minute) is sent for three hours
IMB_RATIO = 3.0                 # taker buys at a price against taker sells one row lower (and the reverse)
IMB_STACK = 2                   # rows in a row (3 until 2026-12-13: too few levels) that must be imbalanced within one minute to make a level
IMB_SHOWN = 12                  # unbroken imbalance levels reported
PROFILE_MS = 24 * 3_600_000     # the volume profile (POC / HVN) covers the last 24 hours of Bybit trades
HVN_X = 1.5                     # a high-volume node holds at least this many average profile rows
HVN_SPAN = 3                    # and is the largest row within this many rows on each side
ABSORB_STOP = 0.0005            # the stop sits this share of price (at least two rows) beyond the wall
ABSORB_RULE = 2                 # trades scored under an older rule are dropped on restore (rule 1: 2R, no delta check)
ABSORB_R_WITH = 3.0             # target in stop distances for an absorption in the direction of the 15-minute Swing trend
ABSORB_R_AGAINST = 1.0          # and against it (or with no trend yet): take the quick move only
ABSORB_R_ALT = 2.0              # with-trend trades are also scored with this nearer target, for comparison only
ABSORB_HOLD_WITH = 60 * 60_000  # a trade still open after this is closed at the price of that moment
ABSORB_HOLD_AGAINST = 30 * 60_000
DELTA_CONFIRM = 0.15            # the next 1-minute bar's taker delta must be this share of its volume in the trade's direction
ABSORB_FEE = 0.064              # % round trip, taker both sides
ABSORB_TRADES = 3000            # scored absorptions kept (they outlive the six-hour chart window)
ABSORB_AFTER_MS = 300_000       # an absorption is scored on the price five minutes later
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
        self.symbol, self.swap = symbol, swap
        self.binance_liq = BINANCE_LIQ_WS.format(symbol.lower())
        self.ticker_topic, self.liq_topic = 'tickers.' + symbol, 'allLiquidation.' + symbol
        self.oi_history, self.oi_candles, self.oi_now = (u.replace('ETH-USDT-SWAP', swap) for u in (OI_HISTORY, OI_CANDLES, OI_NOW))
        self.big_usd = 100_000 if coin == 'BTC' else 40_000   # smallest one-second taker burst kept as a 'big trade'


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
        self.foot = {}       # minute ms -> {footprint row: [taker buy, taker sell]} from Bybit trades
        self.tape = {}       # 10-second bucket ms -> [taker buy, taker sell, high, low] from Bybit trades
        self.bursts = {}     # (second, side) -> [quantity, quantity * price]: taker volume of one side within one second
        self.liqs = deque(maxlen=5000)    # [ms, price, quantity, side]: side 1 = a long was liquidated, -1 = a short
        self.liq_ok = {k: None for k in LIQ_VENUES}      # ms when each liquidation feed last connected or sent data
        self.liq_error = {k: None for k in LIQ_VENUES}
        self.liq_live = {k: False for k in LIQ_VENUES}   # the feed is connected right now
        self.oi = {'bybit': {}, 'okx': {}}   # venue -> minute ms -> [open interest in coins, price, high, low]
        self.oi_now = {}     # venue -> (open interest in coins, clock seconds when it was read)
        self.oi_error = None
        self.absorbs = deque(maxlen=300)  # dict(t, price, side, vol, wall, x, mid, level, stop, target)
        self.trades = deque(maxlen=ABSORB_TRADES)   # dict(t, side, entry, stop, target, level, status, exit, pnl, checked)
        self.place_at = None              # optional callable(price, t) -> name of an SMC place there, set by the site
        self.ivwall = None                # today's IV Wall levels, set by the site (iv_wall.DailyWalls)
        self.trend_at = None              # optional callable() -> 15-minute Swing trend (1, -1 or 0), set by the site
        self.alert_log = deque(maxlen=20) # what the site's Telegram alert loop did with the absorptions (for checking)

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
        self.note_oi(t, mid)
        self.detect_absorption()
        self.settle_trades(t, mid)
        return col

    def snapshot(self):
        """Everything needed to resume after a restart, as plain built-in types."""
        return dict(
            v=SNAP_VERSION, bin=self.m.bin, saved=int(self.clock() * 1000), started=self.started,
            cols=[dict(t=c['t'], c0=c['c0'], mid=c['mid'], imb=dict(c.get('imb', {})),
                       venues={k: (b.tobytes(), a.tobytes()) for k, (b, a) in c['venues'].items()})
                  for c in list(self.cols)],
            candles=dict(self.candles), spot=dict(self.spot_delta), rec=[list(r) for r in self.rec],
            flow={m: [f[0], f[1], dict(f[2])] for m, f in list(self.flow.items())},
            tape={k: list(v) for k, v in list(self.tape.items())},
            foot={m: {r: list(v) for r, v in rows.items()} for m, rows in list(self.foot.items())},
            bursts=[[k[0], k[1], v[0], v[1]] for k, v in list(self.bursts.items()) if v[1] >= self.m.big_usd],
            liqs=[list(x) for x in list(self.liqs)], absorbs=[dict(x) for x in list(self.absorbs)],
            oi={venue: {m: list(v) for m, v in list(rows.items())} for venue, rows in self.oi.items()},
            trades=[dict(x) for x in list(self.trades)])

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
        for ts, v in snap.get('tape', {}).items():
            if ts >= cut and ts not in self.tape:
                self.tape[int(ts)] = [float(x) for x in v]
        for ts, rows in snap.get('foot', {}).items():
            if ts >= int(self.clock() * 1000) - PROFILE_MS and ts not in self.foot:
                self.foot[int(ts)] = {int(r): [float(v[0]), float(v[1])] for r, v in rows.items()}
        for sec, side, q, pv in snap.get('bursts', ()):
            if sec * 1000 >= cut:
                self.bursts.setdefault((int(sec), int(side)), [float(q), float(pv)])
        seen = {tuple(x) for x in self.liqs}
        old = [[int(x[0]), float(x[1]), float(x[2]), int(x[3]), str(x[4]) if len(x) > 4 else 'bybit']
               for x in snap.get('liqs', ()) if x[0] >= cut]
        self.liqs = deque(sorted([x for x in old if tuple(x) not in seen] + list(self.liqs)), maxlen=5000)
        have = {x['t'] for x in self.absorbs}
        self.absorbs = deque(sorted([dict(x) for x in snap.get('absorbs', ()) if x['t'] >= cut and x['t'] not in have]
                                    + list(self.absorbs), key=lambda x: x['t']), maxlen=300)
        mine = {(x['t'], x['side']) for x in self.trades}
        self.trades = deque(sorted([dict(x) for x in snap.get('trades', ())
                                    if x.get('rule') == ABSORB_RULE and (x['t'], x['side']) not in mine]
                                   + list(self.trades), key=lambda x: x['t']), maxlen=ABSORB_TRADES)
        oi_cut = int(self.clock() * 1000) - OI_KEEP_MS
        for venue, rows in snap.get('oi', {}).items():
            if venue in self.oi:
                for m, v in rows.items():
                    if m >= oi_cut and m not in self.oi[venue]:
                        self.oi[venue][int(m)] = [float(x) for x in v]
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
            buy = side == 'Buy'
            self.foot.setdefault(m, {}).setdefault(row, [0.0, 0.0])[0 if buy else 1] += v
            tape = self.tape.setdefault(ts // TAPE_MS * TAPE_MS, [0.0, 0.0, p, p])
            tape[0 if buy else 1] += v; tape[2] = max(tape[2], p); tape[3] = min(tape[3], p)
            burst = self.bursts.setdefault((ts // 1000, 1 if buy else -1), [0.0, 0.0])
            burst[0] += v; burst[1] += v * p
            last = ts if last is None else max(last, ts)
        if last is not None:
            if new_span or not self.rec:
                self.rec.append([last, last])
            else:
                self.rec[-1][1] = max(self.rec[-1][1], last)
        return last is not None

    def apply_liquidations(self, msg):
        """Bybit allLiquidation: S = 'Buy' means a long position was liquidated, 'Sell' a short one."""
        if not isinstance(msg, dict) or msg.get('topic') != self.m.liq_topic:
            return False
        for row in msg.get('data') or ():
            try:
                ts, q, p, side = int(row['T']), float(row['v']), float(row['p']), row['S']
            except (KeyError, TypeError, ValueError):
                continue
            if q > 0 and p > 0 and side in ('Buy', 'Sell'):
                self.liqs.append([ts, p, q, 1 if side == 'Buy' else -1, 'bybit'])
        self.liq_ok['bybit'] = int(self.clock() * 1000)
        return True

    def apply_okx_liquidations(self, msg):
        """OKX liquidation-orders: every swap arrives on one channel; posSide says which position was liquidated
        (in net mode the order side does: a sell closes a long). Size is in contracts, price is the bankruptcy price."""
        if not isinstance(msg, dict) or (msg.get('arg') or {}).get('channel') != 'liquidation-orders':
            return False
        self.liq_ok['okx'] = int(self.clock() * 1000)
        for item in msg.get('data') or ():
            if not isinstance(item, dict) or item.get('instId') != self.m.swap:
                continue
            for d in item.get('details') or ():
                try:
                    ts, q, p = int(d['ts']), float(d['sz']) * self.m.okx_ct, float(d['bkPx'])
                except (KeyError, TypeError, ValueError):
                    continue
                side = {'long': 1, 'short': -1}.get(d.get('posSide')) or {'sell': 1, 'buy': -1}.get(d.get('side'))
                if q > 0 and p > 0 and side:
                    self.liqs.append([ts, p, q, side, 'okx'])
        return True

    def apply_binance_liquidations(self, msg):
        """Binance forceOrder: a SELL order closes a liquidated long."""
        if not isinstance(msg, dict) or msg.get('e') != 'forceOrder':
            return False
        self.liq_ok['binance'] = int(self.clock() * 1000)
        o = msg.get('o') or {}
        try:
            ts, q, p = int(o['T']), float(o['q']), float(o.get('ap') or 0) or float(o['p'])
        except (KeyError, TypeError, ValueError):
            return True
        side = {'SELL': 1, 'BUY': -1}.get(o.get('S'))
        if o.get('s') == self.m.symbol and q > 0 and p > 0 and side:
            self.liqs.append([ts, p, q, side, 'binance'])
        return True

    async def liq_ws(self, session, venue, url, subscribe, apply):
        """One extra liquidation feed. A feed that cannot be reached is retried every 20 seconds and never stops the page."""
        while True:
            try:
                async with session.ws_connect(url, heartbeat=20) as ws:
                    if subscribe:
                        await ws.send_json(subscribe)
                    self.liq_ok[venue] = int(self.clock() * 1000); self.liq_error[venue] = None
                    self.liq_live[venue] = True
                    async for m in ws:
                        if m.type.name != 'TEXT':
                            break
                        try:
                            apply(m.json())
                        except ValueError:
                            continue
                    self.liq_error[venue] = '연결 끊김'
            except asyncio.CancelledError:
                raise
            except Exception as ex:
                self.liq_error[venue] = type(ex).__name__
            self.liq_live[venue] = False
            await asyncio.sleep(20)

    def apply_ticker(self, msg):
        if not isinstance(msg, dict) or msg.get('topic') != self.m.ticker_topic:
            return False
        try:
            oi = float((msg.get('data') or {}).get('openInterest'))
        except (TypeError, ValueError):
            return True                       # a delta without open interest
        if oi > 0 and math.isfinite(oi):
            self.oi_now['bybit'] = (oi, self.clock())
        return True

    def add_okx_oi(self, payload):
        try:
            row = payload['data'][0] if str(payload.get('code')) == '0' else None
            oi = float(row['oiCcy'])
        except (AttributeError, KeyError, IndexError, TypeError, ValueError):
            return False
        if oi > 0 and math.isfinite(oi):
            self.oi_now['okx'] = (oi, self.clock())
            return True
        return False

    def add_oi_history(self, history, candles):
        """Backfill OKX open interest (15-minute points) with the candle that ends at each point. Returns the points added."""
        try:
            bars = {int(r[0]): (float(r[4]), float(r[2]), float(r[3])) for r in candles['data']}
            points = [(int(r[0]), float(r[2])) for r in history['data']]
        except (AttributeError, KeyError, IndexError, TypeError, ValueError):
            return 0
        rows = self.oi['okx']
        first_live = min(rows) if rows else None
        added = 0
        for ts, oi in points:
            bar = bars.get(ts - 900_000)
            key = ts - 60_000
            if bar and oi > 0 and key not in rows and (first_live is None or key < first_live):
                rows[key] = [oi, bar[0], bar[1], bar[2]]; added += 1
        return added

    def note_oi(self, t, price, max_age=90.0):
        """Stamp the newest open interest of each venue on the minute of t, with the price range seen in that minute."""
        m = t // 60_000 * 60_000
        for venue, (oi, at) in list(self.oi_now.items()):
            if self.clock() - at > max_age:
                continue
            row = self.oi[venue].setdefault(m, [oi, price, price, price])
            row[0], row[1], row[2], row[3] = oi, price, max(row[2], price), min(row[3], price)
        cut = t - OI_KEEP_MS
        for rows in self.oi.values():
            for k in [k for k in rows if k < cut]:
                del rows[k]

    def liq_map(self):
        """Estimated liquidation levels: every rise in open interest is taken as new longs and new shorts opened at
        that minute's price, spread equally over LEVERAGES. A level is dropped once price has traded through it,
        and everything opened earlier shrinks when open interest falls later. An estimate, not exchange data."""
        price = self.cols[-1]['mid'] if self.cols else None
        if price is None:
            return None
        acc = {}; first = None
        for rows in self.oi.values():
            ms = sorted(rows)
            if len(ms) < 2:
                continue
            first = ms[0] if first is None else min(first, ms[0])
            lo_after = hi_after = None; keep = 1.0
            for i in range(len(ms) - 1, 0, -1):
                oi, p, hi, lo = rows[ms[i]]
                prev = rows[ms[i - 1]][0]
                if oi > prev:
                    usd = (oi - prev) * p * keep / len(LEVERAGES)
                    for lev in LEVERAGES:
                        down, up = p * (1 - 1 / lev + MMR), p * (1 + 1 / lev - MMR)
                        if lo_after is None or down < lo_after:
                            acc.setdefault(int(round(down / self.m.bin)), [0.0, 0.0])[0] += usd
                        if hi_after is None or up > hi_after:
                            acc.setdefault(int(round(up / self.m.bin)), [0.0, 0.0])[1] += usd
                elif prev > 0:
                    keep *= oi / prev
                lo_after = lo if lo_after is None else min(lo, lo_after)
                hi_after = hi if hi_after is None else max(hi, hi_after)
        if first is None:
            return None
        rows = [[r * self.m.bin, round(v[0]), round(v[1])] for r, v in sorted(acc.items())
                if abs(r * self.m.bin / price - 1) <= LIQ_REACH and (v[0] >= 1 or v[1] >= 1)]
        return dict(rows=rows, since=first, venues=[k for k, v in self.oi.items() if len(v) >= 2])

    def profile(self, start, until=None):
        """Volume profile of the Bybit trades since start: rows [price, volume, buy - sell] and the high-volume nodes
        (largest first; the first one is the point of control)."""
        acc = {}
        for m, rows in list(self.foot.items()):
            if m + 60_000 > start and (until is None or m + 60_000 <= until):
                for r, (b, s) in rows.items():
                    a = acc.setdefault(r, [0.0, 0.0]); a[0] += b + s; a[1] += b - s
        if not acc:
            return dict(rows=[], hvn=[])
        mean = sum(v[0] for v in acc.values()) / len(acc)
        vol = lambda r: acc.get(r, (0.0,))[0]
        peaks = [r for r, v in acc.items() if v[0] >= HVN_X * mean
                 and all(v[0] > vol(r + d) or (v[0] == vol(r + d) and d > 0) for d in range(-HVN_SPAN, HVN_SPAN + 1) if d)]
        peaks.sort(key=lambda r: -acc[r][0])
        return dict(rows=[[r * self.m.fp_bin, round(v[0], 3), round(v[1], 3)] for r, v in sorted(acc.items())],
                    hvn=[r * self.m.fp_bin for r in peaks[:4]])

    def imbalance_levels(self):
        """Stacked imbalances: within one minute, IMB_STACK or more neighbouring price rows where taker buys were
        IMB_RATIO times the taker sells one row lower (support, side 1) or the reverse (resistance, side -1).
        A level is dropped once a later 1-minute bar closes through it. Newest first."""
        now = int(self.clock() * 1000)
        closes = sorted((t, k[3]) for t, k in list(self.candles.items()) if t + 60_000 <= now)
        out = []
        first = now - KEEP * STEP_MS                     # breaks are checked on the 1-minute bars, kept six hours
        for m in sorted(self.foot):
            rows = self.foot[m]
            if m < first:
                continue
            if m + 60_000 > now or not self.recorded(m) or len(rows) < IMB_STACK:
                continue
            floor = sum(b + s for b, s in rows.values()) / len(rows) / 2     # ignore rows with next to no volume
            for side in (1, -1):
                hot = sorted(r for r, (b, s) in rows.items()
                             if (b if side == 1 else s) >= floor
                             and (b if side == 1 else s) >= IMB_RATIO * rows.get(r - side, (0.0, 0.0))[1 if side == 1 else 0])
                run = []
                for r in hot + [None]:
                    if run and r is not None and r == run[-1] + 1:
                        run.append(r); continue
                    if len(run) >= IMB_STACK:
                        lo, hi = (run[0] - .5) * self.m.fp_bin, (run[-1] + .5) * self.m.fp_bin
                        if not any(t > m and (c < lo if side == 1 else c > hi) for t, c in closes):
                            out.append(dict(t=m, lo=lo, hi=hi, side=side, rows=len(run)))
                    run = [r] if r is not None else []
        return out[::-1][:IMB_SHOWN]

    def big_trades(self, start, limit=200):
        """[ms, average price, USD, side] for the largest one-second taker bursts since start."""
        found = [(v[1], k) for k, v in list(self.bursts.items()) if v[1] >= self.m.big_usd and k[0] * 1000 >= start]
        found.sort(reverse=True)
        return sorted([k[0] * 1000, round(self.bursts[k][1] / self.bursts[k][0], 2), round(usd), k[1]] for usd, k in found[:limit])

    def _side_rows(self, col, k):
        return [sum(pair[k][i] for pair in col['venues'].values()) for i in range(2 * self.m.half + 1)]

    def detect_absorption(self):
        """Called after a column is added. Taker volume far above normal ran into a wall for 30 seconds, price did not
        get through and the wall is still there: recorded as an absorption (side -1 = a sell wall absorbed buying)."""
        if len(self.cols) < ABSORB_WINDOW + 1:
            return None
        col, before = self.cols[-1], self.cols[-1 - ABSORB_WINDOW]
        t = col['t']
        if t - before['t'] != ABSORB_WINDOW * STEP_MS:
            return None
        window = [self.tape.get(t - k * TAPE_MS) for k in range(1, ABSORB_WINDOW + 1)]
        window = [w for w in window if w]
        base_keys = [k for k in self.tape if t - 1_800_000 <= k < t - ABSORB_WINDOW * TAPE_MS]
        if not window or len(base_keys) < 60:
            return None
        normal = sum(self.tape[k][0] + self.tape[k][1] for k in base_keys) / 2 / 180 * ABSORB_WINDOW   # one side, 30 s
        buy, sell = sum(w[0] for w in window), sum(w[1] for w in window)
        hi, lo = max(w[2] for w in window), min(w[3] for w in window)
        found = None
        for side, taker, other, edge, k in ((-1, buy, sell, hi, 1), (1, sell, buy, lo, 0)):
            if normal <= 0 or taker < ABSORB_X * normal or taker < 1.5 * other:
                continue
            rows = self._side_rows(before, k)
            filled = [x for x in rows if x > 0]
            if not filled:
                continue
            avg = sum(filled) / len(filled)
            at = int(round(edge / self.m.bin)) - (before['c0'] - self.m.half)
            near = [i for i in (range(at, at + 3) if side == -1 else range(at - 2, at + 1)) if 0 <= i < len(rows)]
            if not near:
                continue
            i = max(near, key=lambda j: rows[j])
            wall = rows[i]
            wall_row = i + before['c0'] - self.m.half
            wall_price = wall_row * self.m.bin
            if wall < ABSORB_WALL_X * avg or taker < ABSORB_SHARE * wall:
                continue
            now_rows = self._side_rows(col, k)
            j = wall_row - (col['c0'] - self.m.half)
            left = max((now_rows[x] for x in (j - 1, j, j + 1) if 0 <= x < len(now_rows)), default=0.0)
            through = (edge > wall_price + self.m.bin or col['mid'] > wall_price) if side == -1 else \
                      (edge < wall_price - self.m.bin or col['mid'] < wall_price)
            if left < 0.5 * wall or through:
                continue
            last = next((a for a in reversed(self.absorbs) if a['side'] == side), None)
            if last and t - last['t'] <= 120_000 and abs(last['price'] - wall_price) <= 2 * self.m.bin:
                last['vol'] = max(last['vol'], taker); last['x'] = max(last['x'], taker / normal)
                continue
            # Volume node and imbalance level first, a Swing OB only when neither is there.
            level = self.level_at(wall_price, t, side) or (self.place_at(wall_price, t) if self.place_at else None)
            gap = max(2 * self.m.bin, wall_price * ABSORB_STOP)
            stop = wall_price - side * gap                      # beyond the wall that absorbed the flow
            trend = self.trend_at() if self.trend_at else None
            with_trend = trend == side
            found = dict(t=t, price=wall_price, side=side, vol=taker, wall=wall, x=taker / normal, mid=col['mid'],
                         level=level, stop=stop, trend=trend, with_trend=with_trend)
            self.absorbs.append(found)
            # Entry waits for the next whole 1-minute bar: its taker delta decides whether the trade is taken.
            bar = (t // 60_000 + (t % 60_000 != 0)) * 60_000
            self.trades.append(dict(rule=ABSORB_RULE, t=t, side=side, stop=stop, level=level, with_trend=with_trend,
                                    trend=trend, bar=bar, status='wait', entry=None, target=None, confirmed=None,
                                    delta=None, entered=None, exit=None, pnl=None, checked=t))
        return found

    def level_at(self, price, t, side=0):
        """'IV Wall' when the wall sits between the current IV Wall's 68% and 95% lines on the fading side (short at the upper wall, long at the
        lower one); else 'HVN' or '쏠림 가격' when the price sits on a high-volume node or on an imbalance level that formed before t."""
        tol = max(2 * self.m.bin, price * 0.0005)
        w = self.ivwall
        if w and w['day'] <= t < w['until'] and ((side == -1 and w['upper68'] - tol <= price <= w['upper95'] + tol)
                                                 or (side == 1 and w['lower95'] - tol <= price <= w['lower68'] + tol)):
            return 'IV Wall'
        # The whole profile counts, the absorption's own volume included (the owner asked for this on 2026-12-13).
        if any(abs(h - price) <= tol for h in self.profile(t - PROFILE_MS)['hvn']):
            return 'HVN'
        if any(g['t'] < t and g['lo'] - tol <= price <= g['hi'] + tol for g in self.imbalance_levels()):
            return '쏠림 가격'
        return None

    def _stop_hit(self, tr, start, end):
        for k in range(start, end, TAPE_MS):
            tape = self.tape.get(k)
            if tape and ((tape[3] <= tr['stop']) if tr['side'] == 1 else (tape[2] >= tr['stop'])):
                return True
        return False

    def settle_trades(self, t, price):
        """Waiting absorptions: once the next 1-minute bar is over, its taker delta confirms the trade (entry at the
        price of that moment) or not. Unconfirmed ones are still scored from the same moment, for comparison only.
        A stop reached while waiting cancels the trade. Open trades are scored on the Bybit trade range of every
        10 seconds; a stop and a target inside the same 10 seconds count as the stop."""
        for tr in self.trades:
            if tr['status'] == 'wait':
                if self._stop_hit(tr, tr['checked'], min(t, tr['bar'] + 60_000)):
                    tr['status'] = 'cancel'; tr['checked'] = t; continue
                tr['checked'] = min(t, tr['bar'] + 60_000)
                if t < tr['bar'] + 60_000:
                    continue
                f = self.flow.get(tr['bar'])
                if not f or not self.recorded(tr['bar']) or f[0] + f[1] <= 0 or tr['side'] * (price - tr['stop']) <= 0:
                    tr['status'] = 'cancel'; continue
                tr['delta'] = round((f[0] - f[1]) / (f[0] + f[1]), 3)
                tr['confirmed'] = tr['side'] * tr['delta'] >= DELTA_CONFIRM
                r = ABSORB_R_WITH if tr['with_trend'] else ABSORB_R_AGAINST
                tr.update(status='open', entry=price, entered=t, checked=t,
                          target=price + tr['side'] * r * abs(price - tr['stop']))
                if tr['with_trend']:
                    tr.update(alt_target=price + tr['side'] * ABSORB_R_ALT * abs(price - tr['stop']), alt_status=None, alt_pnl=None)
                continue
            if tr['status'] != 'open':
                continue
            hold = ABSORB_HOLD_WITH if tr['with_trend'] else ABSORB_HOLD_AGAINST
            done = None
            for k in range(tr['checked'], t, TAPE_MS):
                tape = self.tape.get(k)
                if tape:
                    hi, lo = tape[2], tape[3]
                    if (lo <= tr['stop']) if tr['side'] == 1 else (hi >= tr['stop']):
                        done = ('stop', tr['stop'])
                    elif (hi >= tr['target']) if tr['side'] == 1 else (lo <= tr['target']):
                        done = ('target', tr['target'])
                    if tr.get('alt_target') is not None and tr.get('alt_status') is None and done is None \
                            and ((hi >= tr['alt_target']) if tr['side'] == 1 else (lo <= tr['alt_target'])):
                        self._alt(tr, 'target', tr['alt_target'])
                if done is None and k + TAPE_MS - tr['entered'] >= hold:
                    done = ('time', price)
                if done:
                    break
            tr['checked'] = t
            if done:
                tr['status'], tr['exit'] = done
                tr['pnl'] = round((done[1] - tr['entry']) / tr['entry'] * 100 * tr['side'] - ABSORB_FEE, 4)
                if tr.get('alt_target') is not None and tr.get('alt_status') is None:
                    self._alt(tr, 'target' if done[0] == 'target' else done[0], tr['alt_target'] if done[0] == 'target' else done[1])

    @staticmethod
    def _alt(tr, status, price):
        tr['alt_status'] = status
        tr['alt_pnl'] = round((price - tr['entry']) / tr['entry'] * 100 * tr['side'] - ABSORB_FEE, 4)

    def trade_stats(self):
        """Results of the confirmed absorption trades, split by trend and by place, and of the unconfirmed ones."""
        def board(rows):
            done = [x for x in rows if x['pnl'] is not None]
            n = len(done)
            return dict(n=n, open=sum(x['status'] == 'open' for x in rows), target=sum(x['status'] == 'target' for x in done),
                        stop=sum(x['status'] == 'stop' for x in done), time=sum(x['status'] == 'time' for x in done),
                        win=sum(x['pnl'] > 0 for x in done), sum=round(sum(x['pnl'] for x in done), 3),
                        mean=round(sum(x['pnl'] for x in done) / n, 4) if n else None)
        every = list(self.trades)
        rows = [x for x in every if x['confirmed']]
        kind = lambda x: 'SMC' if x['level'] and x['level'] not in ('HVN', '쏠림 가격', 'IV Wall') else x['level']
        out = dict(all=board(rows), with_trend=board([x for x in rows if x['with_trend']]),
                   against=board([x for x in rows if not x['with_trend']]),
                   alt=dict(r=ABSORB_R_ALT,
                            now=board([x for x in rows if x['with_trend'] and x.get('alt_status') and x['pnl'] is not None]),
                            alt=board([dict(x, pnl=x['alt_pnl'], status=x['alt_status'])
                                       for x in rows if x['with_trend'] and x.get('alt_status') and x['pnl'] is not None])),
                   level=board([x for x in rows if x['level']]), plain=board([x for x in rows if not x['level']]),
                   kinds={k: board([x for x in rows if kind(x) == k]) for k in ('IV Wall', 'HVN', '쏠림 가격', 'SMC')},
                   unconfirmed=board([x for x in every if x['confirmed'] is False]),
                   waiting=sum(x['status'] == 'wait' for x in every), cancelled=sum(x['status'] == 'cancel' for x in every),
                   since=every[0]['t'] if every else None, fee=ABSORB_FEE, r_with=ABSORB_R_WITH, r_against=ABSORB_R_AGAINST,
                   hold_with=ABSORB_HOLD_WITH // 60_000, hold_against=ABSORB_HOLD_AGAINST // 60_000,
                   delta=int(DELTA_CONFIRM * 100))
        out['recent'] = [dict(t=x['t'], side=x['side'], level=x['level'], status=x['status'], pnl=x['pnl'], entry=x['entry'],
                              confirmed=x['confirmed'], with_trend=x['with_trend']) for x in every[-12:]][::-1]
        return out

    def absorptions(self, start):
        """Absorptions since start, each with `ret`: the move five minutes later in the expected direction (%, None while open)."""
        now = int(self.clock() * 1000)
        trades = {(x['t'], x['side']): x for x in list(self.trades)}
        out = []
        for a in list(self.absorbs):
            if a['t'] < start:
                continue
            ret = None
            bar = self.candles.get((a['t'] + ABSORB_AFTER_MS) // 60_000 * 60_000)
            if bar and a['t'] + ABSORB_AFTER_MS <= now:
                ret = round((bar[0] - a['mid']) / a['mid'] * 100 * a['side'], 3)
            tr = trades.get((a['t'], a['side']), {})
            out.append(dict(t=a['t'], price=a['price'], side=a['side'], vol=round(a['vol'], 3), wall=round(a['wall'], 3),
                            x=round(a['x'], 1), ret=ret, level=a.get('level'), stop=a.get('stop'), mid=a['mid'],
                            with_trend=a.get('with_trend'), status=tr.get('status'), confirmed=tr.get('confirmed'), delta=tr.get('delta'),
                            entry=tr.get('entry'), target=tr.get('target'), entered=tr.get('entered')))
        return out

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
        for store in (self.candles, self.flow, self.spot_delta, self.tape):
            for ts in [k for k in store if k < cut]:
                del store[ts]
        for ts in [k for k in self.foot if k < int(self.clock() * 1000) - PROFILE_MS]:
            del self.foot[ts]
        for key in [k for k in self.bursts if k[0] * 1000 < cut or (k[0] * 1000 < cut + KEEP * STEP_MS - 120_000 and self.bursts[k][1] < self.m.big_usd)]:
            del self.bursts[key]             # small bursts are dropped after two minutes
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
        absorbs = self.absorptions(start)
        foot_from = max(lo_t - 120_000 if since is not None else start - 60_000, now - FOOT_SENT_MS)
        foot = [[m, [[r, round(b, 3), round(a, 3)] for r, (b, a) in sorted(rows.items())]]
                for m, rows in sorted(self.foot.items()) if m >= foot_from]
        scored = [a['ret'] for a in self.absorptions(0) if a['ret'] is not None]
        extra = dict(trades=self.big_trades(start), liqs=sorted(x for x in list(self.liqs) if x[0] >= start), absorbs=absorbs,
                     liq_sources={k: dict(name=LIQ_VENUES[k], ok=self.liq_ok[k], error=self.liq_error[k],
                                          live=bool(self.ws_at and self.clock() - self.ws_at < 15) if k == 'bybit' else self.liq_live[k])
                                  for k in LIQ_VENUES},
                     absorb_score=dict(n=len(scored), win=sum(r > 0 for r in scored), minutes=ABSORB_AFTER_MS // 60_000),
                     liqmap=self.liq_map(), oi_error=self.oi_error, profile=dict(self.profile(now - PROFILE_MS), hours=PROFILE_MS // 3_600_000,
                                  since=min(self.foot) if self.foot else None), imbalances=self.imbalance_levels(),
                     foot=foot, imb_ratio=IMB_RATIO, absorb_stats=self.trade_stats(), alert_log=list(self.alert_log), ivwall=self.ivwall)
        return dict(extra, coin=self.m.coin, bin=self.m.bin, rows=2 * self.m.half + 1, step=step, qk=QK, vmax=vmax, now=now, started=self.started,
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
                    await ws.send_json({'op': 'subscribe', 'args': [self.m.book_topic, self.m.trade_topic,
                                                                    self.m.ticker_topic, self.m.liq_topic]})
                    first = True
                    async for m in ws:
                        if m.type.name != 'TEXT':
                            break
                        try:
                            msg = m.json()
                            if self.apply_trades(msg, new_span=first):
                                first = False
                            elif not self.apply_ws(msg) and not self.apply_ticker(msg):
                                self.apply_liquidations(msg)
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
            tasks = [asyncio.create_task(self.bybit_ws(session)),
                     asyncio.create_task(self.liq_ws(session, 'okx', OKX_WS, {'op': 'subscribe', 'args': [
                         {'channel': 'liquidation-orders', 'instType': 'SWAP'}]}, self.apply_okx_liquidations)),
                     asyncio.create_task(self.liq_ws(session, 'binance', self.m.binance_liq, None, self.apply_binance_liquidations))]
            try:
                await self._run(session)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    async def _run(self, session):
            try:
                async with session.get(self.m.candles.format(n=300)) as r:
                    self.add_candles(await r.json(content_type=None))
            except Exception:
                pass
            backfilled = False
            while True:
                now = self.clock()
                t = int(now * 1000) // STEP_MS * STEP_MS + STEP_MS
                try:
                    if not backfilled:
                        async with session.get(self.m.oi_history) as r1, session.get(self.m.oi_candles) as r2:
                            self.add_oi_history(await r1.json(content_type=None), await r2.json(content_type=None))
                            backfilled = True
                    if t % 30_000 == 0 or 'okx' not in self.oi_now:
                        async with session.get(self.m.oi_now) as r:
                            self.oi_error = None if self.add_okx_oi(await r.json(content_type=None)) else '형식 오류'
                except Exception as ex:
                    self.oi_error = type(ex).__name__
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
