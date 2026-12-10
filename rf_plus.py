"""RF plus ("RF 강화"): frozen LightGBM signal model for Bybit ETHUSDT linear 1-minute bars.

One implementation for research and for the live site. Everything is causal: bar i uses data known at the close of bar i.
Bars are dicts of equal-length arrays t (bar OPEN ms), o, h, l, c, v, buy (taker-buy volume, NaN = unknown), ok (False on a
flat-filled missing minute), on a gap-free 1-minute grid. Score = predicted signed trade result (ATR units) x ATR%.
Long when score >= thr, short when -score >= thr; thr = trailing quantile of |score| over earlier valid bars.

The live layer at the bottom (Live, report) evaluates each closed minute of one engine, keeps its signals and their
outcomes in the engine's meta922 table under KEY and queues the Telegram alert."""
import asyncio, json, os, sqlite3
from math import isfinite
import numpy as np, pandas as pd
import flow_cloud

MINUTE = 60000
WARMUP = 1500        # first bars of any series never score
WINDOW = 11580       # bars the live side loads (WARMUP + one threshold window)
FEE = 0.064          # % round trip
ATR_LEN = 14
HERE = os.path.dirname(os.path.abspath(__file__))
DROPPED = ('g1_tradesz60', 'g1_avgsize_rel')     # research inputs that need a trade count (Bybit candles have none)


def frame(rows):
    """Candle-table rows (dicts s,o,h,l,c,v,buy,sell,flow_ok,...) -> bars on a gap-free minute grid.
    Missing minutes become flat bars at the last close (ok False); buy is NaN where flow_ok != 1 or buy is None."""
    by = {int(r['s']): r for r in rows if r.get('c') is not None}
    if not by:
        z = np.zeros(0)
        return dict(t=np.zeros(0, np.int64), o=z, h=z.copy(), l=z.copy(), c=z.copy(), v=z.copy(), buy=z.copy(), ok=np.zeros(0, bool))
    ss = np.array(sorted(by), dtype=np.int64)
    ss = ss[ss % MINUTE == 0]
    t = np.arange(ss[0], ss[-1] + MINUTE, MINUTE, dtype=np.int64)
    pos = ((ss - ss[0]) // MINUTE).astype(np.int64)
    n = len(t)
    ok = np.zeros(n, bool); ok[pos] = True
    col = {k: np.full(n, np.nan) for k in ('o', 'h', 'l', 'c', 'v', 'buy')}
    for k in ('o', 'h', 'l', 'c', 'v'):
        col[k][pos] = [float(by[s][k] if by[s].get(k) is not None else (0.0 if k == 'v' else by[s]['c'])) for s in ss]
    col['buy'][pos] = [float(by[s]['buy']) if by[s].get('flow_ok') == 1 and by[s].get('buy') is not None else np.nan for s in ss]
    c = pd.Series(col['c']).ffill().values
    out = dict(t=t, c=c, ok=ok, v=np.where(ok, col['v'], 0.0), buy=col['buy'])
    for k in ('o', 'h', 'l'):
        out[k] = np.where(ok, col[k], c)
    return out


def atr(bars, n=ATR_LEN):
    """Wilder ATR: first true range = h-l, seeded with the mean of the first n (same as rfx.sim.atr_wilder)."""
    h, l, c = (np.asarray(bars[k], dtype=float) for k in ('h', 'l', 'c'))
    out = np.full(len(c), np.nan)
    if len(c) < n:
        return out
    pc = np.r_[np.nan, c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc))); tr[0] = h[0] - l[0]
    a = tr[:n].mean(); out[n - 1] = a
    for i in range(n, len(c)):
        a = (a * (n - 1) + tr[i]) / n; out[i] = a
    return out


def _roll(x, n, f='mean', mp=None):
    return getattr(pd.Series(x).rolling(n, min_periods=mp or n), f)().values


def _half(n):
    return (n + 1) // 2


def _shift(x, k):
    out = np.full(len(x), np.nan); out[k:] = x[:-k]; return out


def _htf(tf, t, c, a):
    """EMA20 distance / slope and 4-bar return of the tf-minute chart, as of the last CLOSED epoch-aligned bucket."""
    n = len(c); nan = np.full(n, np.nan)
    if not n:
        return nan, nan.copy(), nan.copy()
    g = t // (tf * MINUTE)
    first = np.flatnonzero(np.r_[True, g[1:] != g[:-1]]); cnt = np.diff(np.r_[first, n])
    full = cnt == tf                                   # incomplete first / last buckets are dropped
    hc = c[first + cnt - 1][full]
    if len(hc) <= 25:
        return nan, nan.copy(), nan.copy()
    ema = pd.Series(hc).ewm(span=20, adjust=False).mean().values
    known = (g[first][full] + 1) * tf * MINUTE
    j = np.searchsorted(known, t + MINUTE, side='right') - 1
    ok = j >= 25
    jj = np.where(ok, j, 25)
    return (np.where(ok, (c - ema[jj]) / a, np.nan), np.where(ok, (ema[jj] - ema[jj - 3]) / a, np.nan),
            np.where(ok, (hc[jj] - hc[jj - 4]) / a, np.nan))


def features(bars):
    """-> (X float32 [n, 54], names). Chart (g1_) and taker-flow (g2_) inputs of the research table, same formulas.
    Flow statistics skip bars with unknown flow and are NaN when fewer than half of their window is known."""
    t = np.asarray(bars['t'], dtype=np.int64)
    o, h, l, c, v, buy = (np.asarray(bars[k], dtype=float) for k in ('o', 'h', 'l', 'c', 'v', 'buy'))
    n = len(c)
    a = atr(bars)
    F = {}
    F['g1_atr_pct'] = a / c * 100
    for k in (1, 2, 3, 5, 10, 20, 60, 240):
        F[f'g1_ret{k}'] = (c - _shift(c, k)) / a
    d = np.diff(c, prepend=c[:1])
    for nn in (6, 14):
        up = pd.Series(np.maximum(d, 0)).ewm(alpha=1 / nn, adjust=False).mean().values
        dn = pd.Series(np.maximum(-d, 0)).ewm(alpha=1 / nn, adjust=False).mean().values
        F[f'g1_rsi{nn}'] = 100 * up / (up + dn + 1e-12)
    idxs = pd.Series(np.arange(n, dtype=float))
    for nn in (20, 60):
        F[f'g1_trend{nn}'] = pd.Series(c).rolling(nn).corr(idxs).values
    tr = np.maximum(h - l, np.maximum(np.abs(h - _shift(c, 1)), np.abs(l - _shift(c, 1))))
    if n:
        tr[0] = h[0] - l[0]
    F['g1_volratio_5_60'] = _roll(tr, 5) / _roll(tr, 60)
    F['g1_volratio_14_240'] = a / _roll(tr, 240)
    F['g1_volratio_60_1440'] = _roll(tr, 60) / _roll(tr, 1440)
    for nn in (20, 60, 240):
        hh = _roll(h, nn, 'max'); ll = _roll(l, nn, 'min')
        F[f'g1_rangepos{nn}'] = (c - ll) / (hh - ll + 1e-12)
        F[f'g1_rangew{nn}'] = (hh - ll) / a
    lv = np.log1p(v)
    F['g1_volz60'] = (lv - _roll(lv, 60)) / (_roll(lv, 60, 'std') + 1e-9)
    F['g1_volrel1440'] = lv - _roll(lv, 1440)
    F['g1_vol5rel60'] = np.log((_roll(v, 5) + 1e-9) / (_roll(v, 60) + 1e-9))
    F['g1_body'] = (c - o) / a
    F['g1_upwick'] = (h - np.maximum(o, c)) / a
    F['g1_dnwick'] = (np.minimum(o, c) - l) / a
    F['g1_barrange'] = (h - l) / a
    F['g1_hour'] = ((t // 3_600_000) % 24).astype(float)
    F['g1_minofhour'] = ((t // MINUTE) % 60).astype(float)
    F['g1_dow'] = ((t // 86_400_000 + 4) % 7).astype(float)
    for tf in (15, 60):
        F[f'g1_ema{tf}_dist'], F[f'g1_ema{tf}_slope'], F[f'g1_htf{tf}_ret4'] = _htf(tf, t, c, a)
    df = pd.DataFrame(dict(day=t // 86_400_000, pv=(h + l + c) / 3 * v, v=v))
    cpv = df.groupby('day').pv.cumsum().values; cv = df.groupby('day').v.cumsum().values
    F['g1_vwap_dist'] = (c - cpv / (cv + 1e-12)) / a
    F['g1_ema20_dist'] = (c - pd.Series(c).ewm(span=20, adjust=False).mean().values) / a
    F['g1_ema100_dist'] = (c - pd.Series(c).ewm(span=100, adjust=False).mean().values) / a
    # taker flow: delta = buy - sell = 2*buy - v, NaN where the bar's flow is unknown
    dl = 2 * buy - v
    known = np.isfinite(dl)
    vk = np.where(known, v, np.nan)
    sum_d = {k: _roll(dl, k, 'sum', _half(k)) for k in (3, 5, 15, 60)}
    F['g2_dr1'] = dl / (vk + 1e-9)
    for k in (3, 5, 15, 60):
        F[f'g2_dr{k}'] = sum_d[k] / (_roll(vk, k, 'sum', _half(k)) + 1e-9)
    F['g2_deltaz60'] = dl / (_roll(dl, 60, 'std', 30) + 1e-9)
    F['g2_delta5z'] = sum_d[5] / (_roll(dl, 240, 'std', 120) * np.sqrt(5) + 1e-9)
    cvd = pd.Series(np.where(known, np.cumsum(np.where(known, dl, 0.0)), np.nan))
    F['g2_cvd_slope20'] = cvd.rolling(20, min_periods=10).corr(idxs).values
    F['g2_cvd_slope60'] = cvd.rolling(60, min_periods=30).corr(idxs).values
    r5 = (c - _shift(c, 5)) / a
    F['g2_div5'] = F['g2_delta5z'] - r5 / (_roll(r5, 240, 'std') + 1e-9)
    F['g2_div20'] = F['g2_cvd_slope20'] - F['g1_trend20']
    F['g2_impact1'] = (c - o) / a - 2.0 * F['g2_deltaz60'] / 3.0
    F['g2_dr1_x_vol'] = F['g2_dr1'] * F['g1_volz60']
    names = list(F)
    with np.errstate(all='ignore'):
        X = np.column_stack([np.asarray(F[k], dtype=np.float32) for k in names]) if n else np.zeros((0, len(names)), np.float32)
    X[~np.isfinite(X)] = np.nan
    return X, names


class Model:
    def __init__(self, booster, cfg):
        self.booster = booster; self.cfg = cfg


def load_model(path=None):
    """Booster + config. Default: rf_plus_model.txt / rf_plus_model.json next to this module."""
    import lightgbm as lgb
    path = path or os.path.join(HERE, 'rf_plus_model.txt')
    with open(os.path.splitext(path)[0] + '.json') as fh:
        cfg = json.load(fh)
    return Model(lgb.Booster(model_file=path), cfg)


def valid_mask(bars):
    """Bars that may score and may count for the threshold: after warm-up, a real (not flat-filled) minute, finite ATR."""
    ok = np.asarray(bars['ok'], dtype=bool)
    return ok & (np.arange(len(ok)) >= WARMUP) & np.isfinite(atr(bars))


def scores(model, bars):
    """Score per bar = prediction x ATR% (0 where warm-up / missing minute / non-finite)."""
    X, names = features(bars)
    if not len(X):
        return np.zeros(0)
    cols = [names.index(k) for k in model.cfg['features']]
    c = np.asarray(bars['c'], dtype=float)
    with np.errstate(all='ignore'):
        sc = model.booster.predict(X[:, cols], num_threads=2) * (atr(bars) / c * 100)
    sc = np.where(np.isfinite(sc), sc, 0.0)
    sc[~valid_mask(bars)] = 0.0
    return sc


def thresholds(cfg, sc, valid):
    """thr[i] = q-quantile of |score| over the q_window valid bars before bar i (never bar i itself);
    the fixed fallback while fewer than min_valid such bars exist."""
    valid = np.asarray(valid, dtype=bool)
    r = pd.Series(np.abs(np.asarray(sc, dtype=float)[valid])).rolling(int(cfg['q_window']), min_periods=int(cfg['min_valid']))
    r = r.quantile(float(cfg['q'])).values
    before = np.cumsum(valid) - valid                  # valid bars strictly before i
    thr = np.where(before > 0, np.r_[np.nan, r][np.minimum(before, len(r))], np.nan) if len(r) else np.full(len(valid), np.nan)
    thr = np.where(np.isfinite(thr), thr, float(cfg['thr_fallback']))
    return np.where(thr > 0, thr, np.inf)


def signals(sc, thr, cooldown=10):
    """-> (idx, side): long where score >= thr, short where -score >= thr, cooldown bars apart per side."""
    idx = []; side = []
    for s, cand in ((1, np.flatnonzero(sc >= thr)), (-1, np.flatnonzero(-sc >= thr))):
        last = -10 ** 9
        for i in cand:
            if i - last >= cooldown:
                idx.append(i); side.append(s); last = i
    idx = np.array(idx, dtype=np.int64); side = np.array(side, dtype=np.int64)
    o = np.argsort(idx, kind='stable')
    return idx[o], side[o]


def decide(model, rows):
    """Decision for the LAST row only (no cooldown here). side 1 long, -1 short, 0 none (with a reason).
    flow tells whether that bar's taker flow was known (without it the flow inputs are empty and the score is less reliable)."""
    b = frame(rows)
    n = len(b['c'])
    out = dict(s=int(b['t'][-1]) if n else None, side=0, score=0.0, thr=None, atr=None, entry=None, tp=None, sl=None, ok=False,
               reason='', flow=bool(n and np.isfinite(b['buy'][-1])))
    if n <= WARMUP:
        out['reason'] = f'데이터 준비 중 ({n}/{WARMUP + 1}봉)'
        return out
    cfg = model.cfg
    a = float(atr(b)[-1]); entry = float(b['c'][-1])
    valid = valid_mask(b)
    out.update(atr=a, entry=entry)
    if not valid[-1]:
        out['reason'] = '봉 데이터 없음'
        return out
    sc = scores(model, b)
    thr = float(thresholds(cfg, sc, valid)[-1]); s = float(sc[-1])
    side = 1 if s >= thr else -1 if -s >= thr else 0
    tpm, slm = float(cfg['exits'][0]), float(cfg['exits'][1])
    out.update(score=s, thr=thr if np.isfinite(thr) else None, ok=True, side=side)
    if side:
        out.update(tp=entry + side * tpm * a, sl=entry - side * slm * a)
    else:
        out['reason'] = '기준 미달'
    return out


def resolve(signal, later_rows, max_bars=40):
    """Outcome of a decide() signal from the candle rows after it. None while undecided. From the next bar: stop first,
    then target; time exit at the close of bar entry+max_bars. A missing minute inside the window -> 'unverified'."""
    s0 = int(signal['s']); side = int(signal['side']); entry = float(signal['entry'])
    tp = float(signal['tp']); sl = float(signal['sl'])
    by = {int(r['s']): r for r in later_rows if int(r['s']) > s0 and r.get('c') is not None}
    newest = max(by) if by else s0

    def done(status, px, s):
        return dict(status=status, exit=px, exit_s=s, pnl=None if px is None else 100 * side * (px - entry) / entry)

    for j in range(1, max_bars + 1):
        s = s0 + j * MINUTE
        r = by.get(s)
        if r is None:
            return done('unverified', None, s) if newest > s else None
        hi, lo = float(r['h']), float(r['l'])
        if (lo <= sl) if side > 0 else (hi >= sl):
            return done('sl', sl, s)
        if (hi >= tp) if side > 0 else (lo <= tp):
            return done('tp', tp, s)
        if j == max_bars:
            return done('time', float(r['c']), s)
    return None


# ---------------------------------------------------------------- live layer

CLOUD_MARK = '⭐⭐⭐ 구름 필터 일치 ⭐⭐⭐'    # second body line of an alert the leading cloud agrees with
KEY = 'rfp:'                 # meta922 key prefix; one record per signal bar: f'{KEY}{stamp:013d}'
KEY_END = 'rfp;'
COOLDOWN = 10                # bars per side
MAX_BARS = 40
DAY = 86_400_000
WS_CONFIRMED = frozenset(('ws', 'ws_price', 'ws_backup'))
CONFIRM_GRACE_MS = 16_000    # a younger bar must be websocket-confirmed
GAP_BARS = 30                # no missing minute allowed this close to the signal bar
CLOUD_BARS = 350
CLOUD_MAX_AGE = 2            # bars the cloud evidence may be older than the signal bar
SETTLE_GRACE = 10 * MINUTE   # wait this long for late candles before a signal is called unverified
MODEL_RETRY_MS = 60_000
SETTLED = ('tp', 'sl', 'time')
_COLS = ('s', 'o', 'h', 'l', 'c', 'v', 'buy', 'sell', 'flow_ok', 'source')
_cfg = None


def _config():
    """Model config without loading the booster ({} while the file is missing)."""
    global _cfg
    if _cfg is None:
        try:
            with open(os.path.join(HERE, 'rf_plus_model.json')) as fh:
                _cfg = json.load(fh)
        except (OSError, ValueError):
            return {}
    return _cfg


def _key(stamp):
    return f'{KEY}{stamp:013d}'


def _records(db, first=0, end=None):
    """Stored signals with first <= s < end, oldest first."""
    return [json.loads(r[0]) for r in db.execute('SELECT v FROM meta922 WHERE k>=? AND k<? ORDER BY k',
                                                 (_key(max(0, first)), KEY_END if end is None else _key(end)))]


def _candles(db, cut, n):
    q = db.execute('SELECT s,o,h,l,c,v,buy,sell,flow_ok,source FROM candles WHERE tf=1 AND s+60000<=? ORDER BY s DESC LIMIT ?',
                   (cut, n)).fetchall()
    return [dict(zip(_COLS, r)) for r in reversed(q)]


def cloud_side(db, rows, stamp, at):
    """Leading-cloud evidence usable at time `at` for the signal bar `stamp` -> dict(s, side) or None.
    The newest cloud point whose source bar has closed and is at most CLOUD_MAX_AGE bars older than the signal bar."""
    rows = rows[-CLOUD_BARS:]
    if not rows:
        return None
    flows = {r[0]: dict(zip(('buy', 'sell', 'cluster_buy', 'cluster_sell', 'oi', 'imb'), tuple(r)[1:])) for r in db.execute(
        "SELECT s,buy,sell,cluster_buy,cluster_sell,oi,imb FROM flow1200 WHERE tf=1 AND s BETWEEN ? AND ? "
        "AND status IN ('ok','anchored_open')", (rows[0]['s'], rows[-1]['s']))}
    points = flow_cloud.build(rows, MINUTE, flows, flow_cloud.external_history(db), first=stamp - CLOUD_MAX_AGE * MINUTE)['points']
    if not points:
        return None
    source, _, _, direction = points[-1]
    if source + MINUTE <= at and 0 <= stamp - source <= CLOUD_MAX_AGE * MINUTE and direction in (-1, 0, 1):
        return dict(s=source, side=direction)
    return None


def alert_body(rec, symbol, when):
    lines = [f"{'🟢 LONG (롱)' if rec['side'] == 1 else '🔴 SHORT (숏)'} · {symbol} · 1분"]
    if rec['agree']:
        lines += [CLOUD_MARK, '☁️ 선행 구름도 같은 방향 · 특별 신호']
    lines += [f'{when} · 확정봉', f"모델 점수 {rec['score']:+.3f} · 기준 {rec['thr']:.3f}", '', f"📍 진입가 {rec['entry']:,.2f}",
              f"🎯 목표가 {rec['tp']:,.2f}", f"🛑 손절가 {rec['sl']:,.2f}", f'최대 {MAX_BARS}분 보유', f"신호 ID {rec['id']}"]
    return '\n'.join(lines)


class Live:
    """One engine's live signals. decide_fn(rows) -> decide() dict and model are injectable for tests."""

    def __init__(self, since, symbol, decide_fn=None, model=None):
        self.since = since
        self.symbol = symbol
        self.wake = asyncio.Event()
        self.error = ''
        self.cloud_error = ''
        self.reason = '첫 확정봉 대기'
        self.checked = None
        self.checked_after_ms = None
        self.bars = 0
        self.model = model
        self._decide_fn = decide_fn
        self._model_retry = 0
        self._open = None            # unsettled records by bar, loaded from the table on the first tick

    def status(self):
        cfg = self.model.cfg if self.model else _config()
        return dict(ready=bool(self.checked is not None and not self.error and not self.reason), checked=self.checked,
                    checked_after_ms=self.checked_after_ms, error=self.error, bars=self.bars,
                    trained_through=(cfg.get('trained') or {}).get('through', ''), reason=self.reason)

    def chart(self, db, first, end):
        return [dict(s=r['s'], side=r['side'], entry=r['entry'], tp=r['tp'], sl=r['sl'], agree=bool(r['agree']),
                     status=r['status'], exit_s=r['exit_s'], pnl=r['pnl']) for r in _records(db, first, end)]

    def _decide(self, rows):
        return self._decide_fn(rows) if self._decide_fn else decide(self.model, rows)

    def _settle(self, db, t):
        if self._open is None:
            self._open = {r['s']: r for r in _records(db) if r['status'] == 'open'}
        for s, rec in list(self._open.items()):
            last = s + MAX_BARS * MINUTE
            later = [dict(zip(('s', 'h', 'l', 'c'), r)) for r in db.execute(
                'SELECT s,h,l,c FROM candles WHERE tf=1 AND s>? AND s<=? AND s+60000<=? ORDER BY s', (s, last, t))]
            out = resolve(rec, later, MAX_BARS)
            if out is None or out['status'] == 'unverified':
                if t < last + MINUTE + SETTLE_GRACE:
                    continue             # a late candle may still complete the window
                out = out or dict(status='unverified', exit=None, exit_s=None, pnl=None)
            rec.update(out)
            with db:
                db.execute('UPDATE meta922 SET v=? WHERE k=?', (json.dumps(rec, separators=(',', ':')), _key(s)))
            del self._open[s]

    def _signal(self, e, rows, d, at, alert_time):
        stamp, side = d['s'], d['side']
        nums = [d[k] for k in ('score', 'thr', 'atr', 'entry', 'tp', 'sl')]
        entry, tp, sl = nums[3:]
        if (side not in (1, -1) or not all(type(v) in (int, float) and isfinite(v) for v in nums) or min(entry, tp, sl) <= 0
                or side * (tp - entry) <= 0 or side * (entry - sl) <= 0):
            raise ValueError('rf_plus signal contract')
        if any(r['side'] == side for r in _records(e.db, stamp - (COOLDOWN - 1) * MINUTE, stamp)):
            return
        # Captured now, before any later price exists. The signal never waits for the cloud.
        cloud = None
        try:
            cloud = cloud_side(e.db, rows, stamp, at)
            self.cloud_error = ''
        except (ValueError, TypeError, KeyError, IndexError, ArithmeticError, sqlite3.Error):
            self.cloud_error = '선행 구름 확인 실패'
        rec = dict(id=f'rfp-{stamp}-1-{side}', s=stamp, side=side, at=at, score=nums[0], thr=nums[1], atr=nums[2], entry=entry,
                   tp=tp, sl=sl, flow=bool(d.get('flow')), cloud=cloud, agree=bool(cloud and cloud['side'] == side),
                   status='open', exit=None, exit_s=None, pnl=None)
        if self.cloud_error:
            rec['cloud_error'] = self.cloud_error
        if not e.db.execute('INSERT OR IGNORE INTO meta922(k,v) VALUES(?,?)',
                            (_key(stamp), json.dumps(rec, separators=(',', ':')))).rowcount:
            return                       # already recorded (restart): never alert twice
        self._open[stamp] = rec
        if e.telegram and e.research_alerts['rf'] and stamp + MINUTE > self.since:
            e.queue_research('rf', alert_body(rec, getattr(e, 'symbol', None) or self.symbol, alert_time(stamp, 1)))

    def _skip(self, reason):
        self.reason = reason

    async def tick(self, e, clock, alert_time):
        t = clock()
        self._settle(e.db, t)
        close = t // MINUTE * MINUTE
        stamp = close - MINUTE
        if self.checked is not None and self.checked >= stamp:
            return
        late = t - close >= CONFIRM_GRACE_MS
        if not (e.connected and e.ack and 0 <= t - e.last < 30000):
            return self._skip('시세 연결 대기')
        tail = e.db.execute('SELECT s,source FROM candles WHERE tf=1 AND s+60000<=? ORDER BY s DESC LIMIT ?',
                            (close, GAP_BARS)).fetchall()
        if not tail or tail[0][0] != stamp:
            return self._skip('최신 확정봉 수신 대기') if late else None
        if not late and tail[0][1] not in WS_CONFIRMED:
            return
        if tail[-1][0] != stamp - (len(tail) - 1) * MINUTE:
            return self._skip(f'최근 {GAP_BARS}분 안에 빠진 봉 있음')
        if self._decide_fn is None and self.model is None:
            if t < self._model_retry:
                return
            try:
                self.model = await asyncio.to_thread(load_model)
            except Exception:
                self._model_retry = t + MODEL_RETRY_MS
                self.error = '모델 파일을 불러오지 못함'
                return self._skip('모델 준비 안 됨')
        rows = _candles(e.db, close, WINDOW)
        d = await asyncio.to_thread(self._decide, rows)
        done = clock()
        if (d['s'] != stamp or done - close >= MINUTE
                or not (e.connected and e.ack and 0 <= done - e.last < 30000)):
            return self._skip('계산 지연 · 다음 봉 대기')
        if d['side']:
            with e.db:
                self._signal(e, rows, d, done, alert_time)
        self.bars = (rows[-1]['s'] - rows[0]['s']) // MINUTE + 1
        self.checked = stamp
        self.checked_after_ms = done - close
        self.error = ''
        self.reason = '' if d['ok'] else d['reason']

    async def loop(self, e, clock, alert_time):
        while True:
            self.wake.clear()
            try:
                await self.tick(e, clock, alert_time)
            except Exception:
                self.error = '서버 계산 재시도 중'
                await asyncio.sleep(15)
            else:
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout=3)
                except TimeoutError:
                    pass


def report(db, now):
    """Live statistics table: settled results by period, cloud agreement and side. Gross pnl in % of entry."""
    recs = [r for r in _records(db) if r['s'] + MINUTE <= now]
    cfg = _config()

    def block(since):
        scoped = [r for r in recs if since is None or r['s'] + MINUTE >= since]
        rows = []
        for group in ('all', 'cloud', 'other'):
            for side in (0, 1, -1):
                sel = [r for r in scoped if (group == 'all' or (group == 'cloud') == bool(r['agree']))
                       and (not side or r['side'] == side)]
                pnl = [r['pnl'] for r in sel if r['status'] in SETTLED]
                n = len(pnl)
                wins = sum(p > 0 for p in pnl)
                gross = sum(pnl) / n if n else None
                rows.append(dict(group=group, side=side, n=n, wins=wins, win=wins / n if n else None, mean_gross=gross,
                                 mean_net=gross - FEE if n else None,
                                 **{k: sum(r['status'] == k for r in sel) for k in (*SETTLED, 'open', 'unverified')}))
        return dict(since=since if since is not None else recs[0]['s'] + MINUTE if recs else None, rows=rows)

    return dict(fee=FEE, exits=list(cfg.get('exits', (3, 3, MAX_BARS))), past=cfg.get('past_test'),
                periods=dict(day=block(now - DAY), week=block(now - 7 * DAY), all=block(None)))
