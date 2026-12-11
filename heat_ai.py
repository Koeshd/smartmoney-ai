"""LightGBM long/short read for the ETH heatmap page, scored forward with fees.

Every completed 1-minute bar the heatmap's live state (order-book walls and imbalance, trade flow,
fair-value gaps, recent price action) becomes one feature row. Thirty minutes later the row gets its
outcome: enter at that bar's close, take profit or stop at K x ATR(14), otherwise exit at the 30th bar's
close (a bar touching both sides counts as the stop). A LightGBM classifier is retrained every hour on
finished rows only, so each prediction comes from a model that never saw that minute's future.

Signals open one position at a time; each is scored when its 30 minutes are over, gross and net of taker
fees on both sides. Order-book history does not exist anywhere, so the model learns only from what this
process records. Nothing touches the trading databases or places orders: state goes to its own file.
"""
import gzip, io, math, os, pickle, shutil, time

from book_heatmap import BIN

H = 30                 # minutes a signal is held at most
K = 2.0                # take profit / stop distance in ATR(14) of 1-minute bars
FEE = 0.064            # % round trip, taker 0.032% per side
MIN_TRAIN = 3000       # labeled minutes needed before the first model
RETRAIN = 3600         # seconds between trainings
KEEP_DAYS = 60
SAVE_EVERY = 300
VERSION = 1
MIN_FREE = 200 * 1024 * 1024
BAND = 0.005           # walls are looked for within +-0.5% of the mid price
FEATURES = ['r1', 'r5', 'r15', 'r60', 'pos60', 'atrp', 'volx', 'd1', 'd5', 'd15', 'ib', 'ib_chg',
            'wb', 'wb_d', 'wa', 'wa_d', 'db_chg', 'da_chg', 'gb_d', 'gb_s', 'ga_d', 'ga_s', 'hsin', 'hcos',
            'sd1', 'sd5', 'sd15', 'svx']
LABELS = {'r1': '1분 가격 변화', 'r5': '5분 가격 변화', 'r15': '15분 가격 변화', 'r60': '60분 가격 변화',
          'pos60': '60분 범위 안 위치', 'atrp': '변동성', 'volx': '거래량 배수', 'd1': '1분 체결 순매수',
          'd5': '5분 체결 순매수', 'd15': '15분 체결 순매수', 'ib': '호가 불균형', 'ib_chg': '호가 불균형 변화',
          'wb': '매수벽 크기', 'wb_d': '매수벽 거리', 'wa': '매도벽 크기', 'wa_d': '매도벽 거리',
          'db_chg': '매수 호가 증감', 'da_chg': '매도 호가 증감', 'gb_d': '매수 FVG 거리', 'gb_s': '매수 FVG 점수',
          'ga_d': '매도 FVG 거리', 'ga_s': '매도 FVG 점수', 'hsin': '시간대', 'hcos': '시간대',
          'sd1': '현물 1분 순매수', 'sd5': '현물 5분 순매수', 'sd15': '현물 15분 순매수', 'svx': '현물 거래량 배수'}
NAN = float('nan')


class _PlainUnpickler(pickle.Unpickler):
    def find_class(self, module, name):
        raise pickle.UnpicklingError(f'{module}.{name} is not allowed in an AI state file')


def _num(x):
    return x if isinstance(x, (int, float)) and math.isfinite(x) else None


def atr_at(candles, m, k=14):
    """Wilder ATR(14) over the bars up to and including minute m, or None."""
    ks = [t for t in sorted(candles) if t <= m][-(k * 5):]
    if len(ks) < k + 1:
        return None
    tr = []
    for a, b in zip(ks, ks[1:]):
        pc = candles[a][3]; h, l = candles[b][1], candles[b][2]
        tr.append(max(h - l, abs(h - pc), abs(l - pc)))
    atr = sum(tr[:k]) / k
    for x in tr[k:]:
        atr = (atr * (k - 1) + x) / k
    return atr or None


def outcome(candles, m, close, atr):
    """(long %, short %) gross for a position opened at the close of minute m, or None while unfinished."""
    bars = [candles.get(m + 60_000 * j) for j in range(1, H + 1)]
    if any(b is None for b in bars):
        return None
    d = K * atr
    res = []
    for side in (1, -1):
        out = None
        for o, h, l, c, v in bars:
            stop = l <= close - d if side > 0 else h >= close + d
            take = h >= close + d if side > 0 else l <= close - d
            if stop:
                out = -d; break
            if take:
                out = d; break
        if out is None:
            out = side * (bars[-1][3] - close)
        res.append(round(100 * out / close, 5))
    return tuple(res)


def _side_sum(arr, lo, hi):
    return sum(arr[lo:hi + 1])


def features(heat, m):
    """Feature dict for the completed minute m from the heatmap's live state, or None without candles."""
    cd = heat.candles
    if m not in cd:
        return None
    o, h, l, c, v = cd[m]
    atr = atr_at(cd, m)
    if not atr:
        return None
    f = dict.fromkeys(FEATURES, NAN)
    for k in (1, 5, 15, 60):
        p = cd.get(m - 60_000 * k)
        if p:
            f[f'r{k}'] = (c - p[3]) / atr
    win = [cd[t] for t in range(m - 59 * 60_000, m + 1, 60_000) if t in cd]
    if len(win) == 60:
        hh = max(x[1] for x in win); ll = min(x[2] for x in win)
        f['pos60'] = (c - ll) / (hh - ll) - 0.5 if hh > ll else 0.0
        vols = [x[4] for x in win[-21:-1]]
        if vols and sum(vols) > 0:
            f['volx'] = v / (sum(vols) / len(vols))
    f['atrp'] = atr / c * 1e4
    for n in (1, 5, 15):
        b = s = 0.0; got = 0
        for j in range(n):
            fl = heat.bar_flow(m - 60_000 * j)
            if fl:
                b += fl[0]; s += fl[1]; got += 1
        if got >= max(1, n * 0.6) and b + s > 0:
            f[f'd{n}'] = (b - s) / (b + s)
    for n in (1, 5, 15):           # Binance spot taker flow: the outside demand the base model was trained on
        got = [heat.spot_delta[t] for t in range(m - (n - 1) * 60_000, m + 1, 60_000) if t in heat.spot_delta]
        vs = sum(x[1] for x in got)
        if len(got) >= max(1, math.ceil(n * 0.6)) and vs > 0:
            f[f'sd{n}'] = sum(x[0] for x in got) / vs
    prev = [heat.spot_delta[t][1] for t in range(m - 20 * 60_000, m, 60_000) if t in heat.spot_delta]
    if len(prev) == 20 and sum(prev) > 0 and m in heat.spot_delta:
        f['svx'] = heat.spot_delta[m][1] / (sum(prev) / 20)
    cols = [x for x in list(heat.cols) if m - 5 * 60_000 <= x['t'] < m + 60_000]

    def imb(cs):
        bb = aa = 0.0
        for x in cs:
            for q in x.get('imb', {}).values():
                bb += q[0]; aa += q[1]
        return (bb - aa) / (bb + aa) if bb + aa > 0 else None
    now_cols = [x for x in cols if x['t'] >= m]
    old_cols = [x for x in cols if x['t'] < m - 3 * 60_000]
    ib = imb(now_cols); ib0 = imb(old_cols)
    if ib is not None:
        f['ib'] = ib
        if ib0 is not None:
            f['ib_chg'] = ib - ib0
    if now_cols:
        last = now_cols[-1]
        half = (len(next(iter(last['venues'].values()))[0]) - 1) // 2 if last['venues'] else 0
        if half:
            n = 2 * half + 1
            B = [0.0] * n; A = [0.0] * n
            for b_, a_ in last['venues'].values():
                for i in range(n):
                    B[i] += b_[i]; A[i] += a_[i]
            mid_row = last['mid'] / BIN
            row0 = last['c0'] - half
            w = max(2, int(last['mid'] * BAND / BIN))
            for side, arr, rng, key in (('b', B, range(max(0, half - w), half + 1), 'wb'),
                                        ('a', A, range(half, min(n, half + w + 1)), 'wa')):
                nz = sorted(x for x in arr if x > 0)
                if not nz:
                    continue
                med = nz[len(nz) // 2]
                i = max(rng, key=lambda j: arr[j])
                if arr[i] > 0 and med > 0:
                    f[key] = math.log(arr[i] / med)
                    f[key + '_d'] = abs(mid_row - (row0 + i)) * BIN / atr
            if old_cols:
                prev = old_cols[-1]
                for key, idx in (('db_chg', 0), ('da_chg', 1)):
                    now_d = sum(sum(p[idx]) for p in last['venues'].values())
                    old_d = sum(sum(p[idx]) for p in prev['venues'].values())
                    if now_d > 0 and old_d > 0 and set(prev['venues']) == set(last['venues']):
                        f[key] = math.log(now_d / old_d)
    try:
        gaps = heat.gaps()
    except Exception:
        gaps = []
    bull = [g for g in gaps if g['kind'] == 'bull' and g['status'] != 'broken' and c >= g['lo']]
    bear = [g for g in gaps if g['kind'] == 'bear' and g['status'] != 'broken' and c <= g['hi']]
    if bull:
        g = min(bull, key=lambda g: max(0.0, c - g['hi']))
        f['gb_d'] = max(0.0, c - g['hi']) / atr; f['gb_s'] = g['score']
    if bear:
        g = min(bear, key=lambda g: max(0.0, g['lo'] - c))
        f['ga_d'] = max(0.0, g['lo'] - c) / atr; f['ga_s'] = g['score']
    hr = (m // 60_000 % 1440) / 1440 * 2 * math.pi
    f['hsin'] = math.sin(hr); f['hcos'] = math.cos(hr)
    return f, c, atr


def at_level(f):
    """True near a large wall or a strong fair-value gap: the places worth a closer look."""
    def ok(x):
        return isinstance(x, float) and not math.isnan(x)
    wall = any(ok(f[k]) and f[k] >= 1.5 and ok(f[k + '_d']) and f[k + '_d'] <= 0.5 for k in ('wb', 'wa'))
    gap = any(ok(f[k + '_s']) and f[k + '_s'] >= 70 and ok(f[k + '_d']) and f[k + '_d'] <= 0.3 for k in ('gb', 'ga'))
    return wall or gap


def reasons(f, c, atr):
    def v(k):
        x = f.get(k)
        return None if x is None or (isinstance(x, float) and math.isnan(x)) else x
    out = []
    if v('d5') is not None and abs(f['d5']) >= 0.08:
        out.append(f"최근 5분 체결 {'순매수' if f['d5'] > 0 else '순매도'} {abs(f['d5']) * 100:.0f}%")
    if v('ib') is not None and abs(f['ib']) >= 0.08:
        out.append(f"호가 {'매수' if f['ib'] > 0 else '매도'} 우위 {abs(f['ib']) * 100:.0f}%")
    for k, name, sign in (('wb', '아래 매수벽', -1), ('wa', '위 매도벽', 1)):
        if v(k) is not None and f[k] >= 1.5 and v(k + '_d') is not None and f[k + '_d'] <= 1.0:
            out.append(f"{name} 평소의 {math.exp(f[k]):.0f}배 · {f[k + '_d'] * atr:.1f}달러 {'아래' if sign < 0 else '위'}")
    for k, name in (('gb', '매수 FVG'), ('ga', '매도 FVG')):
        if v(k + '_s') is not None and f[k + '_s'] >= 70 and v(k + '_d') is not None and f[k + '_d'] <= 0.5:
            out.append(f"{name} {f[k + '_s']:.0f}점 근처")
    if v('r15') is not None and v('d15') is not None:
        if f['r15'] <= -1 and f['d15'] >= 0.05:
            out.append('가격은 내리는데 체결은 매수 (다이버전스)')
        elif f['r15'] >= 1 and f['d15'] <= -0.05:
            out.append('가격은 오르는데 체결은 매도 (다이버전스)')
    return out[:4]


def _auc(y, p):
    pos = [q for q, t in zip(p, y) if t]; neg = [q for q, t in zip(p, y) if not t]
    if not pos or not neg:
        return None
    order = sorted(range(len(p)), key=lambda i: p[i])
    rank = [0.0] * len(p); i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and p[order[j + 1]] == p[order[i]]:
            j += 1
        for t in range(i, j + 1):
            rank[order[t]] = (i + j) / 2 + 1
        i = j + 1
    rp = sum(r for r, t in zip(rank, y) if t)
    return (rp - len(pos) * (len(pos) + 1) / 2) / (len(pos) * len(neg))


def train(rows):
    """Fit on finished rows [(minute, x, long %)], oldest first. Returns a model bundle or raises ImportError."""
    import numpy as np
    from lightgbm import LGBMClassifier
    X = np.array([r[1] for r in rows], dtype=float); y = np.array([1 if r[2] > 0 else 0 for r in rows])
    params = dict(n_estimators=200, learning_rate=0.03, num_leaves=15, min_child_samples=50, subsample=0.8,
                  subsample_freq=1, colsample_bytree=0.8, reg_lambda=1.0, n_jobs=1, verbose=-1)
    cut = int(len(rows) * 0.8)
    check = LGBMClassifier(**params).fit(X[:max(1, cut - H)], y[:max(1, cut - H)])
    ph = check.predict_proba(X[cut:])[:, 1]
    auc = _auc(list(y[cut:]), list(ph))
    srt = sorted(ph)
    hi = max(0.5, float(srt[int(len(srt) * 0.9)])) if len(srt) else 0.6
    lo = min(0.5, float(srt[int(len(srt) * 0.1)])) if len(srt) else 0.4
    gross = [r[2] for r in rows[cut:]]
    model = LGBMClassifier(**params).fit(X, y)
    gain = model.booster_.feature_importance(importance_type='gain')
    tot = float(sum(gain)) or 1.0
    imp = sorted(((FEATURES[i], round(float(g) / tot, 3)) for i, g in enumerate(gain)), key=lambda kv: -kv[1])[:6]
    return dict(model=model, auc=None if auc is None else round(auc, 3), hi=round(hi, 4), lo=round(lo, 4),
                n=len(rows), up=round(float(y.mean()), 3), imp=imp,
                base=round(sum(gross) / len(gross), 4) if gross else None)


def predict(bundle, x):
    import numpy as np
    X = np.array([x], dtype=float)
    mdl = bundle['model']
    return float(mdl.predict_proba(X)[:, 1][0] if hasattr(mdl, 'predict_proba') else mdl.predict(X)[0])


BASE_MODEL = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'heat_ai_base.txt')
BASE_META = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'heat_ai_base.json')
KINDS = ('base', 'live', 'turn')   # base: trained offline on 6 months of candles + spot flow; live: learns the order book here


def load_base():
    """The offline model shipped with the site. Raises when LightGBM or the files are missing or do not match."""
    import json
    from lightgbm import Booster
    with open(BASE_META, encoding='utf-8') as fh:
        meta = json.load(fh)
    if meta.get('features') != FEATURES:
        raise ValueError('feature list changed')
    return dict(model=Booster(model_file=BASE_MODEL), hi=float(meta['hi']), lo=float(meta['lo']), valid=meta.get('valid'))


TURN_N, TURN_W, TURN_X = 5, 2, 12.0
# Offline check (research/heat/turn_eval.py): tuned Dec-May, checked Jun-Aug; the final period was not opened.
TURN_VALID = dict(select='2026-06~08', n=105, per_day=1.14, gross=0.0124, net=-0.0516, se=0.0276)


def turn(candles, m):
    """Turning point after a spike or crash, on the completed minute m.

    The last N+W bars span at least X times the ATR from before them, the extreme sits in the last W+1 bars with
    the opposite extreme earlier, and this bar closes back through the previous bar (above its high after a
    crash, below its low after a spike). Returns dict(side, extreme, move_atr) or None."""
    size = TURN_N + TURN_W
    bars = [candles.get(m - 60_000 * j) for j in range(size - 1, -1, -1)]
    if any(b is None for b in bars):
        return None
    a0 = atr_at(candles, m - size * 60_000)
    if not a0:
        return None
    hs = [b[1] for b in bars]; ls = [b[2] for b in bars]
    hi, lo = max(hs), min(ls)
    if hi - lo < TURN_X * a0:
        return None
    imax, imin = hs.index(hi), ls.index(lo)
    o, h, l, c, v = bars[-1]; prev = bars[-2]
    if imax < imin and imin >= size - 1 - TURN_W and c > o and c > prev[1]:
        return dict(side='long', extreme=lo, move_atr=round((hi - lo) / a0, 1))
    if imin < imax and imax >= size - 1 - TURN_W and c < o and c < prev[2]:
        return dict(side='short', extreme=hi, move_atr=round((hi - lo) / a0, 1))
    return None


class Brain:
    def __init__(self, clock=time.time):
        self.clock = clock
        self.rows = {}        # minute -> [x list, close, atr, long %|None, short %|None, p|None, level bool]
        self.signals = []     # dict(m, kind, side, p, close, atr, ver, level, gross|None)
        self.bundle = None; self.ver = 0; self.trained_at = 0.0; self.train_error = None
        self.base = None; self.base_error = None
        self.last = None      # latest read for the card
        self.restored = 0; self.save_error = None

    def bundles(self):
        return {'base': self.base, 'live': self.bundle}

    # --- per minute ---------------------------------------------------------------------------------
    def tick(self, heat):
        """Called often; does work once per completed minute. Returns True when a new row was added."""
        now = int(self.clock() * 1000)
        m = now // 60_000 * 60_000 - 60_000
        self._label(heat.candles, now)
        if m in self.rows or m not in heat.candles:
            return False
        got = features(heat, m)
        if not got:
            return False
        f, c, atr = got
        x = [f[k] for k in FEATURES]
        lvl = at_level(f)
        d = K * atr
        reads = {}
        for kind, b in self.bundles().items():
            if not b:
                continue
            if kind == 'base' and any(math.isnan(f[k]) for k in ('r60', 'pos60', 'sd15')):
                continue       # the base model needs an hour of candles and the spot flow
            try:
                p = predict(b, x)
            except Exception as ex:
                self.train_error = type(ex).__name__
                continue
            side = 'long' if p >= b['hi'] else 'short' if p <= b['lo'] else None
            busy = any(s['kind'] == kind and 0 <= m - s['m'] < H * 60_000 for s in self.signals)
            if side and not busy:
                self.signals.append(dict(m=m, kind=kind, side=side, p=round(p, 4), close=c, atr=atr,
                                         ver=self.ver if kind == 'live' else 0, level=lvl, gross=None,
                                         extreme=None, move=None))
            reads[kind] = dict(p=round(p, 4), side=side, busy=busy and bool(side), hi=b['hi'], lo=b['lo'],
                               stop=round(c - d, 2) if side == 'long' else round(c + d, 2) if side == 'short' else None,
                               take=round(c + d, 2) if side == 'long' else round(c - d, 2) if side == 'short' else None)
        tp = turn(heat.candles, m)
        if tp:
            busy = any(s['kind'] == 'turn' and 0 <= m - s['m'] < H * 60_000 for s in self.signals)
            long = tp['side'] == 'long'
            if not busy:
                self.signals.append(dict(m=m, kind='turn', side=tp['side'], p=None, close=c, atr=atr, ver=0, level=lvl,
                                         gross=None, extreme=tp['extreme'], move=tp['move_atr']))
            reads['turn'] = dict(p=None, side=tp['side'], busy=busy, extreme=tp['extreme'], move=tp['move_atr'],
                                 stop=round(c - d, 2) if long else round(c + d, 2),
                                 take=round(c + d, 2) if long else round(c - d, 2))
        self.rows[m] = [x, c, atr, None, None, reads.get('live', {}).get('p'), lvl]
        self.last = dict(m=m, level=lvl, close=c, atr=round(atr, 3), reasons=reasons(f, c, atr), reads=reads)
        cut = now - KEEP_DAYS * 86_400_000
        for k in [k for k in self.rows if k < cut]:
            del self.rows[k]
        return True

    def _label(self, candles, now):
        for m, r in self.rows.items():
            if r[3] is None and m + (H + 1) * 60_000 <= now:
                o = outcome(candles, m, r[1], r[2])
                if o:
                    r[3], r[4] = o
        for s in self.signals:
            if s['gross'] is None:
                r = self.rows.get(s['m'])
                if r and r[3] is not None:
                    s['gross'] = r[3] if s['side'] == 'long' else r[4]
                elif now - s['m'] > 8 * 3600_000:
                    s['gross'] = 'lost'      # candles missing (long outage): dropped from the score
        old = now - 8 * 3600_000
        for m in [m for m, r in self.rows.items() if r[3] is None and m < old]:
            del self.rows[m]

    # --- training -----------------------------------------------------------------------------------
    def training_rows(self):
        now = int(self.clock() * 1000)
        return [(m, r[0], r[3]) for m, r in sorted(self.rows.items()) if r[3] is not None and m + (H + 1) * 60_000 <= now]

    def due(self):
        return (sum(1 for r in self.rows.values() if r[3] is not None) >= MIN_TRAIN
                and self.clock() - self.trained_at >= RETRAIN)

    def adopt(self, bundle):
        self.bundle = bundle; self.ver += 1; self.trained_at = self.clock(); self.train_error = None

    # --- report -------------------------------------------------------------------------------------
    @staticmethod
    def _score(sig):
        done = [s for s in sig if isinstance(s['gross'], (int, float))]
        if not done:
            return dict(n=0)
        g = [s['gross'] for s in done]; net = [x - FEE for x in g]
        return dict(n=len(done), win=round(sum(1 for x in net if x > 0) / len(net), 3),
                    gross=round(sum(g) / len(g), 4), net=round(sum(net) / len(net), 4), total=round(sum(net), 3))

    def view(self):
        labeled = sum(1 for r in self.rows.values() if r[3] is not None)
        b = self.bundle
        now = int(self.clock() * 1000)
        score = {}
        for kind in KINDS:
            sig = [s for s in self.signals if s['kind'] == kind]
            score[kind] = dict(all=self._score(sig), long=self._score([s for s in sig if s['side'] == 'long']),
                               short=self._score([s for s in sig if s['side'] == 'short']),
                               level=self._score([s for s in sig if s['level']]),
                               week=self._score([s for s in sig if now - s['m'] <= 7 * 86_400_000]),
                               open=sum(1 for s in sig if s['gross'] is None), since=sig[0]['m'] if sig else None)
        return dict(
            h=H, k=K, fee=FEE, min_train=MIN_TRAIN, rows=len(self.rows), labeled=labeled, ver=self.ver,
            ready=b is not None, error=self.train_error, restored=self.restored, save_error=self.save_error,
            base=None if not self.base else dict(hi=self.base['hi'], lo=self.base['lo'], valid=self.base.get('valid')),
            base_error=self.base_error,
            model=None if not b else dict(auc=b['auc'], hi=b['hi'], lo=b['lo'], n=b['n'], up=b['up'],
                                          imp=[[LABELS.get(k, k), w] for k, w in b['imp']], base=b['base'],
                                          at=int(self.trained_at * 1000)),
            last=self.last, score=score, turn_valid=dict(TURN_VALID, n_bars=TURN_N, x=TURN_X),
            marks=[[s['m'], s['side'], s['kind'], s['close'], s.get('extreme')] for s in self.signals
                   if now - s['m'] <= 6 * 3600_000],
            recent=[[s['m'], s['side'], s['p'], s['close'], s['gross'] if isinstance(s['gross'], (int, float)) else None,
                     s['level'], s['kind']] for s in self.signals[-10:]][::-1])

    # --- persistence --------------------------------------------------------------------------------
    def snapshot(self):
        return dict(v=VERSION, rows={m: [list(r[0])] + list(r[1:]) for m, r in self.rows.items()},
                    signals=[dict(s) for s in self.signals])

    def restore(self, snap):
        if not isinstance(snap, dict) or snap.get('v') != VERSION:
            return 0
        cut = int(self.clock() * 1000) - KEEP_DAYS * 86_400_000
        n = 0
        for m, r in snap.get('rows', {}).items():
            if int(m) >= cut and int(m) not in self.rows and len(r[0]) == len(FEATURES):
                self.rows[int(m)] = [[float(x) for x in r[0]], float(r[1]), float(r[2]),
                                     None if r[3] is None else float(r[3]), None if r[4] is None else float(r[4]),
                                     None if r[5] is None else float(r[5]), bool(r[6])]
                n += 1
        have = {(s['m'], s['kind']) for s in self.signals}
        keep = ('m', 'kind', 'side', 'p', 'close', 'atr', 'ver', 'level', 'gross', 'extreme', 'move')
        old = [{k: s.get(k) for k in keep} for s in snap.get('signals', ())
               if s.get('kind') in KINDS and (s.get('m'), s.get('kind')) not in have]
        self.signals = sorted(old + self.signals, key=lambda s: s['m'])
        return n

    def save(self, path):
        folder = os.path.dirname(path)
        os.makedirs(folder, exist_ok=True)
        if shutil.disk_usage(folder).free < MIN_FREE:
            return False
        data = gzip.compress(pickle.dumps(self.snapshot(), protocol=pickle.HIGHEST_PROTOCOL), compresslevel=3)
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


KIND_NAME = {'base': 'AI 기본 모델', 'live': 'AI 호가 모델', 'turn': '급등락 변곡점'}


def alert_text(sig, last=None):
    """Telegram body for one new signal."""
    long = sig['side'] == 'long'
    d = K * sig['atr']; c = sig['close']
    head = f"{'🟢 LONG (롱)' if long else '🔴 SHORT (숏)'} · ETHUSDT · 1분"
    if sig['kind'] == 'turn':
        why = f"{'급락' if long else '급등'} {sig['move']} ATR 뒤 되돌림 봉 · {'저점' if long else '고점'} {sig['extreme']:.2f}"
    else:
        why = f"오를 확률 {sig['p'] * 100:.0f}%"
    lines = [head, f"{KIND_NAME[sig['kind']]} · {'롱' if long else '숏'} 후보", why, '', f"📍 기준가 {c:,.2f}",
             f"🎯 목표가 {c + d if long else c - d:,.2f}", f"🛑 손절가 {c - d if long else c + d:,.2f}", f"최대 {H}분 보유"]
    if last and last.get('m') == sig['m'] and last.get('reasons'):
        lines.append(' / '.join(last['reasons'][:3]))
    lines.append('검증 중 · 과거 검증에서는 수수료를 넘지 못했어요')
    return '\n'.join(lines)
