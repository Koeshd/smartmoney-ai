import json
import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

import rf_plus

M = rf_plus.MINUTE
T0 = 1_796_256_000_000          # 2026-12-01 00:00 UTC, minute and day aligned


def make_rows(n, seed=7, t0=T0):
    rng = np.random.default_rng(seed)
    c = 3000 + np.cumsum(rng.normal(0, 2.0, n))
    o = np.r_[c[0], c[:-1]]
    h = np.maximum(o, c) + rng.random(n) * 1.5
    l = np.minimum(o, c) - rng.random(n) * 1.5
    v = 50 + rng.random(n) * 100
    buy = v * rng.random(n)
    return [dict(s=t0 + i * M, o=float(o[i]), h=float(h[i]), l=float(l[i]), c=float(c[i]), v=float(v[i]),
                 buy=float(buy[i]), sell=float(v[i] - buy[i]), flow_ok=1, source='ws') for i in range(n)]


def cut(bars, n):
    return {k: a[:n] for k, a in bars.items()}


def bar(j, h, l, c, s0=T0):
    return dict(s=s0 + j * M, o=c, h=h, l=l, c=c, v=1.0)


class FrameTest(unittest.TestCase):
    def test_gap_is_flat_filled_and_flow_nan(self):
        rows = make_rows(10)
        rows[3]['flow_ok'] = 0
        rows[4]['buy'] = None
        del rows[6]
        b = rf_plus.frame(list(reversed(rows)))
        self.assertEqual(len(b['t']), 10)
        self.assertTrue((np.diff(b['t']) == M).all())
        self.assertFalse(b['ok'][6])
        self.assertEqual(int(b['ok'].sum()), 9)
        for k in ('o', 'h', 'l', 'c'):
            self.assertEqual(b[k][6], b['c'][5])
        self.assertEqual(b['v'][6], 0.0)
        self.assertTrue(np.isnan(b['buy'][[3, 4, 6]]).all())
        self.assertTrue(np.isfinite(b['buy'][[0, 5, 9]]).all())

    def test_empty(self):
        b = rf_plus.frame([])
        self.assertEqual(len(b['t']), 0)
        self.assertEqual(rf_plus.features(b)[0].shape[0], 0)


class FeatureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bars = rf_plus.frame(make_rows(2100))
        cls.X, cls.names = rf_plus.features(cls.bars)

    def test_shape_and_names(self):
        self.assertEqual(self.X.shape, (2100, 54))
        self.assertEqual(self.X.dtype, np.float32)
        self.assertEqual(len(set(self.names)), 54)
        self.assertTrue(all(k.startswith(('g1_', 'g2_')) for k in self.names))
        self.assertFalse(set(rf_plus.DROPPED) & set(self.names))
        self.assertTrue(np.isfinite(self.X[-1]).all())

    def test_causal(self):
        for n in (1700, 1999):
            Xn, _ = rf_plus.features(cut(self.bars, n))
            np.testing.assert_allclose(Xn, self.X[:n], rtol=1e-5, atol=1e-5, equal_nan=True)

    def test_unknown_flow_only_touches_flow_inputs(self):
        b = dict(self.bars, buy=self.bars['buy'].copy())
        b['buy'][1900:] = np.nan
        X, names = rf_plus.features(b)
        g1 = [i for i, k in enumerate(names) if k.startswith('g1_')]
        np.testing.assert_array_equal(X[:, g1], self.X[:, g1])
        self.assertTrue(np.isnan(X[-1, names.index('g2_dr1')]))
        self.assertTrue(np.isnan(X[-1, names.index('g2_dr15')]))      # whole window unknown
        self.assertTrue(np.isfinite(X[1905, names.index('g2_dr60')]))  # more than half of the window known
        self.assertTrue(np.isnan(X[1940, names.index('g2_dr60')]))     # fewer than half known

    def test_atr_wilder(self):
        b = cut(self.bars, 40)
        h, l, c = b['h'], b['l'], b['c']
        tr = [h[0] - l[0]] + [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])) for i in range(1, 40)]
        a = float(np.mean(tr[:14]))
        for i in range(14, 40):
            a = (a * 13 + tr[i]) / 14
        got = rf_plus.atr(b)
        self.assertTrue(np.isnan(got[:13]).all())
        self.assertAlmostEqual(got[-1], a, places=9)


class ThresholdTest(unittest.TestCase):
    CFG = dict(q=0.5, q_window=4, min_valid=2, thr_fallback=9.0)

    def test_uses_only_earlier_valid_bars(self):
        sc = np.array([1.0, -2.0, 50.0, 3.0, 4.0, 5.0, 6.0])
        valid = np.array([1, 1, 0, 1, 1, 1, 1], bool)
        thr = rf_plus.thresholds(self.CFG, sc, valid)
        np.testing.assert_allclose(thr, [9.0, 9.0, 1.5, 1.5, 2.0, 2.5, 3.5])
        sc2 = sc.copy(); sc2[-1] = 1e6
        np.testing.assert_allclose(rf_plus.thresholds(self.CFG, sc2, valid), thr)
        sc3 = sc.copy(); sc3[3] = 1e6
        np.testing.assert_allclose(rf_plus.thresholds(self.CFG, sc3, valid)[:4], thr[:4])

    def test_signals_cooldown_per_side(self):
        sc = np.zeros(40); sc[[2, 5, 12, 30]] = 1.0; sc[[3, 20]] = -1.0
        idx, side = rf_plus.signals(sc, np.full(40, 0.5), cooldown=10)
        self.assertEqual(idx.tolist(), [2, 3, 12, 20, 30])
        self.assertEqual(side.tolist(), [1, -1, 1, -1, 1])


class ResolveTest(unittest.TestCase):
    LONG = dict(s=T0, side=1, entry=100.0, tp=103.0, sl=97.0)
    SHORT = dict(s=T0, side=-1, entry=100.0, tp=97.0, sl=103.0)

    def test_stop_first_and_entry_bar_ignored(self):
        rows = [bar(0, 200, 50, 100), bar(1, 101, 99, 100), bar(2, 104, 96, 100)]
        r = rf_plus.resolve(self.LONG, rows)
        self.assertEqual((r['status'], r['exit'], r['exit_s']), ('sl', 97.0, T0 + 2 * M))
        self.assertAlmostEqual(r['pnl'], -3.0)
        r = rf_plus.resolve(self.SHORT, rows)
        self.assertEqual((r['status'], r['exit']), ('sl', 103.0))
        self.assertAlmostEqual(r['pnl'], -3.0)

    def test_target(self):
        r = rf_plus.resolve(self.LONG, [bar(1, 101, 99, 100), bar(2, 103, 99, 102)])
        self.assertEqual((r['status'], r['exit']), ('tp', 103.0))
        self.assertAlmostEqual(r['pnl'], 3.0)
        r = rf_plus.resolve(self.SHORT, [bar(1, 101, 97, 98)])
        self.assertEqual(r['status'], 'tp')
        self.assertAlmostEqual(r['pnl'], 3.0)

    def test_time_exit_at_bar_40(self):
        rows = [bar(j, 101, 99, 100.5) for j in range(1, 40)]
        self.assertIsNone(rf_plus.resolve(self.LONG, rows))
        rows.append(bar(40, 101, 99, 101.0))
        r = rf_plus.resolve(self.LONG, rows + [bar(41, 500, 1, 100)])
        self.assertEqual((r['status'], r['exit'], r['exit_s']), ('time', 101.0, T0 + 40 * M))
        self.assertAlmostEqual(r['pnl'], 1.0)
        self.assertAlmostEqual(rf_plus.resolve(self.SHORT, rows)['pnl'], -1.0)

    def test_missing_minute(self):
        rows = [bar(1, 101, 99, 100), bar(2, 101, 99, 100)]
        self.assertIsNone(rf_plus.resolve(self.LONG, rows))               # next minute may still arrive
        r = rf_plus.resolve(self.LONG, rows + [bar(4, 110, 99, 100)])
        self.assertEqual((r['status'], r['exit'], r['pnl'], r['exit_s']), ('unverified', None, None, T0 + 3 * M))


class ModelTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.model = rf_plus.load_model()
        cls.rows = make_rows(rf_plus.WARMUP + 400)

    def test_config(self):
        cfg = self.model.cfg
        self.assertEqual(cfg['id'], 'rf_plus_bybit_v1')
        self.assertEqual(len(cfg['features']), 54)
        self.assertEqual(cfg['features'], rf_plus.features(rf_plus.frame(self.rows[:5]))[1])
        self.assertEqual(self.model.booster.num_feature(), 54)
        self.assertEqual(cfg['exits'], [3, 3, 40])
        self.assertEqual((cfg['q'], cfg['q_window'], cfg['min_valid'], cfg['cooldown']), (0.66195, 10080, 2520, 10))
        self.assertEqual((cfg['warmup'], cfg['fee']), (rf_plus.WARMUP, rf_plus.FEE))
        self.assertGreater(cfg['thr_fallback'], 0)
        self.assertEqual(rf_plus.WINDOW, rf_plus.WARMUP + cfg['q_window'])

    def test_scores(self):
        rows = [r for i, r in enumerate(self.rows) if i != 1700]
        b = rf_plus.frame(rows)
        sc = rf_plus.scores(self.model, b)
        self.assertEqual(len(sc), len(b['c']))
        self.assertTrue(np.isfinite(sc).all())
        self.assertTrue((sc[:rf_plus.WARMUP] == 0).all())
        self.assertEqual(sc[1700], 0.0)
        self.assertGreater(np.count_nonzero(sc[rf_plus.WARMUP:]), 350)
        thr = rf_plus.thresholds(self.model.cfg, sc, rf_plus.valid_mask(b))
        self.assertTrue((thr == self.model.cfg['thr_fallback']).all())    # fewer than min_valid bars so far

    def test_decide_contract(self):
        d = rf_plus.decide(self.model, self.rows)
        for k in ('s', 'side', 'score', 'thr', 'atr', 'entry', 'tp', 'sl', 'ok', 'reason'):
            self.assertIn(k, d)
        self.assertEqual(d['s'], self.rows[-1]['s'])
        self.assertTrue(d['ok'])
        self.assertEqual(d['entry'], self.rows[-1]['c'])
        self.assertIn(d['side'], (1, 0, -1))
        self.assertEqual(d['thr'], self.model.cfg['thr_fallback'])

    def test_decide_sides(self):
        for want, thr in ((0, 1e9), (None, 1e-12)):
            m = rf_plus.Model(self.model.booster, dict(self.model.cfg, thr_fallback=thr))
            d = rf_plus.decide(m, self.rows)
            if want == 0:
                self.assertEqual(d['side'], 0)
                self.assertTrue(d['reason'])
                self.assertIsNone(d['tp'])
                self.assertIsNone(d['sl'])
            else:
                self.assertEqual(d['side'], 1 if d['score'] > 0 else -1)
                self.assertAlmostEqual(d['tp'], d['entry'] + d['side'] * 3 * d['atr'])
                self.assertAlmostEqual(d['sl'], d['entry'] - d['side'] * 3 * d['atr'])
                self.assertEqual(d['reason'], '')

    def test_decide_no_signal_cases(self):
        d = rf_plus.decide(self.model, self.rows[:rf_plus.WARMUP])
        self.assertEqual((d['side'], d['ok']), (0, False))
        self.assertTrue(d['reason'])
        d = rf_plus.decide(self.model, [])
        self.assertEqual((d['s'], d['side'], d['ok']), (None, 0, False))


A = T0 + 100 * M                # first signal bar of the live tests


def live_db():
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.executescript("""CREATE TABLE candles(tf INTEGER,s INTEGER,o REAL,h REAL,l REAL,c REAL,v REAL,buy REAL,sell REAL,lb REAL,ls REAL,flow_ok INTEGER,imb REAL,oi REAL,funding REAL,source TEXT,PRIMARY KEY(tf,s));
CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT);
CREATE TABLE outbox(id INTEGER PRIMARY KEY,at INTEGER,msg TEXT,status TEXT);
CREATE TABLE flow1200(tf INTEGER,s INTEGER,buy REAL,sell REAL,lb REAL,ls REAL,imb REAL,oi REAL,funding REAL,cluster_buy REAL,cluster_sell REAL,liq_long REAL,liq_short REAL,liq_n INTEGER,status TEXT,book_n INTEGER,err REAL,PRIMARY KEY(tf,s));""")
    return db


def put(db, s, h=100.5, l=99.5, c=100.0, source='ws'):
    db.execute('INSERT OR REPLACE INTO candles(tf,s,o,h,l,c,v,buy,sell,flow_ok,source) VALUES(1,?,?,?,?,?,?,?,?,1,?)',
               (s, 100.0, h, l, c, 10.0, 6.0, 4.0, source))


def put_flow(db, s, buy, sell):
    db.execute("INSERT INTO flow1200(tf,s,buy,sell,cluster_buy,cluster_sell,status) VALUES(1,?,?,?,?,?,'ok')", (s, buy, sell, buy, sell))


def engine(db, symbol='XYZUSDT'):
    e = SimpleNamespace(db=db, connected=True, ack=True, last=0, telegram=True, research_alerts={'rf': True}, symbol=symbol, sent=[])

    def queue_research(kind, body):
        e.sent.append((kind, body))
        return db.execute('INSERT INTO outbox(at,msg) VALUES(?,?)', (e.last, body)).rowcount
    e.queue_research = queue_research
    return e


def fixed(sides):
    """decide() stand-in: side per bar from a dict or a function, entry 100, exits 3 away."""
    def fn(rows):
        s = rows[-1]['s']
        side = sides(s) if callable(sides) else sides.get(s, 0)
        return dict(s=s, side=side, score=0.5 * side, thr=0.1, atr=1.0, entry=100.0, tp=100.0 + 3 * side if side else None,
                    sl=100.0 - 3 * side if side else None, ok=True, reason='' if side else '기준 미달', flow=True)
    return fn


def when(stamp, tf):
    return f'T{(stamp - T0) // M}'


def stored(db):
    return [json.loads(r[0]) for r in db.execute("SELECT v FROM meta922 WHERE k LIKE 'rfp:%' ORDER BY k")]


class LiveTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = live_db()
        self.addCleanup(self.db.close)
        for s in range(A - 60 * M, A + M, M):
            put(self.db, s)
        self.e = engine(self.db)

    async def tick(self, live, t):
        self.e.last = t
        await live.tick(self.e, lambda: t, when)

    async def run_bars(self, live, first, last, **bar):
        for s in range(first, last + M, M):
            put(self.db, s, **bar.get('bars', {}).get(s, {}))
            await self.tick(live, s + M + 1000)

    async def test_recorded_and_alerted_once_also_after_restart(self):
        live = rf_plus.Live(A, 'XYZUSDT', decide_fn=fixed({A: 1}))
        t = A + M + 1000
        await self.tick(live, t)
        await self.tick(live, t + 3000)
        self.assertEqual((live.checked, live.checked_after_ms), (A, 1000))
        await self.tick(rf_plus.Live(A, 'XYZUSDT', decide_fn=fixed({A: 1})), t + 6000)     # restart inside the same minute
        self.assertEqual(len(stored(self.db)), 1)
        self.assertEqual(len(self.e.sent), 1)
        kind, body = self.e.sent[0]
        self.assertEqual(kind, 'rf')
        self.assertEqual(body.splitlines(), [
            '🟢 LONG (롱) · XYZUSDT · 1분', 'T100 · 확정봉', '모델 점수 +0.500 · 기준 0.100', '', '📍 진입가 100.00',
            '🎯 목표가 103.00', '🛑 손절가 97.00', '최대 40분 보유', f'신호 ID rfp-{A}-1-1'])
        rec = stored(self.db)[0]
        self.assertEqual((rec['s'], rec['side'], rec['status'], rec['agree'], rec['cloud']), (A, 1, 'open', False, None))
        st = live.status()
        self.assertEqual(set(st), {'ready', 'checked', 'checked_after_ms', 'error', 'bars', 'trained_through', 'reason'})
        self.assertEqual((st['ready'], st['error'], st['reason'], st['bars']), (True, '', '', 61))
        self.assertEqual(st['trained_through'], rf_plus.load_model().cfg['trained']['through'])

    async def test_alert_needs_switches_and_a_bar_closed_after_since(self):
        for change in (dict(telegram=False), dict(research_alerts={'rf': False}), dict(since=A + M)):
            with self.subTest(change):
                db = live_db(); self.addCleanup(db.close)
                for s in range(A - 40 * M, A + M, M):
                    put(db, s)
                e = engine(db); e.last = A + M + 1000
                live = rf_plus.Live(change.pop('since', A), 'XYZUSDT', decide_fn=fixed({A: -1}))
                vars(e).update(change)
                await live.tick(e, lambda: A + M + 1000, when)
                self.assertEqual(len(stored(db)), 1)             # still kept for the chart and the table
                self.assertEqual(e.sent, [])

    async def test_cooldown_per_side(self):
        live = rf_plus.Live(0, 'XYZUSDT', decide_fn=fixed(lambda s: 1 if (s // M) % 2 == 0 else -1))
        await self.run_bars(live, A + M, A + 25 * M)
        got = [((r['s'] - A) // M, r['side']) for r in stored(self.db)]
        first = 1 if (A // M) % 2 else -1
        self.assertEqual(got, [(1, first), (2, -first), (11, first), (12, -first), (21, first), (22, -first)])
        self.assertEqual(len(self.e.sent), 6)

    async def test_guards(self):
        t = A + M + 1000
        calls = []
        fn = fixed({A: 1})
        live = rf_plus.Live(0, 'XYZUSDT', decide_fn=lambda rows: calls.append(1) or fn(rows))
        for change in (dict(connected=False), dict(ack=False)):
            vars(self.e).update(change)
            await self.tick(live, t)
            vars(self.e).update(connected=True, ack=True)
        self.e.last = t - 30000
        await live.tick(self.e, lambda: t, when)                  # stale price feed
        self.assertEqual((calls, live.checked, live.reason), ([], None, '시세 연결 대기'))
        self.assertFalse(live.status()['ready'])
        self.db.execute("UPDATE candles SET source='rest' WHERE s=?", (A,))
        await self.tick(live, t)                                  # young bar that the websocket did not confirm
        self.assertEqual(calls, [])
        self.db.execute('DELETE FROM candles WHERE s=?', (A - 12 * M,))
        await self.tick(live, A + M + 16000)
        self.assertEqual((calls, live.checked), ([], None))
        self.assertIn('빠진 봉', live.reason)
        put(self.db, A - 12 * M)
        self.db.execute('DELETE FROM candles WHERE s=?', (A,))
        await self.tick(live, A + M + 17000)                      # newest closed bar not stored yet
        self.assertEqual((calls, live.reason), ([], '최신 확정봉 수신 대기'))
        put(self.db, A, source='rest')
        await self.tick(live, A + M + 18000)                      # old enough: a recovered bar counts
        self.assertEqual((calls, live.checked, len(stored(self.db))), ([1], A, 1))
        self.assertTrue(live.status()['ready'])

    async def test_slow_calculation_is_dropped(self):
        live = rf_plus.Live(0, 'XYZUSDT', decide_fn=fixed({A: 1}))
        clock = iter((A + M + 1000, A + 2 * M + 5))
        self.e.last = A + 2 * M
        await live.tick(self.e, lambda: next(clock), when)
        self.assertEqual((stored(self.db), self.e.sent, live.checked), ([], [], None))

    async def test_cloud_mark_only_on_agreement(self):
        for s in range(A - 60 * M, A + 30 * M, M):
            put(self.db, s)
            if s < A + 10 * M or s >= A + 15 * M:                 # the cloud evidence is 3 bars old at A+12
                put_flow(self.db, s, 9.0, 1.0)                    # buyers dominate -> cloud points up
        live = rf_plus.Live(0, 'XYZUSDT', decide_fn=fixed({A: 1, A + 2 * M: -1, A + 12 * M: 1, A + 24 * M: 1}))
        for j in (0, 2, 12, 24):
            await self.tick(live, A + (j + 1) * M + 1000)
        recs = stored(self.db)
        self.assertEqual([r['agree'] for r in recs], [True, False, False, True])
        self.assertEqual(recs[0]['cloud'], dict(s=A, side=1))
        self.assertEqual(recs[1]['cloud'], dict(s=A + 2 * M, side=1))
        self.assertIsNone(recs[2]['cloud'])
        marked = self.e.sent[0][1].splitlines()
        self.assertEqual(marked[:4], ['🟢 LONG (롱) · XYZUSDT · 1분', rf_plus.CLOUD_MARK, '☁️ 선행 구름도 같은 방향 · 특별 신호', 'T100 · 확정봉'])
        self.assertEqual(len(marked), 11)
        for _, body in self.e.sent[1:3]:
            self.assertNotIn('구름', body)
        self.assertEqual(self.e.sent[3][1].splitlines()[1], rf_plus.CLOUD_MARK)
        self.assertEqual([c['agree'] for c in live.chart(self.db, A, A + 30 * M)], [True, False, False, True])

    async def test_cloud_failure_does_not_block_the_signal(self):
        self.db.execute('DROP TABLE flow1200')
        live = rf_plus.Live(0, 'XYZUSDT', decide_fn=fixed({A: 1}))
        await self.tick(live, A + M + 1000)
        rec = stored(self.db)[0]
        self.assertEqual((rec['agree'], rec['cloud'], rec['cloud_error']), (False, None, '선행 구름 확인 실패'))
        self.assertEqual(len(self.e.sent), 1)
        self.assertNotIn('구름', self.e.sent[0][1])
        self.assertEqual((live.error, live.cloud_error), ('', '선행 구름 확인 실패'))

    async def test_missing_model_is_an_error_not_a_crash(self):
        live = rf_plus.Live(0, 'XYZUSDT')
        with patch.object(rf_plus, 'load_model', side_effect=OSError('no file')) as load:
            await self.tick(live, A + M + 1000)
            await self.tick(live, A + M + 4000)
            self.assertEqual(load.call_count, 1)                  # one try a minute
            st = live.status()
            self.assertEqual((st['ready'], st['error'], live.checked), (False, '모델 파일을 불러오지 못함', None))
            self.assertEqual(stored(self.db), [])

    async def test_warmup_with_the_real_model(self):
        live = rf_plus.Live(0, 'XYZUSDT')
        await self.tick(live, A + M + 1000)
        st = live.status()
        self.assertEqual((st['ready'], st['error'], st['checked'], st['reason']), (False, '', A, '데이터 준비 중 (61/1501봉)'))
        self.assertEqual(stored(self.db), [])

    async def test_real_model_signal_end_to_end(self):
        db = live_db(); self.addCleanup(db.close)
        rows = make_rows(rf_plus.WARMUP + 200)
        db.executemany('INSERT INTO candles(tf,s,o,h,l,c,v,buy,sell,flow_ok,source) VALUES(1,:s,:o,:h,:l,:c,:v,:buy,:sell,:flow_ok,:source)', rows)
        e = engine(db, 'ETHUSDT')
        base = rf_plus.load_model()
        model = rf_plus.Model(base.booster, dict(base.cfg, thr_fallback=1e-12))     # every scored bar signals
        live = rf_plus.Live(0, 'ETHUSDT', model=model)
        t = rows[-1]['s'] + M + 2000
        e.last = t
        await live.tick(e, lambda: t, when)
        rec, = stored(db)
        want = rf_plus.decide(model, rows)
        self.assertEqual((rec['s'], rec['side'], rec['entry']), (rows[-1]['s'], want['side'], rows[-1]['c']))
        self.assertAlmostEqual(rec['tp'], rec['entry'] + rec['side'] * 3 * rec['atr'])
        self.assertAlmostEqual(rec['sl'], rec['entry'] - rec['side'] * 3 * rec['atr'])
        self.assertIn('· ETHUSDT · 1분', e.sent[0][1].splitlines()[0])
        self.assertEqual(live.status()['bars'], len(rows))

    async def test_outcomes_and_report(self):
        sides = {A: 1, A + M: -1, A + 12 * M: 1, A + 15 * M: -1}
        live = rf_plus.Live(0, 'XYZUSDT', decide_fn=fixed(sides))
        bars = {A + 3 * M: dict(h=103.5), A + 52 * M: dict(h=101.2, c=101.0)}
        with patch.object(rf_plus, 'cloud_side', side_effect=lambda db, rows, s, at: dict(s=s, side=1)):
            await self.tick(live, A + M + 1000)
            await self.run_bars(live, A + M, A + 2 * M, bars=bars)
            self.assertEqual([r['status'] for r in stored(self.db)], ['open', 'open'])
            await self.run_bars(live, A + 3 * M, A + 53 * M, bars=bars)
        recs = stored(self.db)
        self.assertEqual([(r['status'], r['exit_s']) for r in recs],
                         [('tp', A + 3 * M), ('sl', A + 3 * M), ('time', A + 52 * M), ('open', None)])
        self.assertEqual([r['agree'] for r in recs], [True, False, True, False])
        for r, pnl in zip(recs, (3.0, -3.0, 1.0)):
            self.assertAlmostEqual(r['pnl'], pnl)
        now = A + 54 * M + 1000
        rep = rf_plus.report(self.db, now)
        self.assertEqual((rep['fee'], rep['exits'], rep['past']), (0.064, [3, 3, 40], rf_plus.load_model().cfg['past_test']))
        self.assertEqual(set(rep['periods']), {'day', 'week', 'all'})
        day = rep['periods']['day']
        self.assertEqual(day['since'], now - 86_400_000)
        self.assertEqual([(r['group'], r['side']) for r in day['rows']],
                         [(g, s) for g in ('all', 'cloud', 'other') for s in (0, 1, -1)])
        row = {(r['group'], r['side']): r for r in day['rows']}
        both = row['all', 0]
        self.assertEqual([both[k] for k in ('n', 'wins', 'tp', 'sl', 'time', 'open', 'unverified')], [3, 2, 1, 1, 1, 1, 0])
        self.assertAlmostEqual(both['win'], 2 / 3)
        self.assertAlmostEqual(both['mean_gross'], 1 / 3)
        self.assertAlmostEqual(both['mean_net'], 1 / 3 - 0.064)
        cloud = row['cloud', 1]
        self.assertEqual((cloud['n'], cloud['wins'], cloud['win']), (2, 2, 1.0))
        self.assertAlmostEqual(cloud['mean_gross'], 2.0)
        self.assertAlmostEqual(cloud['mean_net'], 2.0 - 0.064)
        self.assertEqual((row['cloud', -1]['n'], row['cloud', -1]['win'], row['cloud', -1]['mean_net']), (0, None, None))
        short = row['other', -1]
        self.assertEqual((short['n'], short['wins'], short['win'], short['open']), (1, 0, 0.0, 1))
        self.assertAlmostEqual(short['mean_gross'], -3.0)
        self.assertEqual(row['all', -1], dict(short, group='all'))
        later = rf_plus.report(self.db, now + 2 * 86_400_000)
        self.assertEqual(later['periods']['day']['rows'][0]['n'], 0)
        self.assertIsNone(later['periods']['day']['rows'][0]['win'])
        self.assertEqual(later['periods']['week']['rows'][0]['n'], 3)
        self.assertEqual(later['periods']['all']['rows'][0]['n'], 3)
        self.assertEqual(later['periods']['all']['since'], A + M)
        chart = live.chart(self.db, A + M, A + 13 * M)
        self.assertEqual([c['s'] for c in chart], [A + M, A + 12 * M])
        self.assertEqual(chart[0], dict(s=A + M, side=-1, entry=100.0, tp=97.0, sl=103.0, agree=False, status='sl',
                                        exit_s=A + 3 * M, pnl=chart[0]['pnl']))

    async def test_unverified_after_window_and_grace_and_restart_resumes(self):
        live = rf_plus.Live(0, 'XYZUSDT', decide_fn=fixed({A: 1}))
        await self.tick(live, A + M + 1000)
        for s in range(A + M, A + 41 * M, M):
            if s != A + 5 * M:                                    # one minute never arrives
                put(self.db, s)
        self.e.connected = False                                  # outcomes do not depend on the price feed
        restarted = rf_plus.Live(0, 'XYZUSDT', decide_fn=fixed({}))
        deadline = A + 51 * M
        await self.tick(restarted, deadline - 1)
        self.assertEqual(stored(self.db)[0]['status'], 'open')
        await self.tick(restarted, deadline)
        rec = stored(self.db)[0]
        self.assertEqual((rec['status'], rec['pnl'], rec['exit_s']), ('unverified', None, A + 5 * M))
        row = rf_plus.report(self.db, deadline)['periods']['all']['rows'][0]
        self.assertEqual((row['n'], row['unverified'], row['win']), (0, 1, None))

    async def test_late_candle_inside_grace_settles(self):
        live = rf_plus.Live(0, 'XYZUSDT', decide_fn=fixed({A: 1}))
        await self.tick(live, A + M + 1000)
        for s in range(A + M, A + 41 * M, M):
            if s != A + 5 * M:
                put(self.db, s)
        await self.tick(live, A + 45 * M)
        self.assertEqual(stored(self.db)[0]['status'], 'open')
        put(self.db, A + 5 * M, source='rest')
        await self.tick(live, A + 46 * M)
        rec = stored(self.db)[0]
        self.assertEqual((rec['status'], rec['exit_s']), ('time', A + 40 * M))
        self.assertAlmostEqual(rec['pnl'], 0.0)

    def test_report_empty(self):
        rep = rf_plus.report(self.db, A)
        self.assertEqual(len(rep['periods']['all']['rows']), 9)
        self.assertIsNone(rep['periods']['all']['since'])
        self.assertTrue(all(r['n'] == 0 and r['win'] is None for p in rep['periods'].values() for r in p['rows']))

    def test_key_is_range_scannable(self):
        self.assertEqual(rf_plus.KEY, 'rfp:')
        self.db.executemany('INSERT INTO meta922 VALUES(?,?)', [('rfo:x', '{}'), ('rfp_last', '{}'), ('rfq', '{}')])
        self.assertEqual(rf_plus.report(self.db, A)['periods']['all']['rows'][0]['open'], 0)


if __name__ == '__main__':
    unittest.main()
