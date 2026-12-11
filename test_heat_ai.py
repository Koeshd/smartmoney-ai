import os, random, tempfile, unittest
import book_heatmap as bh
import heat_ai as ai


def sim(minutes, seed=1, clock=None):
    """Synthetic market where order-book imbalance leads the next bars."""
    rnd = random.Random(seed)
    st = dict(now=1_800_000_000.0)
    h = bh.Heatmap(clock=lambda: st['now'])
    b = ai.Brain(clock=lambda: st['now'])
    price = 2000.0; drift = 0.0
    t0 = int(st['now'] * 1000) // 60_000 * 60_000
    for i in range(minutes):
        m = t0 + i * 60_000
        tilt = rnd.choice((-1, 0, 1)) if i % 20 == 0 else drift
        drift = tilt
        bid_q, ask_q = (300.0, 100.0) if tilt > 0 else (100.0, 300.0) if tilt < 0 else (150.0, 150.0)
        bk = ([(price - 0.5, bid_q), (price - 3, bid_q)], [(price + 0.5, ask_q), (price + 3, ask_q)])
        h.add_column(m + 30_000, {'okx': bk})
        o = price; price += tilt * 0.6 + rnd.gauss(0, 1.0)
        h.candles[m] = [o, max(o, price) + 0.3, min(o, price) - 0.3, price, 10 + rnd.random()]
        h.spot_delta[m] = (tilt * 3 + rnd.gauss(0, 2), 12.0)
        for k in [k for k in h.candles if k < m - 300 * 60_000]:
            del h.candles[k]
        st['now'] = (m + 60_000) / 1000 + 5
        b.tick(h)
    return h, b, st


class OutcomeTest(unittest.TestCase):
    def test_take_stop_and_timeout(self):
        c = {0: [100, 100, 100, 100, 1]}
        for j in range(1, ai.H + 1):
            c[j * 60_000] = [100, 100.5, 99.5, 100.2, 1]
        self.assertEqual(ai.outcome(c, 0, 100.0, 1.0), (0.2, -0.2))       # never touched: exit at 30th close
        c[5 * 60_000] = [100, 102.5, 99.9, 102, 1]
        self.assertEqual(ai.outcome(c, 0, 100.0, 1.0), (2.0, -2.0))       # +2 ATR hit first
        c[3 * 60_000] = [100, 102.5, 97.5, 100, 1]
        self.assertEqual(ai.outcome(c, 0, 100.0, 1.0), (-2.0, -2.0))      # both in one bar: stop for both
        del c[ai.H * 60_000]
        self.assertIsNone(ai.outcome(c, 0, 100.0, 1.0))


class BrainTest(unittest.TestCase):
    def test_rows_labels_training_and_scoring(self):
        old = ai.MIN_TRAIN
        ai.MIN_TRAIN = 500
        try:
            h, b, st = sim(700)
            self.assertGreater(len(b.rows), 600)
            row = next(iter(b.rows.values()))
            self.assertEqual(len(row[0]), len(ai.FEATURES))
            self.assertIsNotNone(row[3])                      # early rows are labeled
            self.assertTrue(b.due())
            rows = b.training_rows()
            self.assertTrue(all(m + (ai.H + 1) * 60_000 <= st['now'] * 1000 for m, _, _ in rows))
            b.adopt(ai.train(rows))
            v = b.view()
            self.assertTrue(v['ready']); self.assertGreater(v['model']['auc'], 0.6)   # planted signal is learnt
            self.assertFalse(b.due())
            # keep running: predictions, one position at a time, then scoring
            t0 = max(h.candles) + 60_000; price = h.candles[t0 - 60_000][3]
            rnd = random.Random(5)
            for i in range(200):
                m = t0 + i * 60_000; tilt = 1 if (i // 20) % 2 == 0 else -1
                bq, aq = (300.0, 100.0) if tilt > 0 else (100.0, 300.0)
                h.add_column(m + 30_000, {'okx': ([(price - 0.5, bq), (price - 3, bq)], [(price + 0.5, aq), (price + 3, aq)])})
                o = price; price += tilt * 0.6 + rnd.gauss(0, 1.0)
                h.candles[m] = [o, max(o, price) + 0.3, min(o, price) - 0.3, price, 11.0]
                h.spot_delta[m] = (tilt * 3.0, 12.0)
                st['now'] = (m + 60_000) / 1000 + 5
                b.tick(h)
            sig = b.signals
            self.assertTrue(sig)
            for a, c in zip(sig, sig[1:]):
                self.assertGreaterEqual(c['m'] - a['m'], ai.H * 60_000)
            v = b.view()
            self.assertGreater(v['score']['live']['all']['n'], 0)
            s = v['score']['live']['all']
            self.assertAlmostEqual(s['net'], round(s['gross'] - ai.FEE, 4), places=3)
            self.assertIsNotNone(v['last']['reads']['live']['p'])
        finally:
            ai.MIN_TRAIN = old

    def test_persist(self):
        h, b, st = sim(80)
        b.signals.append(dict(m=1, kind='live', side='long', p=0.7, close=2000.0, atr=1.0, ver=1, level=False, gross=0.1))
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, 'ai.pkl.gz')
            self.assertTrue(b.save(p))
            b2 = ai.Brain(clock=lambda: st['now'])
            self.assertEqual(b2.load(p), len(b.rows))
            self.assertEqual(b2.signals[0]['gross'], 0.1)
            with open(p, 'wb') as fh:
                import gzip, pickle
                fh.write(gzip.compress(pickle.dumps(dict(v=1, rows={}, signals=[os.path.join]))))
            self.assertEqual(ai.Brain().load(p), 0)


class AucTest(unittest.TestCase):
    def test_auc(self):
        self.assertEqual(ai._auc([0, 0, 1, 1], [0.1, 0.2, 0.8, 0.9]), 1.0)
        self.assertEqual(ai._auc([0, 1], [0.5, 0.5]), 0.5)




class BaseTest(unittest.TestCase):
    def test_base_model_signals(self):
        h, b, st = sim(10)
        b2 = ai.Brain(clock=lambda: st['now'])
        b2.base = ai.load_base()
        self.assertGreater(b2.base['hi'], 0.5); self.assertLess(b2.base['lo'], 0.5)
        h2, b3, st3 = sim(150)
        b3.rows.clear(); b3.base = b2.base
        m = max(h2.candles)
        st3['now'] = (m + 60_000) / 1000 + 5
        b3.base = dict(b2.base, hi=0.0)            # force a long so the path is exercised
        self.assertTrue(b3.tick(h2))
        r = b3.last['reads']['base']
        self.assertTrue(0 < r['p'] < 1); self.assertEqual(r['side'], 'long')
        self.assertEqual(b3.signals[-1]['kind'], 'base')
        self.assertEqual(b3.view()['score']['base']['open'], 1)
        self.assertEqual(b3.view()['base']['valid']['final'], '2026-09~11')


class TurnTest(unittest.TestCase):
    def bars(self):
        c = {}
        for i in range(90):
            c[i * 60_000] = [100, 100.5, 99.5, 100, 1]          # ATR about 1
        return c

    def test_crash_then_reversal_bar(self):
        c = self.bars(); m = 90 * 60_000
        for j, (o, h, l, cl) in enumerate([(100, 100.2, 96, 96.5), (96.5, 97, 90, 90.5), (90.5, 91, 86, 87), (87, 92, 86.8, 91.5)]):
            c[m + j * 60_000] = [o, h, l, cl, 5]
        self.assertIsNone(ai.turn(c, m + 2 * 60_000))            # still falling
        t = ai.turn(c, m + 3 * 60_000)
        self.assertEqual(t['side'], 'long'); self.assertEqual(t['extreme'], 86); self.assertGreater(t['move_atr'], 12)
        up = {k: [200 - v[0], 200 - v[2], 200 - v[1], 200 - v[3], v[4]] for k, v in c.items()}
        self.assertEqual(ai.turn(up, m + 3 * 60_000)['side'], 'short')

    def test_quiet_market_and_alert_text(self):
        c = self.bars()
        self.assertIsNone(ai.turn(c, 89 * 60_000))
        txt = ai.alert_text(dict(m=1, kind='turn', side='long', p=None, close=89.2, atr=2.0, extreme=86.0, move=14.5))
        self.assertIn('급락 14.5 ATR', txt); self.assertIn('🛑 손절가 85.20', txt); self.assertIn('🎯 목표가 93.20', txt)
        self.assertTrue(txt.startswith('🟢 LONG (롱) · ETHUSDT · 1분\n'))
        txt = ai.alert_text(dict(m=1, kind='base', side='short', p=0.41, close=100.0, atr=1.0, extreme=None, move=None))
        self.assertIn('숏 후보', txt); self.assertIn('41%', txt); self.assertIn('🛑 손절가 102.00', txt)
        self.assertTrue(txt.startswith('🔴 SHORT (숏) · ETHUSDT · 1분\n'))
