import asyncio, base64, unittest
import book_heatmap as bh
from aiohttp.test_utils import TestClient, TestServer
from aiohttp import web


def book(mid=2000.0):
    return [(mid - 0.5, 10.0), (mid - 5, 100.0)], [(mid + 0.5, 10.0), (mid + 5, 50.0)]


class ParseTest(unittest.TestCase):
    def test_venues(self):
        by = {'retCode': 0, 'result': {'b': [['1999.9', '2']], 'a': [['2000.1', '3']]}}
        ok = {'code': '0', 'data': [{'bids': [['1999.9', '20', '0', '1']], 'asks': [['2000.1', '30', '0', '1']]}]}
        sp = {'bids': [['1999.9', '2']], 'asks': [['2000.1', '3']]}
        self.assertEqual(bh.parse('bybit', by), ([(1999.9, 2.0)], [(2000.1, 3.0)]))
        b, a = bh.parse('okx', ok)
        self.assertAlmostEqual(b[0][1], 2.0); self.assertAlmostEqual(a[0][1], 3.0)
        self.assertEqual(bh.parse('spot', sp)[1], [(2000.1, 3.0)])

    def test_rejects_bad(self):
        self.assertIsNone(bh.parse('bybit', {'retCode': 10001}))
        self.assertIsNone(bh.parse('okx', {'code': '1'}))
        self.assertIsNone(bh.parse('spot', {'bids': [['2001', '1']], 'asks': [['2000', '1']]}))  # crossed
        self.assertIsNone(bh.parse('spot', {'bids': [], 'asks': []}))
        self.assertIsNone(bh.parse('spot', 'html'))


class RestingTest(unittest.TestCase):
    def test_size_inside_a_price_range(self):
        clock = [1000.]
        heat = bh.Heatmap(clock=lambda: clock[0])
        self.assertIsNone(heat.resting(1990, 2000))
        heat.add_column(1_000_000, dict(bybit=book(), okx=book()))
        got = heat.resting(1994.5, 1995.5)                       # the 100 ETH bid of both venues sits at 1995
        self.assertAlmostEqual(got['bid'], 200.)
        self.assertAlmostEqual(got['ask'], 0.)
        self.assertAlmostEqual(got['bid_x'], 200 / 3 / 110)      # three rows, against the average filled bid row
        self.assertIsNone(heat.resting(2500, 2600))              # off the recorded rows
        clock[0] += 120
        self.assertIsNone(heat.resting(1994.5, 1995.5))          # the newest column is too old


class BinTest(unittest.TestCase):
    def test_bins_sides(self):
        c0 = round(2000 / bh.BIN)
        bids, asks = bh.bin_book(book(), c0)
        self.assertAlmostEqual(bids[bh.HALF - 10], 100.0)
        self.assertAlmostEqual(asks[bh.HALF + 10], 50.0)
        self.assertEqual(asks[bh.HALF - 10], 0.0)
        self.assertEqual(len(bids), 2 * bh.HALF + 1)

    def test_encode_roundtrip(self):
        out = bh.decode(bh.encode([0.0, 7.65, 0.0, 1.0], [0.0, 0.0, 860.0, 3.0]))
        self.assertEqual(out[0], (0.0, False))
        self.assertAlmostEqual(out[1][0], 7.65, delta=7.65 * 0.001); self.assertFalse(out[1][1])
        self.assertAlmostEqual(out[2][0], 860, delta=0.5); self.assertTrue(out[2][1])
        self.assertAlmostEqual(out[3][0], 4.0, delta=0.01); self.assertTrue(out[3][1])


class PayloadTest(unittest.TestCase):
    def setUp(self):
        self.now = 1_800_000_000.0
        self.h = bh.Heatmap(clock=lambda: self.now)
        t0 = int(self.now * 1000) - 600_000
        for i in range(60):
            self.h.add_column(t0 + i * 10_000, {'okx': book(2000 + i * 0.5), 'spot': book(2000 + i * 0.5)})

    def test_roundtrip_and_shift(self):
        p = self.h.payload(minutes=30, step=10)
        self.assertEqual(len(p['cols']), 60)
        last = p['cols'][-1]
        rows = bh.decode(last['q'])
        self.assertEqual(len(rows), p['rows'])
        bid = round((2029.5 - 5) / bh.BIN) - last['lo']
        ask = round((2029.5 + 5) / bh.BIN) - last['lo']
        self.assertAlmostEqual(rows[bid][0], 200.0, delta=0.2)   # 100 ETH on each of two venues, summed
        self.assertFalse(rows[bid][1]); self.assertTrue(rows[ask][1])
        self.assertEqual(last['v'], ['okx', 'spot'])

    def test_bucket_average_and_cache(self):
        p = self.h.payload(minutes=30, step=60)
        self.assertEqual(p['step'], 60)
        self.assertLessEqual(len(p['cols']), 11)
        first = p['cols'][1]
        again = self.h.payload(minutes=30, step=60)['cols'][1]
        self.assertEqual(first, again)
        self.assertTrue(self.h._cache)

    def test_since_and_venue_filter(self):
        p = self.h.payload(minutes=30, step=10)
        t = p['cols'][-5]['t']
        inc = self.h.payload(minutes=30, since=t, step=10)
        self.assertEqual([c['t'] for c in inc['cols']], [c['t'] for c in p['cols'][-5:]])
        self.assertEqual(self.h.payload(minutes=30, venues=['bybit'])['cols'], [])

    def test_candles(self):
        self.h.add_candles({'code': '0', 'data': [[str(int(self.now * 1000) - 60_000), '1', '2', '0.5', '1.5', '10', '7', '0', '1']]})
        self.assertEqual(self.h.payload(minutes=30)['candles'][0][1:], [1.0, 2.0, 0.5, 1.5, 7.0])
        self.h.add_candles({'code': '50011'})

    def test_backfill_kept(self):
        now = int(self.now * 1000)
        self.h.add_candles({'code': '0', 'data': [[str(now - i * 60_000), '1', '2', '0.5', '1.5', '10', '7'] for i in range(300)]})
        self.h.add_candles({'code': '0', 'data': [[str(now), '1', '2', '0.5', '1.5', '10', '7']]})
        self.assertEqual(len(self.h.candles), 300)


class WsTest(unittest.TestCase):
    def test_snapshot_delta(self):
        h = bh.Heatmap()
        self.assertIsNone(h.ws_book())
        self.assertFalse(h.apply_ws({'success': True, 'op': 'subscribe'}))
        h.apply_ws({'topic': bh.BYBIT_TOPIC, 'type': 'snapshot', 'data': {'b': [['1999.9', '2'], ['1999', '5']], 'a': [['2000.1', '3']]}})
        h.apply_ws({'topic': bh.BYBIT_TOPIC, 'type': 'delta', 'data': {'b': [['1999', '0'], ['1998', '1']], 'a': [['2000.2', '4']]}})
        bids, asks = h.ws_book()
        self.assertEqual(sorted(bids), [(1998.0, 1.0), (1999.9, 2.0)])
        self.assertEqual(sorted(asks), [(2000.1, 3.0), (2000.2, 4.0)])
        h.ws_at -= 60
        self.assertIsNone(h.ws_book())


class GapTest(unittest.TestCase):
    def build(self, after):
        now = 1_800_000_000_000
        h = bh.Heatmap(clock=lambda: now / 1000)
        t0 = now - 60_000 * (40 + len(after))
        rows = [[2000, 2000.5, 1999.5, 2000, 10] for _ in range(30)]
        rows += [[2000, 2000.4, 1999.5, 1999.8, 10],    # a: low 1999.5
                 [1999.8, 1999.9, 1994.9, 1995, 40],     # displacement
                 [1995, 1997, 1994, 1996, 12]]           # c: high 1997 -> bear gap 1997..1999.5
        rows += after
        data = [[str(t0 + i * 60_000), *map(str, r[:4]), '0', str(r[4])] for i, r in enumerate(rows)]
        h.add_candles({'code': '0', 'data': data})
        return h, t0 + 31 * 60_000

    def test_bear_gap_fill_and_hold(self):
        h, tm = self.build([[1996, 1998, 1995.5, 1997.5, 10], [1997.5, 1997.8, 1996, 1996.5, 10]] + [[1996.5, 1997, 1996, 1996.5, 10]] * 8)
        h.add_spot_klines([[tm, '0', '0', '0', '0', '40', 0, 0, 0, '10']])   # taker buy 10 of 40 -> sell 30
        g = [x for x in h.gaps() if x['t'] == tm][0]
        self.assertEqual((g['kind'], g['lo'], g['hi']), ('bear', 1997.0, 1999.5))
        self.assertAlmostEqual(g['fill'], 0.4)
        self.assertEqual(g['status'], 'held')
        self.assertAlmostEqual(g['net'], 0.5); self.assertAlmostEqual(g['delta'], -20); self.assertEqual(g['src'], 'spot')
        self.assertIsNone(g['poc'])
        self.assertTrue(0 <= g['score'] <= 100)

    def test_broken(self):
        h, tm = self.build([[1996, 2000, 1995.5, 1999.9, 10]] + [[1999.9, 2000, 1999.5, 1999.8, 10]] * 8)
        g = [x for x in h.gaps() if x['t'] == tm][0]
        self.assertEqual(g['status'], 'broken'); self.assertEqual(g['fill'], 1.0)

    def test_bybit_footprint(self):
        h, tm = self.build([[1996.5, 1997, 1996, 1996.5, 10]] * 10)
        msg = lambda ts, side, v, p: {'topic': bh.TRADE_TOPIC, 'data': [{'T': ts, 'S': side, 'v': str(v), 'p': str(p)}]}
        h.apply_trades(msg(tm - 1000, 'Buy', 1, 2000), new_span=True)
        h.apply_trades(msg(tm + 5000, 'Sell', 30, 1996.4))
        h.apply_trades(msg(tm + 9000, 'Buy', 5, 1998))
        h.apply_trades(msg(tm + 61_000, 'Buy', 1, 1995))
        g = [x for x in h.gaps() if x['t'] == tm][0]
        self.assertEqual(g['src'], 'bybit'); self.assertAlmostEqual(g['delta'], -25); self.assertEqual(g['poc'], 1996.5)
        self.assertFalse(h.recorded(tm + 60_000))   # no trade after that minute yet


class FlowTest(unittest.TestCase):
    def test_imbalance_column(self):
        now = 1_800_000_000.0
        h = bh.Heatmap(clock=lambda: now)
        bids = [(1999.5, 30.0), (1990.0, 500.0)]          # 1990 is outside +-0.5% of 2000? no: 0.5% = 10 -> inside
        asks = [(2000.5, 10.0), (2020.0, 999.0)]          # 2020 is outside the band
        h.add_column(int(now * 1000), {'okx': (bids, asks)})
        ib = h.payload(minutes=30, step=10)['cols'][-1]['ib']
        self.assertAlmostEqual(ib, (530 - 10) / 540, places=3)

    def test_flow_bar_sources(self):
        now = 1_800_000_030_000
        h = bh.Heatmap(clock=lambda: now / 1000)
        m0 = now // 60_000 * 60_000 - 180_000
        h.add_spot_klines([[m0, 0, 0, 0, 0, '10', 0, 0, 0, '7'], [m0 + 60_000, 0, 0, 0, 0, '10', 0, 0, 0, '2']])
        msg = lambda ts, side, v: {'topic': bh.TRADE_TOPIC, 'data': [{'T': ts, 'S': side, 'v': str(v), 'p': '2000'}]}
        h.apply_trades(msg(m0 + 59_000, 'Buy', 1), new_span=True)
        h.apply_trades(msg(m0 + 61_000, 'Sell', 4))
        h.apply_trades(msg(m0 + 125_000, 'Buy', 3))
        h.apply_trades(msg(now - 1000, 'Buy', 2))
        h.ws_at = now / 1000
        bars = {b[0]: b for b in h.flow_bars(m0)}
        self.assertEqual(bars[m0][3], 's'); self.assertAlmostEqual(bars[m0][1], 4.0)      # spot: 2*7-10
        self.assertEqual(bars[m0 + 60_000][1:], [-4.0, 4.0, 'b'])                        # whole minute recorded
        self.assertEqual(bars[now // 60_000 * 60_000][3], 'p')                           # forming minute


class PersistTest(unittest.TestCase):
    def test_save_load_roundtrip_and_window(self):
        import tempfile, os
        now = 1_800_000_000.0
        h = bh.Heatmap(clock=lambda: now)
        t0 = int(now * 1000)
        h.add_column(t0 - 7 * 3600_000, {'okx': book()})      # older than six hours: dropped on load
        h.add_column(t0 - 60_000, {'okx': book(), 'spot': book(2001)})
        h.add_candles({'code': '0', 'data': [[str(t0 - 120_000), '1', '2', '0.5', '1.5', '0', '7']]})
        h.apply_trades({'topic': bh.TRADE_TOPIC, 'data': [{'T': t0 - 90_000, 'S': 'Buy', 'v': '2', 'p': '2000'}]}, new_span=True)
        h.add_spot_klines([[t0 - 180_000, 0, 0, 0, 0, '10', 0, 0, 0, '7']])
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'hm', 'state.pkl.gz')
            self.assertTrue(h.save(path))
            g = bh.Heatmap(clock=lambda: now)
            self.assertEqual(g.load(path), 1)
            self.assertEqual(g.payload(minutes=30, step=10)['cols'], h.payload(minutes=30, step=10)['cols'])
            self.assertEqual(g.candles, h.candles); self.assertEqual(g.flow, h.flow)
            self.assertEqual(g.spot_delta, h.spot_delta); self.assertEqual(g.rec, h.rec)
            self.assertEqual(bh.Heatmap().load(os.path.join(d, 'missing.gz')), 0)

    def test_refuses_objects(self):
        import gzip, pickle, tempfile, os
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'bad.gz')
            with open(path, 'wb') as fh:
                fh.write(gzip.compress(pickle.dumps({'v': 1, 'cols': [os.getcwd]})))
            self.assertEqual(bh.Heatmap().load(path), 0)


class RouteTest(unittest.TestCase):
    def test_routes(self):
        import app as site
        async def go():
            a = web.Application()
            h = bh.Heatmap()
            h.add_column(int(h.clock() * 1000), {'spot': book()})
            site.add_heatmap(a, run=False, heat=h)
            async with TestClient(TestServer(a)) as c:
                r = await c.get('/heatmap'); self.assertEqual(r.status, 200)
                self.assertIn('호가 히트맵', await r.text())
                r = await c.get('/api/heatmap?minutes=abc&venues=spot,evil&since=x')
                d = await r.json()
                self.assertEqual(len(d['cols']), 1)
                self.assertIn('bybit', d['sources'])
                r = await c.get('/btc/heatmap'); self.assertEqual(r.status, 200)
                page = await r.text()
                self.assertIn('BTC 호가 히트맵', page)
                self.assertIn('href="/heatmap">ETH<', page)
                self.assertNotIn('/eth/api/smc-lux', page)
                self.assertNotIn('__HEAT_NAV__', page)
                d = await (await c.get('/btc/api/heatmap')).json()
                self.assertEqual(d['coin'], 'BTC'); self.assertEqual(d['bin'], 10.0)
                self.assertNotIn('ai', d)
        asyncio.run(go())


class SnapshotBinTest(unittest.TestCase):
    def test_snapshot_of_another_row_size_is_not_restored(self):
        h = bh.Heatmap(market=bh.BTC_MARKET)
        h.add_column(int(h.clock() * 1000), {'spot': book(50000.)})
        snap = h.snapshot()
        self.assertEqual(bh.Heatmap(market=bh.BTC_MARKET).restore(snap), 1)
        self.assertEqual(bh.Heatmap(market=bh.BTC_MARKET).restore(dict(snap, bin=5.0)), 0)
        self.assertEqual(bh.Heatmap().restore(snap), 0)
        old = bh.Heatmap(); old.add_column(int(old.clock() * 1000), {'spot': book()})
        legacy = old.snapshot(); del legacy['bin']
        self.assertEqual(bh.Heatmap().restore(legacy), 1)          # snapshots written before the field are ETH rows


if __name__ == '__main__':
    unittest.main()
