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
        asyncio.run(go())


if __name__ == '__main__':
    unittest.main()
