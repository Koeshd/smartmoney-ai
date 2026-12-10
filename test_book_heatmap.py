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
    def test_bins_usd(self):
        c0 = round(2000 / bh.BIN)
        v = bh.bin_book(book(), c0)
        self.assertAlmostEqual(v[bh.HALF - 10], 1995 * 100, places=0)
        self.assertAlmostEqual(v[bh.HALF + 10], 2005 * 50, places=0)
        self.assertEqual(len(v), 2 * bh.HALF + 1)


class PayloadTest(unittest.TestCase):
    def setUp(self):
        self.now = 1_800_000_000.0
        self.h = bh.Heatmap(clock=lambda: self.now)
        t0 = int(self.now * 1000) - 600_000
        for i in range(60):
            self.h.add_column(t0 + i * 10_000, {'okx': book(2000 + i * 0.5), 'spot': book(2000 + i * 0.5)})

    def test_roundtrip_and_shift(self):
        p = self.h.payload(minutes=30)
        self.assertEqual(len(p['cols']), 60)
        last = p['cols'][-1]
        q = base64.b64decode(last['q'])
        self.assertEqual(len(q), p['rows'])
        row = round((2029.5 - 5) / bh.BIN) - last['lo']   # biggest bid wall of the last column
        self.assertEqual(max(q), q[row])
        self.assertEqual(last['v'], ['okx', 'spot'])

    def test_since_and_venue_filter(self):
        p = self.h.payload(minutes=30)
        t = p['cols'][-5]['t']
        inc = self.h.payload(minutes=30, since=t, vmax=p['vmax'])
        self.assertEqual(len(inc['cols']), 4)
        self.assertEqual(inc['vmax'], p['vmax'])
        only = self.h.payload(minutes=30, venues=['bybit'])
        self.assertEqual(only['cols'], [])   # no bybit columns collected

    def test_bucket_merge(self):
        p = self.h.payload(minutes=120)  # 30 s buckets
        self.assertEqual(p['step'], 30)
        self.assertEqual(len(p['cols']), 20)

    def test_candles(self):
        self.h.add_candles({'code': '0', 'data': [[str(int(self.now * 1000) - 60_000), '1', '2', '0.5', '1.5', '10', '7', '0', '1']]})
        self.assertEqual(self.h.payload(minutes=30)['candles'][0][1:], [1.0, 2.0, 0.5, 1.5, 7.0])
        self.h.add_candles({'code': '50011'})

    def test_backfill_kept(self):
        now = int(self.now * 1000)
        self.h.add_candles({'code': '0', 'data': [[str(now - i * 60_000), '1', '2', '0.5', '1.5', '10', '7'] for i in range(300)]})
        self.h.add_candles({'code': '0', 'data': [[str(now), '1', '2', '0.5', '1.5', '10', '7']]})
        self.assertEqual(len(self.h.candles), 300)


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
