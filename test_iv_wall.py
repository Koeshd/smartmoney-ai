import asyncio, shutil, subprocess, unittest
from pathlib import Path
from types import SimpleNamespace
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
import iv_wall

HERE = Path(__file__).parent


class CalcTest(unittest.TestCase):
    @unittest.skipUnless(shutil.which('node'), 'node 가 없으면 계산 테스트를 건너뜀')
    def test_calculation_script(self):
        """The calculation lives in iv-wall-calc.js; its own tests run under Node."""
        run = subprocess.run(['node', '--test', str(HERE / 'test_iv_wall_calc.js')], capture_output=True, text=True, timeout=60)
        self.assertEqual(run.returncode, 0, run.stdout[-2000:] + run.stderr[-2000:])


class RouteTest(unittest.TestCase):
    def client(self, engines=None, service=None):
        a = web.Application()
        iv_wall.add_iv_wall(a, engines, service)
        return TestClient(TestServer(a))

    def test_page_and_script(self):
        async def go():
            async with self.client() as c:
                r = await c.get('/iv-wall'); self.assertEqual(r.status, 200)
                page = await r.text()
                self.assertIn('IV Wall 계산기', page)
                self.assertIn('IV Wall은 변동성을 이용한 통계적 예상 범위이며, 실제 가격 움직임이나 매매 승률을 보장하지 않습니다. '
                              '표시된 확률은 기간 종료 시점의 가격 위치에 대한 모델 추정치로, 장중 고점·저점이 구간을 벗어나지 않을 확률과는 다릅니다.', page)
                for field in ('symbol', 'price', 'vol', 'period', 'current'):      # every field has a connected label
                    self.assertIn(f'<label for="{field}">', page); self.assertIn(f'id="{field}"', page)
                r = await c.get('/assets/iv-wall-calc.js'); self.assertEqual(r.status, 200)
                self.assertIn('javascript', r.headers['Content-Type'])
                self.assertIn('1.645', await r.text())
        asyncio.run(go())

    def test_quote(self):
        clock = lambda: 1000.0
        btc = SimpleNamespace(connected=True, live=dict(price=48_500.5, ts=1000_000 - 2000))
        stale = SimpleNamespace(connected=True, live=dict(price=1500.0, ts=1000_000 - 60_000))
        service = iv_wall.QuoteService([iv_wall.engine_price_provider(dict(BTCUSDT=btc, ETHUSDT=stale), clock)])
        async def go():
            async with self.client(service=service) as c:
                d = await (await c.get('/api/iv-wall/quote?symbol=btcusdt')).json()
                self.assertEqual(d['price'], 48_500.5); self.assertIsNone(d['iv']); self.assertIn('직접 입력', d['iv_note'])
                d = await (await c.get('/api/iv-wall/quote?symbol=ETHUSDT')).json()
                self.assertIsNone(d['price']); self.assertIn('아직', d['price_note'])
                d = await (await c.get('/api/iv-wall/quote?symbol=NQ')).json()
                self.assertIsNone(d['price']); self.assertIn('지원하지 않습니다', d['price_note'])
                for bad in ('', '<script>', 'A' * 30, 'a b'):
                    self.assertEqual((await c.get('/api/iv-wall/quote', params=dict(symbol=bad))).status, 400)
        asyncio.run(go())

    def test_broken_provider_and_later_iv_source(self):
        async def broken(symbol): raise RuntimeError('down')
        async def iv(symbol): return iv_wall.Quote(iv=42.5, iv_source='테스트')
        async def go():
            d = await iv_wall.QuoteService([broken, iv]).lookup('NQ')
            self.assertEqual(d['iv'], 42.5); self.assertNotIn('iv_note', d); self.assertEqual(d['errors'], ['RuntimeError'])
        asyncio.run(go())

    def test_dvol(self):
        t = [1000.0]; calls = []
        async def fetch(currency, ms):
            calls.append(currency)
            if currency == 'ETH': raise asyncio.TimeoutError
            return dict(result=dict(data=[[ms - 60_000, 66.9, 66.9, 66.8, 66.88], [ms, 66.88, 66.9, 66.7, 66.704]]))
        provider = iv_wall.dvol_provider(fetch, lambda: t[0])
        async def go():
            self.assertIsNone(await provider('NQ'))
            q = await provider('BTCUSDT')
            self.assertEqual(q['iv'], 66.7); self.assertIn('DVOL', q['iv_source'])
            await provider('BTCUSDT'); self.assertEqual(calls, ['BTC'])          # cached for a minute
            t[0] += 61; await provider('BTCUSDT'); self.assertEqual(calls, ['BTC', 'BTC'])
            q = await provider('ETHUSDT')
            self.assertIsNone(q['iv']); self.assertIn('직접 입력', q['iv_note'])
            d = await iv_wall.QuoteService([provider]).lookup('ETHUSDT')
            self.assertIn('Deribit', d['iv_note'])
        asyncio.run(go())

    def test_daily_walls(self):
        w = iv_wall.walls(25_000, 20)
        self.assertEqual((round(w['sigma1']), round(w['upper']), round(w['lower'])), (262, 25431, 24569))
        day = 1_800_000_000_000 // iv_wall.WINDOW_MS * iv_wall.WINDOW_MS
        t = [(day + 3 * 3_600_000) / 1000]; asked = []
        heat = SimpleNamespace(ivwall=None)
        rows = [dict(s=day - 7_200_000, c=24_900.0), dict(s=day - 3_600_000, c=25_000.0), dict(s=day, c=25_100.0)]
        e = SimpleNamespace(heat=heat, rows=lambda tf, cut, n: rows)
        async def iv(symbol): asked.append(symbol); return dict(iv=20.0)
        d = iv_wall.DailyWalls(dict(BTCUSDT=e), iv, lambda: t[0])
        async def go():
            await d.refresh(); await d.refresh()
            self.assertEqual(asked, ['BTCUSDT'])                      # fixed for the window
            self.assertAlmostEqual(heat.ivwall['sigma1'], 25_000 * .2 * (4 / 24 / 365) ** .5); self.assertEqual(heat.ivwall['day'], day)
            self.assertEqual(heat.ivwall['until'] - day, 4 * 3_600_000)
            t[0] += 4 * 3600; rows[:] = [dict(s=day + iv_wall.WINDOW_MS + 3_600_000, c=1.0)]     # new day, the hour before it is missing
            await d.refresh(); self.assertIsNone(heat.ivwall)
        asyncio.run(go())

    def test_touch_alerts(self):
        day = 1_800_000_000_000 // iv_wall.WINDOW_MS * iv_wall.WINDOW_MS
        t = [(day + 60_000) / 1000]; hits = []
        e = SimpleNamespace(heat=SimpleNamespace(ivwall=None), connected=True, live={}, rows=lambda tf, cut, n: [dict(s=day - 3_600_000, c=25_000.0)])
        async def iv(symbol): return dict(iv=49.0)       # 4-hour 1σ = 25,000 × .49 × √(4/24/365) ≈ 261.7
        d = iv_wall.DailyWalls(dict(BTCUSDT=e), iv, lambda: t[0], on_touch=lambda e, side, w, price, tier: hits.append((side, tier, price)))
        async def at(price):
            t[0] += 10; e.live = dict(price=price, ts=t[0] * 1000); await d.refresh()
        async def go():
            for p in (25_000, 25_200, 25_270, 25_300, 25_200, 25_280): await at(p)      # inner wall (1σ) at ≈25,261.7
            self.assertEqual(hits, [(-1, 1, 25_270)])                                    # no repeat until back near the base
            await at(25_440); self.assertEqual(hits[-1], (-1, 2, 25_440))                # outer wall (90%) at ≈25,430.5
            for p in (25_100, 25_435, 25_300): await at(p)                               # outer first: the inner one is used up too
            self.assertEqual(hits[2:], [(-1, 2, 25_435)])
            await at(24_700); self.assertEqual(hits[-1], (1, 1, 24_700))
            e.live = dict(price=30_000, ts=0); await d.refresh()                         # stale price: ignored
            self.assertEqual(len(hits), 4)
            w = e.heat.ivwall; self.assertGreater(w['upper95'], w['upper']); self.assertGreater(w['upper80'], w['upper68'])
            # after a restart with the price already past a wall: not a touch
            hits.clear(); fresh = iv_wall.DailyWalls(dict(BTCUSDT=e), iv, lambda: t[0], on_touch=lambda *a: hits.append(a))
            e.live = dict(price=25_300, ts=t[0] * 1000); await fresh.refresh(); await fresh.refresh()
            self.assertEqual(hits, [])
            e.live = dict(price=25_440, ts=t[0] * 1000); await fresh.refresh()           # but the outer wall can still fire
            self.assertEqual(len(hits), 1)
        asyncio.run(go())

    def test_wall_names_an_absorption_and_alert_text(self):
        import app, book_heatmap
        heat = book_heatmap.Heatmap(market=book_heatmap.BTC_MARKET)
        t = int(heat.clock() * 1000); day = t // iv_wall.DAY_MS * iv_wall.DAY_MS
        w = heat.ivwall = dict(iv_wall.walls(25_000.0, 20.0), day=day, until=day + iv_wall.DAY_MS)
        self.assertEqual(heat.level_at(w['upper'] + 20, t, -1), 'IV Wall')      # short absorption in the upper zone
        self.assertEqual(heat.level_at(w['upper68'] + 5, t, -1), 'IV Wall')
        self.assertNotEqual(heat.level_at(w['upper'] + 20, t, 1), 'IV Wall')    # a long there is not a fade
        self.assertEqual(heat.level_at(w['lower'] - 20, t, 1), 'IV Wall')
        self.assertNotEqual(heat.level_at(25_000.0, t, -1), 'IV Wall')
        self.assertNotEqual(heat.level_at(w['upper'] + 20, t + iv_wall.DAY_MS, -1), 'IV Wall')
        self.assertIn('IV Wall', heat.trade_stats()['kinds'])
        text = app.ivwall_touch_text(SimpleNamespace(symbol='BTCUSDT'), -1, w, 25_440.0)
        self.assertTrue(text.startswith('🔴 SHORT (숏) · BTCUSDT · IV Wall\n상단 바깥 IV Wall 도달'), text)
        self.assertIn('Wall 구역 25,261.71 ~ 25,335.51', app.ivwall_touch_text(SimpleNamespace(symbol='BTCUSDT'), -1, w, 25_270.0, 1))
        self.assertIn('Wall 구역 25,430.52 ~ 25,512.96', text)
        self.assertIn('🧱 IV Wall 도달', app.telegram_payload('1', app.RESEARCH_ALERT_PREFIX['ivwall'] + text)['text'])
        self.assertIn('하단 바깥 IV Wall 도달', app.ivwall_touch_text(SimpleNamespace(symbol='BTCUSDT'), 1, w, 24_560.0))


if __name__ == '__main__':
    unittest.main()
