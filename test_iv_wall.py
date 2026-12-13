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
        day = 1_800_000_000_000 // iv_wall.DAY_MS * iv_wall.DAY_MS
        t = [(day + 3 * 3_600_000) / 1000]; asked = []
        heat = SimpleNamespace(ivwall=None)
        rows = [dict(s=day - 7_200_000, c=24_900.0), dict(s=day - 3_600_000, c=25_000.0), dict(s=day, c=25_100.0)]
        e = SimpleNamespace(heat=heat, rows=lambda tf, cut, n: rows)
        async def iv(symbol): asked.append(symbol); return dict(iv=20.0)
        d = iv_wall.DailyWalls(dict(BTCUSDT=e), iv, lambda: t[0])
        async def go():
            await d.refresh(); await d.refresh()
            self.assertEqual(asked, ['BTCUSDT'])                      # fixed for the day
            self.assertEqual(round(heat.ivwall['upper']), 25431); self.assertEqual(heat.ivwall['day'], day)
            t[0] += 86_400; rows[:] = [dict(s=day + iv_wall.DAY_MS + 3_600_000, c=1.0)]     # new day, the hour before it is missing
            await d.refresh(); self.assertIsNone(heat.ivwall)
        asyncio.run(go())


if __name__ == '__main__':
    unittest.main()
