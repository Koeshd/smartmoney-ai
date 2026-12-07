import tempfile
import unittest
from pathlib import Path

from aiohttp.test_utils import TestClient, TestServer

import app


class EthMarketTests(unittest.IsolatedAsyncioTestCase):
    async def test_symbol_pages_and_data_are_isolated(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            eth_folder = folder / 'markets' / app.ETH_SYMBOL
            eth_folder.mkdir(parents=True)
            btc = app.Engine(folder / 'smc900.sqlite3')
            eth = app.Engine(eth_folder / 'smc900.sqlite3', symbol=app.ETH_SYMBOL)
            t = app.now()
            stamp = app.bucket(t, 1) - 2 * 60000
            btc.insert(1, stamp, (44000,44100,43900,44050,12), 'ws')
            btc.db.commit()

            def kline(symbol):
                return dict(topic=f'kline.1.{symbol}', data=[dict(start=stamp,open='1800',high='1810',
                            low='1795',close='1805',volume='30',confirm=True)])

            eth.feed(kline(app.SYMBOL), t)
            self.assertFalse(eth.rows(1,t))
            eth.feed(kline(app.ETH_SYMBOL), t)
            async with TestClient(TestServer(app.make_app(btc, 'market-test', False, eth=eth))) as client:
                home = await client.get('/eth/')
                self.assertEqual(home.status, 200)
                self.assertIn('ETHUSDT.P', await home.text())
                for path, symbol, price in [('/api/state?tf=1',app.SYMBOL,44050),
                                             ('/eth/api/state?tf=1',app.ETH_SYMBOL,1805),
                                             (f'/eth/api/chart-history?tf=1&before={stamp+60000}',app.ETH_SYMBOL,1805)]:
                    response = await client.get(path)
                    self.assertEqual(response.status, 200)
                    state = await response.json()
                    self.assertEqual(state['symbol'],symbol)
                    self.assertEqual(next(r['c'] for r in state['candles'] if r['s']==stamp),price)
                self.assertFalse(eth.research_alerts['rf'])
                self.assertTrue(btc.research_alerts['rf'])
                for path in ('bybit-live','bybit-executor','demo47','auto40'):
                    self.assertEqual((await client.post('/eth/api/'+path,json={})).status,404)

    def test_rest_accepts_only_the_requested_instrument(self):
        start, end = 60000, 120000
        payload = dict(retCode=0,result=dict(category='linear',symbol='ETHUSDT',
                       list=[[str(start),'1800','1810','1790','1805','12']]))
        self.assertEqual(app.parse_rest_candles(payload,60000,start,end,symbol='ETHUSDT')[start][3],1805)
        with self.assertRaises(ValueError):
            app.parse_rest_candles(payload,60000,start,end)
