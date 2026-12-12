from contextlib import closing
import gzip
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

import app


class EthMarketTests(unittest.IsolatedAsyncioTestCase):
    async def test_chart_studies_use_closed_rows_from_the_requested_market(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            eth_folder = folder / 'markets' / app.ETH_SYMBOL
            eth_folder.mkdir(parents=True)
            btc = app.Engine(folder / 'smc900.sqlite3')
            eth = app.Engine(eth_folder / 'smc900.sqlite3', symbol=app.ETH_SYMBOL)
            cutoff = app.bucket(app.now(), 3)
            for stamp in (cutoff - 180000, cutoff):
                btc.insert(3, stamp, (44000,44100,43900,44050,12), 'ws')
            btc.db.commit()
            async with TestClient(TestServer(app.make_app(btc, '', False, eth=eth))) as client:
                studies=[('trend-detector','smartMoneyTrendDetector'),('harmonic-detector','smartMoneyHarmonic'),
                         ('knn-navigator','smartMoneyKnnNavigator'),('ai-follow','smartMoneyAiFollow'),('smc-lux','smartMoneySmcLux')]
                for study,view in studies:
                    with patch.object(app, 'now', return_value=cutoff + 20000):
                        async with client.get(f'/api/{study}?tf=3') as response:
                            self.assertEqual(response.status, 200)
                            state = await response.json()
                            self.assertEqual((state['symbol'], state['s'], state['status']),
                                             (app.SYMBOL, cutoff - 180000, 'ready' if study == 'harmonic-detector' else 'warming'))
                        async with client.get(f'/eth/api/{study}?tf=3') as response:
                            self.assertEqual(response.status, 200)
                            state = await response.json()
                            self.assertEqual((state['symbol'], state['s'], state['status']),
                                             (app.ETH_SYMBOL, None, 'waiting'))
                    self.assertEqual((await client.get(f'/api/{study}?tf=2')).status, 400)
                    async with client.get(f'/assets/{study}-ui.js') as response:
                        self.assertEqual(response.status, 200)
                        self.assertIn(view, await response.text())
                for query,settings in [
                    ('',dict(price='hl2',target='price_action',price_period=5,target_period=5,neighbors=3,smoothing=50)),
                    ('&price=ema&target=volatility&neighbors=12&smoothing=30',
                     dict(price='ema',target='volatility',price_period=5,target_period=5,neighbors=12,smoothing=30)),
                ]:
                    async with client.get('/api/knn-navigator?tf=3'+query) as response:
                        self.assertEqual(response.status,200)
                        self.assertEqual((await response.json())['settings'],settings)
                for query in ('neighbors=201','price=broken','smoothing=1','target_period=201','neighbors=3&neighbors=4'):
                    self.assertEqual((await client.get('/api/knn-navigator?tf=3&'+query)).status,400)
                async with client.get('/eth/') as response:
                    page = await response.text()
                    self.assertIn('data-endpoint="/eth/api/trend-detector"', page)
                    self.assertIn('data-endpoint="/eth/api/harmonic-detector"', page)
                    self.assertIn('data-endpoint="/eth/api/knn-navigator"', page)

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
                self.assertTrue(eth.research_alerts['rf'])
                self.assertFalse(btc.research_alerts['rf'])
                for path in ('bybit-live','bybit-executor','demo47','auto40'):
                    self.assertEqual((await client.post('/eth/api/'+path,json={})).status,404)

    def test_rest_accepts_only_the_requested_instrument(self):
        start, end = 60000, 120000
        payload = dict(retCode=0,result=dict(category='linear',symbol='ETHUSDT',
                       list=[[str(start),'1800','1810','1790','1805','12']]))
        self.assertEqual(app.parse_rest_candles(payload,60000,start,end,symbol='ETHUSDT')[start][3],1805)
        with self.assertRaises(ValueError):
            app.parse_rest_candles(payload,60000,start,end)

    def test_seed_preserves_observed_candles_and_is_idempotent(self):
        with tempfile.TemporaryDirectory() as directory, closing(sqlite3.connect(':memory:')) as db:
            db.executescript('''CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT);
                CREATE TABLE price(tf,s,c,PRIMARY KEY(tf,s));
                INSERT INTO price VALUES (1,60000,1807);''')
            end=180000
            payload=dict(retCode=0,time=end,result=dict(category='linear',symbol='ETHUSDT',list=[
                ['120000','1800','1810','1790','1801','11'],['60000','1801','1812','1790','1805','12']]))
            path=Path(directory)/'eth.json.gz'
            with gzip.open(path,'wt',encoding='utf-8') as sink:
                json.dump(dict(symbol='ETHUSDT',source=app.REST,batches=[
                    dict(tf=1,start=60000,end=end,response=payload)]),sink)
            engine=SimpleNamespace(symbol='ETHUSDT',db=db,insert=lambda tf,s,row:
                                   db.execute('INSERT OR IGNORE INTO price VALUES(?,?,?)',(tf,s,row[3])).rowcount)
            self.assertEqual(app.restore_eth_price_seed(engine,path,end),1)
            self.assertEqual(app.restore_eth_price_seed(engine,path,end),0)
            self.assertEqual(db.execute('SELECT c FROM price ORDER BY s').fetchall(),[(1807,),(1801.0,)])
