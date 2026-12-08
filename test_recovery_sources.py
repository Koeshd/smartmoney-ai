import datetime
import gzip
import io
import json
import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

import app


MINUTE = 60_000
DAY = 24*60*MINUTE
END = 1000*MINUTE
VALUES = (55000,55010,54990,55001,3)


def database():
    db=sqlite3.connect(':memory:')
    db.executescript('''CREATE TABLE candles(tf INTEGER,s INTEGER,o REAL,h REAL,l REAL,c REAL,v REAL,
                                           source TEXT,PRIMARY KEY(tf,s));
                       CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT);''')
    return db


class Reply:
    def __init__(self, status, rows=None, symbol=app.SYMBOL):
        self.status, self.rows, self.symbol = status, rows, symbol

    async def __aenter__(self):
        if self.status >= 500:
            raise app.ClientResponseError(None, (), status=self.status)
        return self

    async def __aexit__(self, *_):
        pass

    def raise_for_status(self):
        pass

    async def json(self):
        return {'retCode':0,'result':{'category':'linear','symbol':self.symbol,'list':self.rows}}


class RecoverySourceTests(unittest.IsolatedAsyncioTestCase):
    def test_requests_only_newest_missing_run_and_bounds_cold_start(self):
        with database() as db:
            self.assertEqual(app.rest_repair_range(db,1,END),(END-30*MINUTE,END))
            rows=[(1,stamp,*VALUES,'ws') for stamp in range(END-350*MINUTE,END,MINUTE)
                  if stamp not in (END-293*MINUTE,END-6*MINUTE,END-5*MINUTE)]
            db.executemany('INSERT INTO candles VALUES(?,?,?,?,?,?,?,?)',rows)
            self.assertEqual(app.rest_repair_range(db,1,END),(END-6*MINUTE,END-4*MINUTE))
            db.executemany('INSERT INTO candles VALUES(?,?,?,?,?,?,?,?)',
                           [(1,END-i*MINUTE,*VALUES,'rest') for i in (5,6)])
            self.assertEqual(app.rest_repair_range(db,1,END),(END-293*MINUTE,END-292*MINUTE))

    async def test_alternate_host_only_for_transient_or_empty_responses(self):
        one=[str(END-MINUTE),*map(str,VALUES)]
        for failure in (Reply(503),Reply(200,[])):
            with self.subTest(status=failure.status):
                engine=SimpleNamespace(rest_host=app.REST,symbol=app.SYMBOL,rest_host_status={})
                session=SimpleNamespace(get=Mock(side_effect=[failure,Reply(200,[one])]))
                result=await app.read_recovery_candles(engine,session,1,END-MINUTE,END)
                self.assertEqual(result,({END-MINUTE:VALUES},'',0))
                self.assertEqual([call.args[0] for call in session.get.call_args_list],[app.REST,app.REST_BACKUP])
        engine=SimpleNamespace(rest_host=app.REST,symbol=app.SYMBOL,rest_host_status={})
        session=SimpleNamespace(get=Mock(return_value=Reply(200,[one],app.ETH_SYMBOL)))
        rows,error,cooldown=await app.read_recovery_candles(engine,session,1,END-MINUTE,END)
        self.assertEqual((rows,cooldown),({},0))
        self.assertIn('응답 검증 실패',error)
        session.get.assert_called_once()

    def test_archive_is_market_specific_and_validates_the_returned_symbol(self):
        day='2026-12-07'
        stamp=int(datetime.datetime.fromisoformat(day).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)
        data=('timestamp,symbol,side,size,price,trdMatchID\n'
              f'{stamp/1000+1},ETHUSDT,Buy,1,3000,a\n'
              f'{stamp/1000+2},ETHUSDT,Sell,2,3001,b\n')
        opener=Mock(side_effect=lambda *args,**kwargs:io.BytesIO(gzip.compress(data.encode())))
        self.assertEqual(app.archive_minutes922(day,{stamp},opener,symbol=app.ETH_SYMBOL),
                         {stamp:(3000,3001,3000,3001,3)})
        self.assertIn('/ETHUSDT/ETHUSDT2026-12-07.csv.gz',opener.call_args.args[0])
        with self.assertRaisesRegex(ValueError,'archive invalid trade'):
            app.archive_minutes922(day,{stamp},opener,symbol=app.SYMBOL)

    def test_archive_cooldown_does_not_mask_other_days_or_later_batches(self):
        now=3*DAY+MINUTE
        newest,earlier=2*DAY,DAY
        with database() as db:
            db.executemany('INSERT INTO candles VALUES(?,?,?,?,?,?,?,?)',
                           [(3,newest+i*3*MINUTE,*VALUES,'ws_price') for i in range(55)]
                           +[(3,earlier,*VALUES,'ws')])
            day,key,cursor_key,cursor,anchors=app.next_archive_gap922(db,now)
            self.assertEqual((len(anchors),min(s for _,s in anchors)),(48,newest))
            db.executemany('INSERT INTO meta922 VALUES(?,?)',[(key,str(now)),(cursor_key,json.dumps(cursor))])
            self.assertEqual(set(app.next_archive_gap922(db,now)[4]),{(3,earlier)})
            continuation=app.next_archive_gap922(db,now+6*60*MINUTE)
            self.assertEqual((continuation[0],len(continuation[4])),(day,7))
