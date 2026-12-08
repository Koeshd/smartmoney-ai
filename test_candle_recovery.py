from contextlib import closing, contextmanager
import gzip
import json
from pathlib import Path
from sqlite3 import connect
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

import app
import recovery_audit
import rf_alerts


MINUTE = 60_000
END = 2400*MINUTE
VALUES = (55000, 55010, 54990, 55001, 3)


@contextmanager
def engine_at(path, now, symbol=app.ETH_SYMBOL):
    with patch.object(app,'now',return_value=now):
        engine = app.Engine(path,symbol=symbol)
    try:
        yield engine
    finally:
        if not engine.research_market:
            for worker in (engine.auto40,engine.toobit_paper,engine.bybit_score,engine.bybit_live):
                worker.db.close()
        for database in (engine.bonus_trial.db,engine.macro131.db,engine.terminal20.reversal_db,engine.db):
            database.close()


class CandleRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_candle_only_socket_drains_closed_frame_after_disconnect(self):
        class EndCycle(Exception):
            pass

        observed=END+21_000
        row=dict(zip(('open','high','low','close','volume'),map(str,VALUES)))
        row.update(start=END-MINUTE,end=END-1,confirm=True)
        with tempfile.TemporaryDirectory() as root:
            with engine_at(Path(root)/'eth.sqlite3',observed) as engine:
                topic=f'kline.1.{engine.symbol}'
                receiver=app.Receiver111([topic],confirmed_only=True)
                engine.startup_confirmed_feed922=receiver
                frames=[
                    dict(op='subscribe',success=True),
                    dict(topic=topic,data=[dict(row,confirm=False,start=END+MINUTE),dict(row,start=END,end=END+MINUTE-1),
                                           dict(row,start=END-3*MINUTE,end=END-1)]),
                    dict(topic='kline.1.BTCUSDT',data=[row]),
                    dict(topic=topic,data=[row]),
                    dict(topic=topic,data=[dict(row,close='55009')]),
                ]
                self.assertFalse(app.confirmed_frame922(json.dumps(dict(topic=topic,data=[dict(row,confirm=False)]))))
                for frame in frames:
                    raw=json.dumps(frame)
                    receiver.q.put_nowait((observed,raw,len(raw)))
                receiver.done.set()
                with (patch.object(engine.execution11,'writable',return_value=True),
                      patch.object(app.asyncio,'sleep',side_effect=EndCycle),
                      self.assertRaises(EndCycle)):
                    await app.confirmed_feed922(engine)
                saved=engine.db.execute('SELECT s,c,source FROM candles WHERE tf=1').fetchall()
                self.assertEqual([tuple(record) for record in saved],[(END-MINUTE,VALUES[3],'ws_backup')])
                self.assertEqual(engine.confirmed_stream922['saved'],1)
                self.assertFalse(engine.confirmed_stream922['connected'])

    async def test_recovery_checks_next_close_after_a_healthy_cycle(self):
        class EndCycle(Exception):
            pass

        class Session:
            async def __aenter__(self):
                return self

            async def __aexit__(self,*_):
                pass

        current = END+21_000

        async def next_scan(delay):
            nonlocal current
            if delay==.15 or current>=END+MINUTE+21_000:
                raise EndCycle
            self.assertEqual(delay,30)
            current += MINUTE

        with tempfile.TemporaryDirectory() as root:
            with engine_at(Path(root)/'eth.sqlite3',current) as engine:
                for stamp in range(END-350*MINUTE,END,MINUTE):
                    engine.insert(1,stamp,VALUES,'ws')
                engine.db.commit()
                engine.rest_due = {tf:current+10*MINUTE for tf in app.TFS if tf!=1}
                read = AsyncMock(return_value=({END:VALUES},'',0))
                session = Session()
                with (patch.object(app,'now',side_effect=lambda:current),
                      patch.object(app,'ClientSession',return_value=session),
                      patch.object(app,'read_recovery_candles',read),
                      patch.object(app.asyncio,'sleep',side_effect=next_scan),
                      patch.object(engine.execution11,'writable',return_value=True),
                      self.assertRaises(EndCycle)):
                    await app.recover(engine)
                read.assert_awaited_once_with(engine,session,1,END,END+MINUTE)
                self.assertEqual(engine.gap_state922(current)['price_recovery']['1']['last_repair']['start'],END)

    async def test_confirmed_repair_is_persistent_and_rf_resumes_after_restart(self):
        gap = END-40*MINUTE
        observed = END+21_000
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/'eth.sqlite3'
            with engine_at(path,observed) as engine:
                for stamp in range(END-100*MINUTE,END,MINUTE):
                    if stamp!=gap:
                        engine.insert(1,stamp,VALUES,'ws')
                engine.db.commit()
                frames = engine.gap_state922(observed)['frames']
                status = recovery_audit.candle_status(engine.db,frames,{1:'접속 제한'},{1:observed+10_000},observed)['1']
                self.assertEqual((frames['1']['missing_times'],status['state'],status['retry_at']),
                                 ([gap],'retry',observed+10_000))

                payload = {'retCode':0,'result':{'category':'linear','symbol':app.ETH_SYMBOL,
                                                'list':[[str(gap),*map(str,VALUES)]]}}
                received = app.parse_rest_candles(payload,MINUTE,gap,gap+MINUTE,symbol=app.ETH_SYMBOL)
                replaced = {gap+MINUTE:(1,2,1,2,10)}
                self.assertEqual(recovery_audit.record_official_candles(engine,1,{**received,**replaced},observed),1)
                self.assertEqual(recovery_audit.record_official_candles(engine,1,received,observed),0)
                self.assertEqual(engine.db.execute('SELECT c,source FROM candles WHERE tf=1 AND s=?',(gap+MINUTE,)).fetchone()[:],
                                 (VALUES[3],'ws'))

            with engine_at(path,observed) as restarted:
                frames = restarted.gap_state922(observed)['frames']
                status = recovery_audit.candle_status(restarted.db,frames,{},{},observed)['1']
                self.assertEqual((frames['1']['continuous'],status['state'],status['last_repair']),
                                 (100,'ready',dict(at=observed,count=1,start=gap,end=gap)))
                restart_check = END+MINUTE+21_000
                restarted.begin(restart_check-1000)
                restarted.ack = True
                restarted.price922(1,END,VALUES,'ws')
                with patch.object(rf_alerts,'calculate',return_value={'1':None}) as evaluate:
                    await restarted.rf_alerts.tick(restarted,lambda:restart_check,app.alert_time)
                self.assertEqual((len(evaluate.call_args.args[0][1]),restarted.rf_alerts.checked), (101,{1:END}))

    def test_in_progress_candle_is_rejected_before_any_repair(self):
        with tempfile.TemporaryDirectory() as root:
            with engine_at(Path(root)/'eth.sqlite3',END) as engine:
                with self.assertRaises(ValueError):
                    recovery_audit.record_official_candles(engine,1,{END-MINUTE:VALUES,END:VALUES},END)
                self.assertEqual(engine.db.execute('SELECT count(*) FROM candles WHERE tf=1').fetchone()[0],0)

    def test_reviewed_seed_loaders_restore_the_verified_gap_for_both_markets(self):
        assets = Path(app.__file__).parent
        btc_path = assets/'bybit_candle_repair.json'
        eth_path = assets/'eth_bybit_seed.json.gz'
        stamp = 1796693580000
        btc = json.loads(btc_path.read_text(encoding='utf-8'))
        eth = json.loads(gzip.decompress(eth_path.read_bytes()))
        observed = max(
            max(response['time'] for record in btc for response in record['responses'].values()),
            max(batch['response']['time'] for batch in eth['batches']))+1
        with tempfile.TemporaryDirectory() as root:
            with engine_at(Path(root)/'eth.sqlite3',observed) as engine:
                self.assertGreater(app.restore_eth_price_seed(engine,eth_path,observed),0)
                self.assertEqual(app.restore_eth_price_seed(engine,eth_path,observed),0)
                eth_close = engine.db.execute('SELECT c,source FROM candles WHERE tf=1 AND s=?',(stamp,)).fetchone()
                self.assertEqual(tuple(eth_close),(1433.01,'rest'))
            with engine_at(Path(root)/'btc-fixture.sqlite3',observed,app.SYMBOL) as engine:
                engine.insert(1,stamp-MINUTE,VALUES,'ws')
                engine.insert(1,stamp+MINUTE,VALUES,'ws')
                engine.db.commit()
                self.assertEqual(app.restore_captured_bybit(engine,btc_path,observed),1)
                self.assertEqual(app.restore_captured_bybit(engine,btc_path,observed),0)
                btc_close = engine.db.execute('SELECT c,source FROM candles WHERE tf=1 AND s=?',(stamp,)).fetchone()
                self.assertEqual(tuple(btc_close),(46820.6,'rest'))

    def test_reviewed_capture_targets_each_symbols_exact_gap(self):
        capture=Path(app.__file__).with_name('bybit_candle_repair.json')
        entries=json.loads(capture.read_text(encoding='utf-8'))
        observed=max(response['time'] for entry in entries for response in entry['responses'].values())+1
        stamp=1796716500000
        with tempfile.TemporaryDirectory() as root:
            for symbol,close in ((app.SYMBOL,47642.7),(app.ETH_SYMBOL,1442.8)):
                path=Path(root)/symbol/'smc.sqlite3'
                path.parent.mkdir()
                with engine_at(path,observed,symbol) as engine:
                    engine.insert(1,stamp-MINUTE,VALUES,'ws')
                    engine.insert(1,stamp+MINUTE,VALUES,'ws')
                    engine.db.commit()
                self.assertTrue(app.backup_price_store922(path))
                with engine_at(path,observed,symbol) as restarted:
                    row=restarted.db.execute('SELECT c,source FROM candles WHERE tf=1 AND s=?',(stamp,)).fetchone()
                    self.assertEqual(tuple(row),(close,'rest'))
                    self.assertEqual(restarted.gap_state922(observed)['rest_recovered'],1)
                snapshot=path.with_name('smc900.before-v50.1.33.sqlite3')
                with closing(connect(snapshot.as_uri()+'?mode=ro',uri=True)) as backup:
                    before=backup.execute('SELECT s FROM candles WHERE tf=1 ORDER BY s').fetchall()
                    self.assertEqual(before,[(stamp-MINUTE,),(stamp+MINUTE,)])
