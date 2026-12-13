import asyncio
import base64
import sqlite3
import datetime
import json
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from aiohttp.test_utils import TestClient, TestServer

import app
from trace_execution_gaps import trace


END = 1000 * app.STEP
LATEST = END - app.STEP
VALUES = (55000, 55010, 54990, 55001, 3)


def candle(stamp=LATEST, values=VALUES):
    return [str(stamp), *map(str, values)]


def payload(*rows):
    return {'retCode': 0, 'result': {'symbol': app.SYMBOL, 'category': 'linear',
                                     'list': list(rows)}}


def trend_candles(side=1):
    prices = [(close - 3, close + 5, close - 5, close)
              for close in range(10000, 10337, 12)]
    prices.append((10292, 10301, 10289, 10298))
    rows = []
    for i, (op, hi, lo, close) in enumerate(prices):
        if side == -1:
            op, hi, lo, close = 20000 - op, 20000 - lo, 20000 - hi, 20000 - close
        rows.append(dict(s=END + (i - len(prices)) * 60000, o=op, h=hi, l=lo, c=close,
                         v=3, flow_ok=0, imb=None))
    return rows


def reversal_candles(side=1, tf=1):
    rows = []
    for i in range(30):
        op, hi, lo, close = (100, 104, 96, 100) if i < 29 else (100, 103, 90, 102)
        if side == -1:
            op, hi, lo, close = 200 - op, 200 - lo, 200 - hi, 200 - close
        rows.append(dict(s=END + (i - 30) * tf * 60000, o=op, h=hi, l=lo, c=close, v=3))
    return rows


class RestCandleTests(unittest.TestCase):
    def test_sr_reaction_first_direction_or_ambiguity(self):
        resistance = dict(side=1,price=100,atr=4)
        support = dict(resistance,side=-1)
        ambiguous = dict(o=100,h=105,l=95)
        self.assertEqual(app.sr_reaction132(resistance,[ambiguous]),'ambiguous')
        self.assertEqual(app.sr_reaction132(resistance,[dict(ambiguous,o=103)]),'break')
        self.assertEqual(app.sr_reaction132(support,[dict(ambiguous,o=103)]),'bounce')
        self.assertEqual(app.sr_reaction132(support,[dict(o=100,h=101,l=99)]),'flat')

    def test_rejects_invalid_batches(self):
        for row in (candle(END), candle(LATEST + 1), candle(LATEST - 3 * app.STEP),
                    candle(values=(55000, 55010, 54990, 55001, float('nan'))), []):
            with self.subTest(row=row), self.assertRaises(ValueError):
                app.parse_rest_candles(payload(candle(), row), app.STEP, END - 2 * app.STEP, END)
        with self.assertRaises(ValueError):
            app.parse_rest_candles(payload(candle(), candle()), app.STEP, LATEST, END)

    def test_historical_rows_still_have_price_only(self):
        minute = END - 60000
        rows = app.restrows10(payload(candle(minute)), minute, END)
        self.assertEqual(rows, [(minute, *VALUES, None, None, None, None, None, 'rest10')])


class MinuteQualityTests(unittest.TestCase):
    def test_previous_close_can_define_high_or_low_without_a_trade_at_open(self):
        for row, actual_low, actual_high in (
            ({'o': 110, 'h': 110, 'l': 100, 'c': 104, 'v': 3}, 100, 107),
            ({'o': 98, 'h': 108, 'l': 98, 'c': 104, 'v': 3}, 100, 108),
        ):
            with self.subTest(row=row):
                self.assertEqual(app.minute_check1210(
                    row, 3, actual_low, actual_high, {104}, {104}, row['o']
                ), 'anchored_open')

    def test_carry_forward_does_not_hide_invalid_trade_data(self):
        row = {'o': 110, 'h': 110, 'l': 100, 'c': 104, 'v': 3}
        self.assertEqual(app.minute_check1210(row, 3, 100, 107, {104}, {104}, 109),
                         'ohlc_open_high')
        self.assertEqual(app.minute_check1210(row, 3, 101, 107, {104}, {104}, 110),
                         'ohlc_open_high_low')
        self.assertEqual(app.minute_check1210(row, 3, 100, 107, {104}, {105}, 110),
                         'ohlc_open_high_close')
        self.assertEqual(app.minute_check1210(row, 2, 100, 107, {104}, {104}, 110),
                         'volume_mismatch')
        self.assertEqual(app.minute_check1210(row, 3, 100, 107, {104}, {104}, 110, full=False),
                         'session_partial')


class MarketFlowTests(unittest.TestCase):
    def test_quick_direction_needs_two_current_price_windows(self):
        market={'frames':[{'price':.02},{'price':.04},{'price':-.03}]}
        self.assertEqual(app.quick_direction42(market,True),1)
        self.assertEqual(app.quick_direction42(market,False),0)
        self.assertEqual(app.quick_direction42({'frames':[{'price':-.04},{'price':None}]},True),0)

    def test_horizon_research_accepts_partial_agreement_and_rejects_conflicts(self):
        inputs=[{'minutes':1,'futures_delta':-10},{'minutes':3,'futures_delta':-12}]
        self.assertEqual(app.horizon_confirmation42({'15':-1,'60':-1},inputs)['side'],-1)
        self.assertEqual(app.horizon_confirmation42({'15':-1,'60':1},inputs)['side'],0)
        self.assertEqual(app.horizon_confirmation42({'15':-1,'60':0},inputs[:1])['side'],-1)
        self.assertEqual(app.horizon_confirmation42({'15':-1},inputs)['side'],0)
        conflict=[*inputs[:1],{'minutes':3,'futures_delta':10}]
        self.assertEqual(app.horizon_confirmation42({'15':-1,'60':-1},conflict)['side'],0)

    def test_consensus_uses_separate_model_votes_and_all_market_observations(self):
        market = {'premium': 0.02, 'liquidation': {'multiple': 2, 'reaction': .06}}
        frame = {'futures_delta': 12, 'spot_delta': 8, 'oi': .1, 'price': .08}
        models = {'price': .6, 'structure': .58, 'flow': .51, 'combined': .61}
        self.assertEqual(app.consensus42(models,frame,market)['side'],1)
        self.assertEqual(app.consensus42(dict(models,flow=.35),frame,market)['side'],1)
        self.assertEqual(app.consensus42(dict(models,flow=.35,combined=.35),frame,market)['side'],0)
        self.assertEqual(app.consensus42({'combined': .7},frame,market)['side'],0)
        for bad_frame in (dict(frame, spot_delta=-12), dict(frame, futures_delta=None),
                          dict(frame, price=-.1)):
            self.assertEqual(app.consensus42(models,bad_frame,market)['side'],0)
        self.assertEqual(app.consensus42(models,frame,dict(market,premium=.2))['side'],0)
        self.assertEqual(app.consensus42(models,frame,dict(
            market,liquidation={'multiple': 2,'reaction': -.09}))['side'],0)
        self.assertEqual(app.consensus42(
            {'price': .40, 'structure': .45}, {'futures_delta': -12}, {'premium': 0}
        )['side'],-1)

    def test_relaxed_consensus_accepts_one_verified_vote_with_both_trade_feeds(self):
        for side,probability in ((1,.53),(-1,.47)):
            with self.subTest(side=side):
                frame={'futures_delta':side*3,'spot_delta':side*3}
                decision=app.consensus42({'structure':probability},frame,{})
                self.assertEqual((decision['side'],decision['agreement']),(side,'relaxed'))
                for change in ({'spot_delta':None},{'spot_delta':-side*5},{'futures_delta':side*2.99}):
                    blocked=app.consensus42({'structure':probability},dict(frame,**change),{})
                    self.assertEqual(blocked['side'],0)
                opposition=app.consensus42({'structure':probability,'flow':1-probability},frame,{})
                self.assertEqual(opposition['side'],0)
                veto=app.consensus42({'structure':probability,'combined':1-probability},frame,{})
                self.assertEqual(veto['side'],0)
        weak_frame={'futures_delta':4,'spot_delta':4}
        lowered_flow=app.consensus42({'price':.62,'structure':.59},weak_frame,{})
        self.assertEqual((lowered_flow['side'],lowered_flow['agreement']),(1,'relaxed'))
        self.assertEqual(app.consensus42({'price':.529},weak_frame,{})['side'],0)
        self.assertEqual(app.consensus42({'price':.53},weak_frame,{'premium':.15})['side'],0)

    def test_spot_flow_uses_taker_side_and_rejects_missing_trade_ids(self):
        flow = app.CoinbaseFlow()

        def submit(kind, stamp, **values):
            iso = datetime.datetime.fromtimestamp(stamp/1000,datetime.timezone.utc).isoformat()
            flow.feed(dict(type=kind,product_id='BTC-USD',time=iso,**values),stamp)

        submit('last_match', END-30000, trade_id=50)
        submit('match', END+1000, trade_id=51, side='sell', size='3')
        submit('match', END+2000, trade_id=52, side='buy', size='1')
        submit('heartbeat', END+60000, last_trade_id=52)
        self.assertEqual(flow.window(END,END+60000,END+60001), (2.,50.))
        self.assertIsNone(flow.window(END,END+60000,END+70001))
        with self.assertRaisesRegex(ValueError, '순서 공백'):
            submit('match', END+61000, trade_id=54, side='sell', size='1')


class TrendFollowingTests(unittest.TestCase):
    def test_pullback_reclaim_produces_symmetric_long_and_short_plans(self):
        self.assertEqual(app.FAMILY930['trend_follow'], app.FAMILY930['bos'])
        for side, limit in ((1, 10294), (-1, 9706)):
            with self.subTest(side=side):
                rows = trend_candles(side)
                observed = {}
                plans = {plan['strategy']: plan for plan in app.setups915(rows, 1, side, observed)}
                self.assertTrue(observed['triggers']['trend_follow'])
                self.assertNotIn('bos', plans)
                plan = plans['trend_follow']
                self.assertEqual(plan['limit'], limit)
                self.assertGreater(side * (plan['tp'] - limit) / limit, app.COST)
                wick = rows[-1]['l' if side == 1 else 'h']
                self.assertGreater(side * (wick - plan['sl']), 0)
                self.assertNotIn('trend_follow', {x['strategy'] for x in app.setups915(rows, 1, -side)})

    def test_missing_reclaim_and_gap_reject_the_trend_candidate(self):
        for change in ('reclaim', 'gap'):
            with self.subTest(change=change):
                rows = trend_candles()
                if change == 'reclaim':
                    rows[-1]['c'] = 10293
                else:
                    for row in rows[:-8]:
                        row['s'] -= 60000
                plans = app.setups915(rows, 1, 1)
                self.assertNotIn('trend_follow', {plan['strategy'] for plan in plans})


class ReversalIndicatorTests(unittest.TestCase):
    def test_wick_reclaim_identifies_both_extremes_without_future_bars(self):
        for tf in (1, 3, 5):
            for side in (1, -1):
                with self.subTest(tf=tf, side=side):
                    rows = reversal_candles(side, tf)
                    detected, features, atr = app.reversal_setup(rows, tf)
                    self.assertEqual(detected, side)
                    self.assertTrue(features)
                    self.assertGreater(atr, 0)
                    self.assertIsNone(app.reversal_setup(rows[:-1], tf))
                    self.assertIsNone(app.reversal_setup(rows[1:], tf))
                    gap = [dict(rows[0], s=rows[0]['s'] - tf * 60000), *rows[1:]]
                    self.assertIsNone(app.reversal_setup(gap, tf))
                    unreclaimed = dict(rows[-1], c=95 if side == 1 else 105)
                    self.assertIsNone(app.reversal_setup([*rows[:-1], unreclaimed], tf))

    def test_label_checks_three_contiguous_future_bars_and_respects_event_order(self):
        for side in (1, -1):
            with self.subTest(side=side):
                current = reversal_candles(side, 3)[-1]

                def future(first, second=(104, 98), third=(103, 97)):
                    result = []
                    for i, (high, low) in enumerate((first, second, third), 1):
                        if side == -1:
                            high, low = 200 - low, 200 - high
                        result.append(dict(s=current['s'] + i * app.STEP, h=high, l=low))
                    return result

                def label(candles):
                    return app.reversal_label(current, candles, 3, side, 4.)

                self.assertEqual(label(future((107, 99), (106, 89))), 1)
                self.assertEqual(label(future((104, 89), (108, 95))), 0)
                self.assertEqual(label(future((108, 89))), 0)
                quiet = future((104, 99))
                self.assertEqual(label(quiet), 0)
                self.assertIsNone(label(quiet[:2]))
                self.assertIsNone(label([quiet[0], dict(quiet[1], s=quiet[1]['s'] + 60000), quiet[2]]))


class DirectionModelValidationTests(unittest.TestCase):
    def test_two_balanced_walk_forward_folds_can_pass_on_one_utc_date(self):
        start = 3 * app.DAY10
        data = [(start + i * 300000, start + (i + 1) * 300000,
                 [1.0 if i % 2 else -1.0], i % 2) for i in range(100)]
        with patch.object(app, 'v20_fit', return_value=[0.0, 6.0]):
            model = app.v20_train(data, (0,))
            self.assertTrue(model['ready'])
            self.assertEqual(model['days'], 1)
            self.assertEqual(len(model['folds']), 2)
            self.assertFalse(app.v20_train(data[:-1], (0,))['ready'])
            delayed = [(origin, data[77][0], features, label) for origin, _, features, label in data[:55]]
            self.assertFalse(app.v20_train([*delayed, *data[55:]], (0,))['ready'])
            for first, stop in ((55, 77), (77, 100)):
                with self.subTest(holdout=(first, stop)):
                    one_sided = [*data[:first],
                                 *((origin, end, [1.0], 1) for origin, end, _, _ in data[first:stop]),
                                 *data[stop:]]
                    self.assertFalse(app.v20_train(one_sided, (0,))['ready'])

    def test_live_direction_verification_uses_samples_score_and_drift(self):
        evidence = dict(n=100, days=1, brier=.20, base=.23, drift=False)
        self.assertTrue(app.v201_live_pass(evidence))
        for failure in (dict(n=99), dict(brier=.23), dict(drift=True)):
            with self.subTest(failure=failure):
                self.assertFalse(app.v201_live_pass(dict(evidence, **failure)))


class FakeSession:
    def __init__(self, body):
        self.body = body
        self.params = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        pass

    def get(self, url, *, params):
        self.params = params
        return self

    def raise_for_status(self):
        pass

    async def json(self):
        return self.body


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    def test_missing_minute_recovered_only_with_verified_tape_and_parent(self):
        engine=self.engine
        base=LATEST
        for stamp,values in (
            (base-60000,(100,101,99,100,2)),
            (base+60000,(102,104,101,103,2)),
            (base+120000,(103,105,102,104,2)),
        ):
            engine.insert(1,stamp,values,'ws')
        engine.insert(3,base,(101,105,101,104,6),'ws_backup')
        engine.db.commit()
        tape=engine.execution11
        tape.tape_link('main',base-5000,True)
        for index,price in enumerate((101,102)):
            stamp=base+index*1000
            tape.tape_feed(dict(data=[dict(T=stamp,p=price,v=1,i=f'repair-{index}',S='Buy')]),stamp,'main')
        tape.finalize(base+app.STEP+20000)
        row=engine.db.execute('SELECT o,h,l,c,v,source FROM candles WHERE tf=1 AND s=?',(base,)).fetchone()
        self.assertEqual(tuple(row),(101,102,101,102,2,'tape_price'))
        self.assertEqual(tape.tape_diag['price_recovered'],1)
        self.assertEqual(engine.db.execute('SELECT status FROM tape1100 WHERE s=?',(base,)).fetchone()[0],'ok')

    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.db_path = Path(self.directory.name) / 'smc900.sqlite3'
        self.engine = app.Engine(self.db_path)
        for db in (self.engine.db, self.engine.macro131.db, self.engine.auto40.db,self.engine.bonus_trial.db,self.engine.toobit_paper.db,self.engine.bybit_score.db,self.engine.bybit_live.db,
                   self.engine.terminal20.reversal_db):
            self.addCleanup(db.close)

    def test_forming_snapshots_stay_separate_from_closed_candles(self):
        engine=self.engine
        start=app.bucket(END,240)
        t=start+10000
        engine.begin(start)
        engine.feed(dict(op='subscribe',success=True),start)

        def snapshot(tf, close, emitted, confirmed=False):
            return dict(topic=f'kline.{tf}.BTCUSDT',ts=emitted,data=[dict(start=start,open=100,
                        high=110,low=99,close=close,volume=10,confirm=confirmed)])

        for i,tf in enumerate(app.TFS):
            engine.feed(snapshot(tf,101+i,t),t)
        engine.feed(snapshot(1,99,t-5000),t+1000)
        with patch.object(app,'now',return_value=t+1000):
            for i,tf in enumerate(app.TFS):
                with self.subTest(tf=tf):
                    state=engine.state(tf)
                    self.assertEqual(state['forming'],[start,100.,110.,99.,101.+i,10.])
                    self.assertFalse(any(row['s']==start for row in state['candles']))

        t=start+61000
        engine.feed(snapshot(1,108,t,confirmed=True),t)
        engine.feed(snapshot(1,99,t-3000),t+100)
        with patch.object(app,'now',return_value=t+100):
            state=engine.state(1)
            self.assertIsNone(state['forming'])
            self.assertEqual(state['candles'][-1]['c'],108.)
            self.assertIsNotNone(engine.state(3)['forming'])
        with patch.object(app,'now',return_value=t+31000):
            self.assertIsNone(engine.state(3)['forming'])

    async def test_xgb_chart_replays_history_without_alert_and_reports_one_new_signal(self):
        engine=self.engine
        chart=engine.terminal20.xgb
        step=app.STEP
        old=END
        new=old+step
        engine.telegram=engine.connected=engine.ack=True
        engine.research_alerts['xgb']=True
        def marker(s):
            return dict(s=s,side=1,p=.72,entry=100.,sl=90.,tp1=110.,tp2=115.,tp3=120.,
                        active=True,stop=90.,hits=[False]*3,closed_s=None,status='open',last_s=s)

        engine.insert(3,old,(98,102,97,100,5),'ws')
        with patch.object(app.xgb_reversal,'replay',return_value=([marker(old)],None)):
            await chart.update(3,old+step+16000)
        self.assertEqual(engine.db.execute('SELECT count(*) FROM outbox').fetchone()[0],0)
        engine.insert(3,new,(99,103,98,100,5),'ws')
        t=new+step+16000
        with (patch.object(app,'now',return_value=t),
              patch.object(app.xgb_reversal,'replay',return_value=([marker(new)],None)) as replay):
            await chart.update(3,t)
            await chart.update(3,t+1000)
            replay.assert_called_once()
            queued=[row[0] for row in engine.db.execute('SELECT msg FROM outbox')]
            self.assertEqual(len(queued),1)
            self.assertTrue(queued[0].startswith(app.RESEARCH_ALERT_PREFIX['xgb']))
            async with TestClient(TestServer(app.make_app(engine,run=False))) as client:
                async with client.get('/api/state?tf=3') as response:
                    data=(await response.json())['xgb_reversal']
                self.assertEqual([row['s'] for row in data['signals']],[old,new])
                self.assertEqual(data['latest']['s'],new)
                async with client.get(f'/api/chart-history?tf=3&before={new}') as response:
                    historical=(await response.json())['xgb_reversal']
                self.assertEqual([row['s'] for row in historical['signals']],[old])
                self.assertIsNone(historical['latest'])

    async def test_xgb_selection_is_saved_on_the_original_3m_marker(self):
        engine = self.engine
        chart = engine.terminal20.xgb
        stamp = END
        signal = dict(s=stamp, side=1, p=.72, entry=100., sl=90., tp1=110., tp2=115.,
                      tp3=120., active=True, stop=90., hits=[False]*3,
                      closed_s=None, status='open', last_s=stamp)
        engine.insert(3, stamp, (98, 102, 97, 100, 5), 'ws')
        with (patch.object(app.xgb_reversal, 'replay', return_value=([signal], None)),
              patch.object(chart, 'fit_selection', return_value=(object(), 250)),
              patch.object(app.xgb_selection, 'make_features', return_value={stamp: (1.,)*5}),
              patch.object(app.xgb_selection, 'predict', return_value=.001)):
            await chart.update(3, stamp + app.STEP + 16000)
        state = chart.state(3, stamp, stamp + app.STEP)
        self.assertEqual(state['selection'], {'ready': True, 'n': 250})
        self.assertTrue(state['signals'][0]['selected'])
        self.assertEqual(state['signals'][0]['p'], .72)
        reopened = app.XGBChart(engine, chart.db)
        self.assertTrue(reopened.state(3, stamp, stamp + app.STEP)['signals'][0]['selected'])
        self.assertNotIn('selection', reopened.state(1, stamp, stamp + app.STEP))

    async def test_xgb_burst_waits_for_verified_minutes_and_serves_3m_only(self):
        engine = self.engine
        burst = engine.terminal20.burst
        stamp = END
        confirmed = stamp + app.STEP
        observed = confirmed + 16000
        candle = dict(s=stamp, o=100., h=101., l=99., c=100., v=5.)
        mark = dict(s=stamp, confirmed=confirmed, side=-1, p=.57, entry=100., threshold=.3)
        engine.insert(3, stamp, (100, 101, 99, 100, 5), 'ws')
        with (patch.object(burst, 'read_source', side_effect=[([], {}), ([candle], {})]) as read,
              patch.object(burst.tracker, 'update', return_value=([mark], {'ready': True, 'n': 650})) as model):
            await burst.update(observed)
            self.assertIsNone(burst.last)
            self.assertIn('수신 대기', burst.state(3, stamp, confirmed)['status'])
            await burst.update(observed + 1000)
            model.assert_not_called()
            await burst.update(observed + 12000)
            await burst.update(observed + 13000)
            self.assertEqual(read.call_count, 2)
            model.assert_called_once()
        async with TestClient(TestServer(app.make_app(engine, run=False))) as client:
            async with client.get('/api/state?tf=3') as response:
                active = (await response.json())['xgb_burst']
                self.assertEqual(active['signals'], [mark])
                self.assertTrue(active['ready'])
            async with client.get(f'/api/chart-history?tf=3&before={confirmed}') as response:
                self.assertEqual((await response.json())['xgb_burst']['signals'], [mark])
            async with client.get('/api/state?tf=5') as response:
                self.assertEqual((await response.json())['xgb_burst']['signals'], [])
            self.assertEqual(engine.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 0)

    def test_reversal_marker_uses_newest_confirmed_candle_and_stays_fixed(self):
        e = self.engine
        terminal = e.terminal20
        rows = reversal_candles()
        stamp = rows[-1]['s']
        for row in rows:
            e.insert(1, row['s'], tuple(row[k] for k in ('o', 'h', 'l', 'c', 'v')), 'ws_backup')
        e.insert(1, END, (100, 103, 88, 102, 3), 'ws_backup')
        side, features, _ = app.reversal_setup(rows, 1)
        model = dict(ready=True, n=120, w=[2.] + [0.] * len(features), calibration=None)
        terminal.snapshot['reversal'] = {'1': dict(model, ready=False)}
        t = END + 16000
        terminal.started = END - 1000
        e.connected = e.ack = True
        e.telegram = True
        e.research_alerts['reversal'] = True
        e.last = t
        terminal.reversal_tick(t)
        self.assertEqual(terminal.reversal_marks(1, stamp - 60000, END + 60000), [])
        self.assertIsNone(app.pending_telegram(e, app.now()))
        terminal.snapshot['reversal']['1'] = model
        terminal.reversal_tick(t + 1000)
        saved = terminal.reversal_marks(1, stamp - 60000, END + 60000)
        self.assertEqual([(x['s'], x['tf'], x['side']) for x in saved], [(stamp, 1, side)])
        self.assertGreater(saved[0]['p'], .5)
        terminal.snapshot['reversal']['1'] = dict(model, w=[3.] + [0.] * len(features))
        terminal.reversal_tick(t + 2000)
        self.assertEqual(terminal.reversal_marks(1, stamp - 60000, END + 60000), saved)
        self.assertEqual(terminal.reversal_marks(3, stamp - 60000, END + 60000), [])
        self.assertEqual(e.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)
        self.assertIsNotNone(app.pending_telegram(e, app.now()))

    def test_live_models_train_on_causal_disjoint_forecasts(self):
        db = self.engine.db
        asof = END
        minute = 60000

        def add(minutes_before, features, y, created_offset=-18000, available=None):
            start = asof - minutes_before * minute
            created = start + created_offset
            label_at = start + 5 * minute + 45000 if available is None else available
            db.execute('''INSERT INTO forecast2000(tf,s,horizon,created,start,x,y,available)
                          VALUES (1,?,5,?,?,?,?,?)''',
                       (start - minute, created, start, json.dumps(features), y, label_at))
            return created, label_at, features, y

        price = add(20, [.10] * 10, 1)
        flow = add(10, [-.20] * 14, 0, created_offset=-29000)
        add(12, [.30] * 14, 1)
        add(30, [.40] * 10, 1, available=asof - 25 * minute - 1)
        add(40, [.50] * 10, 1, available=asof)
        add(50, [.60] * 10, 1, created_offset=0)
        db.commit()

        def capture(data, indices):
            return dict(n=len(data), ready=False, examples=list(data))

        with patch.object(app, 'v20_train', side_effect=capture):
            models = app.v20_live_models(self.db_path, asof)['models']
        for name in ('price', 'structure', 'combined'):
            with self.subTest(expert=name):
                self.assertCountEqual(models[f'1:5:{name}']['examples'], [price, flow])
                self.assertEqual(models[f'1:5:{name}']['source'], 'live')
        self.assertEqual(models['1:5:flow']['examples'], [flow])

    def test_ready_live_models_take_precedence_over_history(self):
        terminal = self.engine.terminal20
        price = '1:5:price'
        structure = '1:5:structure'
        history = {price: dict(ready=True, n=400, source='history'),
                   structure: dict(ready=True, n=300, source='history')}
        live = {price: dict(ready=True, n=100, source='live'),
                structure: dict(ready=False, n=500, source='live')}
        terminal.use_models({'models': history}, {'at': END, 'models': live})
        self.assertEqual(terminal.snapshot['models'], {price: live[price], structure: history[structure]})

    def test_live_direction_excludes_drifted_model_without_prior_dashboard_request(self):
        e = self.engine
        terminal = e.terminal20
        t = END + 16000
        for row in trend_candles():
            e.insert(1, row['s'], tuple(row[k] for k in ('o', 'h', 'l', 'c', 'v')), 'ws_backup')
        e.connected = e.ack = True
        e.last = t
        terminal.snapshot['models'] = {
            f'1:5:{name}': dict(ready=True, n=120, w=[2.0] + [0.0] * len(app.V20_EXPERTS[name]))
            for name in ('price', 'structure')
        }
        recorded = json.dumps({'price': .9, 'structure': .1})
        for i in range(20):
            start = END - (i + 2) * 300000
            e.db.execute('''INSERT INTO forecast2000(tf,s,horizon,created,start,p,base,y,available)
                            VALUES (1,?,5,?,?,?,.5,0,?)''',
                         (start - 60000, start - 30000, start, recorded, start + 316000))

        self.assertEqual(terminal.cache, {})
        market = {'frames': [{'minutes': 1, 'futures_delta': 10}], 'premium': 0}
        decision = terminal.direction_consensus42(1, t, market)
        self.assertEqual(decision['diagnostics']['price']['research'], 1)
        self.assertEqual(decision['diagnostics']['price']['reason'], '최근 성능 저하')
        self.assertIsNone(decision['models']['price'])
        self.assertEqual(decision['models']['structure'], 1)
        self.assertEqual(decision['side'], 0)

    def test_relaxed_consensus_uses_only_its_own_timeframe_model_and_trade_feeds(self):
        e=self.engine
        terminal=e.terminal20
        e.connected=e.ack=True
        e.last=END
        terminal.snapshot['models']={
            f'{tf}:5:price':dict(ready=True,n=150,w=[bias]+[0.]*len(app.V20_EXPERTS['price']))
            for tf,bias in ((1,.16),(3,-.16),(5,-.16))
        }
        market={'frames':[{'minutes':1,'futures_delta':4,'spot_delta':4},
                          {'minutes':3,'futures_delta':-4,'spot_delta':-4},
                          {'minutes':5,'futures_delta':-4,'spot_delta':None}]}
        with patch.object(terminal,'features',return_value=(END,[0.]*10,'range',1.)):
            decisions=[terminal.direction_consensus42(tf,END,market) for tf in (1,3,5)]
        self.assertEqual([(r['side'],r['agreement']) for r in decisions],
                         [(1,'relaxed'),(-1,'relaxed'),(0,None)])
        self.assertIn('Coinbase 현물 체결 압력 확인 대기',decisions[2]['reasons'])

    def test_chart_profile_only_displays_verified_quote_volume_in_its_window(self):
        terminal = self.engine.terminal20
        t = END + 300000 + 1000
        start = END - 30 * 60000
        empty = terminal.profile(t)
        self.assertEqual((empty['n'], empty['total'], empty['start'], empty['end']), (0, 30, start, END))
        self.assertIsNone(empty['poc'])
        self.assertEqual(empty['chart_levels'], [])

        terminal.record_profile(start, 'strict', {
            'buy': (start, 100, 2, 'Buy'), 'sell': (start, 100, 1, 'Sell'),
        })
        terminal.record_profile(END - 60000, 'anchored_open', {
            'other': (END - 60000, 108, 1, 'Sell'),
        })
        for stamp, grade in ((start - 60000, 'strict'), (END, 'strict'), (start + 60000, 'missing')):
            terminal.record_profile(stamp, grade, {'out': (stamp, 120, 1000, 'Buy')})

        profile = terminal.profile(t)
        self.assertEqual((profile['n'], profile['poc']), (2, 100))
        self.assertEqual(profile['levels'][0], {'price': 100, 'buy': 200, 'sell': 100})
        self.assertEqual(profile['chart_levels'], [
            {'lo': 99.5, 'hi': 100.5, 'volume': 300},
            {'lo': 107.5, 'hi': 108.5, 'volume': 108},
        ])

    def test_chart_profile_caps_bins_without_losing_observed_quote_volume(self):
        terminal = self.engine.terminal20
        stamp = END - 60000
        prices = list(range(1000, 1500, 10)) + list(range(3000, 3500, 10))
        terminal.record_profile(stamp, 'strict', {
            str(price): (stamp, price, 2, 'Buy') for price in prices
        })

        profile = terminal.profile(END + 300000)
        bars = profile['chart_levels']
        self.assertEqual(profile['poc'], max(prices))
        self.assertEqual(len(profile['levels']), 10)
        self.assertLessEqual(len(bars), 64)
        self.assertEqual(sum(bar['volume'] for bar in bars), 2 * sum(prices))
        self.assertFalse(any(bar['lo'] <= 2300 <= bar['hi'] for bar in bars))
        for price in prices:
            self.assertEqual(sum(bar['lo'] <= price <= bar['hi'] for bar in bars), 1)

    async def recover_first_frame(self, body):
        session = FakeSession(body)

        class StopAfterRequest(Exception):
            pass

        async def stop(delay):
            self.assertEqual(delay, .15)
            raise StopAfterRequest

        with (patch.object(app, 'ClientSession', return_value=session),
              patch.object(app, 'now', return_value=END + 21000),
              patch.object(self.engine.execution11, 'writable', return_value=True),
              patch.object(self.engine, 'rest_due', {tf:END+app.STEP for tf in app.TFS if tf!=3}),
              patch.object(app.asyncio, 'sleep', side_effect=stop)):
            with self.assertRaises(StopAfterRequest):
                await app.recover(self.engine)
        self.assertEqual(session.params['interval'], '3')
        return session.params

    async def test_latest_closed_candle_is_persisted_without_overwriting_ws(self):
        older = LATEST - app.STEP
        self.engine.insert(3, older, VALUES, 'ws', {'buy': 2, 'sell': 1})
        self.engine.db.commit()
        params = await self.recover_first_frame(payload(candle()))
        self.assertEqual(params['start'], LATEST)
        self.assertEqual(params['end'], END - 1)
        with closing(sqlite3.connect(self.db_path)) as db:
            rows = db.execute('SELECT s,c,source,flow_ok FROM candles WHERE tf=3 ORDER BY s').fetchall()
        self.assertEqual(rows, [(older, VALUES[3], 'ws', 1), (LATEST, VALUES[3], 'rest', 0)])
        self.assertEqual(len(self.engine.contiguous(3, END, 2)), 2)

    async def test_invalid_batch_does_not_write_valid_prefix(self):
        await self.recover_first_frame(payload(candle(), candle(END)))
        self.assertEqual(self.engine.rows(3, END), [])
        self.assertIn(3, self.engine.rest_errors)

    async def test_rest_recovery_pauses_on_unclassified_403(self):
        denied = FakeSession(None)
        denied.status = 403
        denied.content = type('Body', (), {'read': unittest.mock.AsyncMock(return_value=b'Forbidden')})()
        with patch.object(denied, 'get', return_value=denied) as get:
            rows, error, wait = await app.read_recovery_candles(self.engine,denied,3,LATEST,END)
        self.assertEqual([call.args[0] for call in get.call_args_list], [app.REST])
        self.assertEqual((rows,wait), ({},660000))
        self.assertIn('접근 거부',error)
        self.assertEqual(self.engine.rest_host,app.REST)

    async def test_rest_recovery_pauses_all_hosts_for_known_restrictions(self):
        for message, wait in ((b'access too frequent',660000),
                              (b'Service unavailable from a restricted location',3600000)):
            with self.subTest(message=message):
                denied = FakeSession(None)
                denied.status = 403
                denied.content = type('Body', (), {'read': unittest.mock.AsyncMock(return_value=message)})()
                with patch.object(denied, 'get', return_value=denied) as get:
                    rows, _, cooldown = await app.read_recovery_candles(self.engine,denied,3,LATEST,END)
                self.assertEqual((rows,cooldown), ({},wait))
                get.assert_called_once()

    def test_captured_recovery_is_atomic_and_only_fills_missing_candles(self):
        older = LATEST-app.STEP
        self.engine.insert(3,older,VALUES,'ws',{'buy':2,'sell':1})
        self.engine.insert(3,END,VALUES,'ws')
        self.engine.db.commit()
        path = self.db_path.with_name('capture.json')

        def entry(stamp, alternative):
            return dict(interval=3,start=stamp,responses={
                'api.bybit.com':dict(payload(candle(stamp)),time=END),
                'api.bytick.com':dict(payload(candle(stamp,alternative)),time=END),
            })

        path.write_text(json.dumps([entry(LATEST,VALUES),entry(older,(1,2,1,2,1))]))
        with self.assertRaises(ValueError):
            app.restore_captured_bybit(self.engine,path,END)
        self.assertEqual([r['s'] for r in self.engine.rows(3,END)], [older])

        path.write_text(json.dumps([entry(LATEST,VALUES),entry(older,VALUES)]))
        self.assertEqual(app.restore_captured_bybit(self.engine,path,END),1)
        self.assertEqual(app.restore_captured_bybit(self.engine,path,END),0)
        self.assertEqual([r['source'] for r in self.engine.rows(3,END)], ['ws','rest'])

    async def test_health_version(self):
        async with TestClient(TestServer(app.make_app(self.engine, run=False))) as client:
            response = await client.get('/health')
            self.assertEqual(response.status, 200)
            self.assertEqual(await response.json(), {'server': 'ok', 'version': app.VERSION})

    async def test_demo_unavailable_without_operator_credentials(self):
        with patch.dict('os.environ',{'BYBIT_DEMO_ENABLED':'0'}):
            async with TestClient(TestServer(app.make_app(self.engine,password='test-pass',run=False))) as client:
                response=await client.get('/api/demo47')
                self.assertEqual(response.status,401)
                headers={'Authorization':'Basic '+base64.b64encode(b'admin:test-pass').decode(),'X-SMC47':'demo'}
                response=await client.get('/api/demo47',headers=headers)
                self.assertEqual(await response.json(),{'enabled':False,'orders':[]})
                response=await client.post('/api/demo47',headers=headers,json={'action':'place','confirm':True})
                self.assertEqual(response.status,503)

    async def test_toobit_endpoint_can_toggle_only_paper_with_admin_auth(self):
        async with TestClient(TestServer(app.make_app(self.engine,password='test-pass',run=False))) as client:
            response=await client.post('/api/toobit-paper',json={'enabled':False})
            self.assertEqual(response.status,401)
            auth='Basic '+base64.b64encode(b'admin:test-pass').decode()
            headers={'Authorization':auth,'X-SMC50':'paper'}
            response=await client.post('/api/toobit-paper',headers=headers,json={'enabled':True,'live':True})
            self.assertEqual(response.status,400)
            response=await client.post('/api/toobit-paper',headers=headers,json={'enabled':False})
            state=await response.json()
            self.assertEqual((state['mode'],state['enabled'],state['live']),('PAPER',False,False))

    async def test_bybit_live_approval_requires_auth_and_does_not_expose_limits(self):
        with patch.dict('os.environ',{'BYBIT_LIVE_KEY':'','BYBIT_LIVE_SECRET':''}):
            self.engine.bybit_live.api_key=self.engine.bybit_live.secret=''
            async with TestClient(TestServer(app.make_app(self.engine,password='test-pass',run=False))) as client:
                body={'enabled':True,'confirm':True,'leverage':50,'max_margin':10,'daily_loss':None}
                response=await client.post('/api/bybit-live',json=body)
                self.assertEqual(response.status,401)
                headers={'Authorization':'Basic '+base64.b64encode(b'admin:test-pass').decode(),
                         'X-SMC50':'bybit-live'}
                response=await client.post('/api/bybit-live',headers=headers,json=dict(body,confirm=False))
                self.assertEqual(response.status,400)
                response=await client.post('/api/bybit-live',headers=headers,json=body)
                state=await response.json()
                self.assertEqual((state['armed'],state['credentials'],state['account_ready']),(True,False,False))
                self.assertEqual((state['limits']['leverage'],state['limits']['max_margin'],state['limits']['daily_loss']),
                                 (50,'10',None))
                response=await client.get('/api/bybit-live')
                self.assertNotIn('limits',await response.json())

                response=await client.get('/api/bybit-executor',headers=headers)
                self.assertEqual(response.status,409)
                response=await client.post('/api/bybit-live',headers=headers,json=dict(body,executor='local'))
                self.assertEqual((await response.json())['limits']['executor'],'local')
                response=await client.get('/api/bybit-executor')
                self.assertEqual(response.status,401)
                response=await client.get('/api/bybit-executor',headers=headers)
                policy=await response.json()
                self.assertIsNone(policy['selected'])
                self.assertEqual(policy['board'],[])
                report_headers=dict(headers,**{'X-SMC50':'bybit-executor'})
                report=dict(credentials=True,ready=True,verified=False,active=False,attempts=0,fee='0.00055')
                response=await client.post('/api/bybit-executor',headers=report_headers,json=report)
                self.assertEqual(response.status,200)
                response=await client.get('/api/bybit-live')
                pending=await response.json()
                self.assertTrue(pending['account_ready'])
                self.assertFalse(pending['demo_verified'])
                self.assertIn('로컬 데모',pending['reason'])

    async def test_accuracy_report_handles_empty_database(self):
        async with TestClient(TestServer(app.make_app(self.engine, run=False))) as client:
            home = await client.get('/')
            self.assertIn('href="/accuracy-v42"', await home.text())
            response = await client.get('/accuracy-v42')
            self.assertEqual(response.status, 200)
            page = await response.text()
            self.assertIn('전체 후보 0건', page)
            self.assertIn('동일 국면 강화 후보', page)
            self.assertIn('최근 후보 추적', page)
            self.assertIn('이후 3일', page)

    async def test_telegram_queue_accepts_only_final_signal(self):
        self.engine.telegram = True
        self.engine.queue('V13 통합 AI | 연구 후보 | LONG')
        self.engine.queue('V11 독립 검증 후보 | SHORT')
        self.engine.queue('V13 통합 AI | 검증 후보 | LONG')
        messages = self.engine.db.execute('SELECT msg FROM outbox').fetchall()
        self.assertEqual(len(messages),1)
        self.assertTrue(messages[0][0].startswith('V13 통합 AI | 검증 후보 | LONG'))

    def test_operations_flow_recovery_uses_verified_minutes_only(self):
        e = self.engine
        t = END + app.STEP + 16000
        for i in range(3):
            stamp = END + i * 60000
            e.insert(1, stamp, (100, 101, 99, 100, 3), 'rest')
            e.db.execute("""INSERT INTO flow1200(tf,s,buy,sell,oi,status,book_n)
                         VALUES(1,?,2,1,?, 'ok',0)""", (stamp, 100+i))
        e.insert(3, END, (100, 101, 99, 100, 9), 'rest')
        app.repair_recent_flow(e,t)
        status = e.db.execute('SELECT status,buy,sell,oi FROM flow1200 WHERE tf=3 AND s=?',
                              (END,)).fetchone()
        self.assertEqual(tuple(status), ('ok',6,3,102))
        e.db.execute('UPDATE flow1200 SET oi=NULL WHERE tf=3 AND s=?',(END,))
        app.repair_recent_flow(e,t)
        self.assertEqual(e.db.execute('SELECT oi FROM flow1200 WHERE tf=3 AND s=?',(END,)).fetchone()[0],102)
        self.assertIsNone(e.db.execute('SELECT oi FROM flow1200 WHERE tf=3 AND s=?',(END-app.STEP,)).fetchone())

    async def test_external_consensus_records_confirmed_signal_once(self):
        engine = self.engine
        study = engine.terminal20.ensemble
        hour = 3600000
        close = END // (24 * hour) * (24 * hour) + hour
        stamp, t = close - app.STEP, close + 17000
        engine.connected = engine.ack = True
        engine.telegram = True
        engine.research_alerts['external'] = True
        engine.external_alert_since = close - 1
        engine.last = t
        detail = {'s': stamp, 'oi': .001, 'cvd': 5, 'side': 1}
        market = {'end': close, 'premium': None, 'liquidation': {}}
        async def feed(_session, name, _url, _stamp):
            return (10, '확인') if name == 'binance' else (.08, '확인')
        with (patch.object(app, 'now', return_value=t),
              patch.object(app, 'chart_studies', return_value={'confluence': detail}),
              patch.object(app, 'market_flow42', return_value=market),
              patch.object(study, 'read_venue', side_effect=feed)):
            venues = {}
            await study.evaluate(None, t, close, venues)
            await study.evaluate(None, t, close, venues)
            await app.ExternalConsensus(engine).evaluate(None, t, close, venues)
        self.assertEqual(study.status['side'], 1)
        marks = study.snapshot(3, stamp, close)['signals']
        self.assertEqual(len(marks), 1)
        self.assertEqual(marks[0]['side'], 1)
        self.assertEqual(app.ExternalConsensus(engine).snapshot(3, stamp, close)['signals'], marks)
        self.assertEqual(study.snapshot(5, stamp, close)['signals'], [])
        messages = [row['msg'] for row in engine.db.execute('SELECT msg FROM outbox')]
        self.assertEqual(len(messages), 1)
        self.assertTrue(messages[0].startswith(app.RESEARCH_ALERT_PREFIX['external'] + '🟢 LONG (롱) · BTCUSDT · 3분\n'))
        self.assertIn('Binance 현물, OKX, Kraken', messages[0])

    def test_confluence_alert_requires_new_verified_candle_and_queues_once(self):
        e = self.engine
        stamp = END
        close = stamp + app.STEP
        t = close + 16000
        e.telegram = e.connected = e.ack = True
        e.last = t
        e.insert(3, stamp, (100, 101, 99, 100, 5), 'ws')
        e.confluence_alert_since = close
        with patch.object(app, 'chart_studies') as study:
            app.confluence_alert_tick(e, t)
            e.research_alerts['confluence'] = True
            app.confluence_alert_tick(e, t)
            study.assert_not_called()
            e.confluence_alert_since = close - 1
            study.return_value = {'confluence': {'s': stamp, 'oi': None, 'cvd': 2.}, 'signals': []}
            app.confluence_alert_tick(e, t)
            self.assertIsNone(e.confluence_alert_checked)
            mark = dict(kind='confluence', s=stamp, side=1, level=100., regime=1)
            study.return_value = {'confluence': {'s': stamp, 'oi': .001, 'cvd': 2.}, 'signals': [mark]}
            app.confluence_alert_tick(e, t)
            app.confluence_alert_tick(e, t)
            e.confluence_alert_checked = None
            app.confluence_alert_tick(e, t)
        messages = [row['msg'] for row in e.db.execute('SELECT msg FROM outbox')]
        self.assertEqual(len(messages), 1)
        self.assertTrue(messages[0].startswith(app.RESEARCH_ALERT_PREFIX['confluence'] + '🟢 LONG (롱) · ' + e.symbol + ' · 3분\n'))
        self.assertIn('📍 기준가 100.00', messages[0])
        self.assertIn('OI +0.10%', messages[0])

    async def test_research_alert_settings_require_admin_and_persist_independently(self):
        e = self.engine
        e.telegram = True
        headers = {'Authorization': 'Basic ' + base64.b64encode(b'admin:test-secret').decode()}
        settings = '/api/research-alerts'
        defaults = {'reversal': False, 'multi': False, 'xgb': False, 'confluence': False, 'external': False, 'rf': False, 'harmonic': True, 'smc': True, 'heat_ai': False, 'turn': False, 'absorb': True, 'ivwall': True}
        async with TestClient(TestServer(app.make_app(e, password='test-secret', run=False))) as client:
            state = await client.get('/api/state?tf=3')
            state = await state.json()
            self.assertEqual(state['research_alerts'], defaults)
            self.assertNotIn('rf_alert_status', state)
            self.assertIsNone(state['rf_plus'])
            denied = await client.post(settings, json={'xgb': True})
            self.assertEqual(denied.status, 401)
            for body in ({}, [], {'unknown': True}, {'multi': 1}, {'reversal': True, 'multi': 'off'}, {'xgb': 1},
                         {'rf_frames': [1,5]}, {'rf_auto_anchor': True}, {'rf': True}):
                with self.subTest(body=body):
                    invalid = await client.post(settings, headers=headers, json=body)
                    self.assertEqual(invalid.status, 400)
                    self.assertEqual(e.research_alerts, defaults)

            enabled = await client.post(settings, headers=headers, json={'reversal': True})
            self.assertEqual(enabled.status, 200)
            self.assertEqual(await enabled.json(), dict(defaults, reversal=True))
            e.queue_research('reversal', '저장 이후 최초 반전 후보')
            both = await client.post(settings, headers=headers, json={'multi': True})
            self.assertEqual(await both.json(), dict(defaults, reversal=True, multi=True))
            e.queue_research('multi', '별도로 유지되는 다중 후보')
            xgb = await client.post(settings, headers=headers, json={'xgb': True})
            self.assertEqual(await xgb.json(), dict(defaults, reversal=True, multi=True, xgb=True))
            e.queue_research('xgb', '별도로 유지되는 XGBoost 후보')
            disabled = await client.post(settings, headers=headers, json={'reversal': False, 'xgb': False})
            self.assertEqual(await disabled.json(), dict(defaults, multi=True))
            queued = e.db.execute('SELECT msg,status FROM outbox ORDER BY id').fetchall()
            self.assertEqual([r['status'] for r in queued], ['expired', 'pending', 'expired'])
            self.assertIn('다중 후보', app.pending_telegram(e, app.now())['msg'])
            again = await client.post(settings, headers=headers, json={
                'reversal': True, 'xgb': True, 'confluence': True, 'external': True, 'harmonic': True, 'heat_ai': True, 'turn': True})
            self.assertEqual(await again.json(), dict(dict.fromkeys(defaults, True), rf=False))
            self.assertEqual([r[0] for r in e.db.execute('SELECT status FROM outbox ORDER BY id')],
                             ['expired', 'pending', 'expired'])
            self.assertEqual(e.queue_research('rf', 'RF 후보'), 0)

        reopened = app.Engine(self.db_path)
        try:
            self.assertEqual(reopened.research_alerts, dict(dict.fromkeys(defaults, True), rf=False))
        finally:
            for db in (reopened.terminal20.reversal_db, reopened.auto40.db, reopened.bonus_trial.db,reopened.toobit_paper.db,reopened.bybit_score.db,reopened.bybit_live.db,
                       reopened.macro131.db, reopened.db):
                db.close()

    async def test_telegram_dispatch_keeps_final_and_test_ahead_of_opted_in_research(self):
        e = self.engine
        e.telegram = True
        e.queue_research('reversal', '기본 꺼짐')
        e.queue_research('multi', '기본 꺼짐')
        e.queue_research('xgb', '기본 꺼짐')
        self.assertIsNone(app.pending_telegram(e, app.now()))

        e.research_alerts['reversal'] = True
        e.queue_research('reversal', '선택한 반전 후보')
        e.queue_research('multi', '꺼져 있는 다중 후보')
        e.research_alerts['xgb'] = True
        e.queue_research('xgb', '선택한 XGBoost 후보')
        e.queue('V13 통합 AI | 검증 후보 | LONG')
        e.db.execute('INSERT INTO outbox(at,msg) VALUES (?,?)', (app.now(), app.TELEGRAM_COPY_TEST))
        dispatched = []
        for _ in range(2):
            next_message = app.pending_telegram(e, app.now())
            dispatched.append(next_message['msg'])
            e.db.execute("UPDATE outbox SET status='sent' WHERE id=?", (next_message['id'],))
        self.assertCountEqual(dispatched, ['V13 통합 AI | 검증 후보 | LONG', app.TELEGRAM_COPY_TEST])
        self.assertIn('선택한 반전 후보', app.pending_telegram(e, app.now())['msg'])

        e.research_alerts['reversal'] = False
        self.assertIn('선택한 XGBoost 후보', app.pending_telegram(e, app.now())['msg'])
        e.research_alerts['xgb'] = False
        self.assertIsNone(app.pending_telegram(e, app.now()))

    def test_telegram_dispatch_prioritizes_rf_over_other_research(self):
        e = self.engine
        e.telegram = True
        e.research_alerts.update(rf=True, reversal=True)
        e.queue_research('reversal', '먼저 대기 중인 후보')
        e.telegram_ready.clear()
        e.queue_research('rf', '새 RF 후보')
        self.assertTrue(e.telegram_ready.is_set())
        self.assertTrue(app.pending_telegram(e, app.now())['msg'].startswith(app.RESEARCH_ALERT_PREFIX['rf']))

    async def test_telegram_receipt_records_exchange_independent_server_ack(self):
        e=self.engine
        e.telegram=True
        e.research_alerts['rf']=True
        e.queue_research('rf','🟢 LONG (롱) · BTCUSDT · 1분\n신호 ID rf-180000-1-1')
        queued=e.db.execute('SELECT id,at FROM outbox').fetchone()
        responded=asyncio.Event()

        async def mock_send(*args):
            responded.set()
            return 200,{'ok':True}

        with patch.object(app,'telegram_send_copy',side_effect=mock_send):
            task=asyncio.create_task(app.notify(e))
            try:
                await asyncio.wait_for(responded.wait(),1)
                key=f'ops_tg:{queued["at"]}:{queued["id"]}'
                receipt=json.loads(e.db.execute('SELECT v FROM meta922 WHERE k=?',(key,)).fetchone()[0])
                self.assertLessEqual(queued['at'],receipt['started'])
                self.assertEqual(receipt['finished'],receipt['ack'])
                self.assertEqual(e.db.execute('SELECT status FROM outbox').fetchone()[0],'sent')
            finally:
                task.cancel()
                await asyncio.gather(task,return_exceptions=True)

    def test_telegram_research_price_buttons_use_korean_labels_and_exact_values(self):
        message = '다중 SMC 연구\n📍 지정가  49,999.50\n🎯 목표가  50,200.00\n🛑 손절가  49,900.25'
        payload = app.telegram_payload('test-chat', message)
        buttons = payload['reply_markup']['inline_keyboard'][0]
        self.assertEqual([(b['text'], b['copy_text']['text']) for b in buttons],
                         [('지정가 복사', '49999.50'), ('목표가 복사', '50200.00'), ('손절가 복사', '49900.25')])

    def test_telegram_long_shows_signed_roe_and_leverage_note(self):
        message = (app.RESEARCH_ALERT_PREFIX['xgb'] + '🟢 LONG (롱) · BTCUSDT · 3분\n'
                   '📍 진입가 100.00\n🎯 목표가 104.00\n🛑 손절가 96.00')
        payload = app.telegram_payload('fixture', message)
        self.assertEqual(payload['parse_mode'], 'HTML')
        self.assertIn('목표가  <code>104.00</code> · +200.00%', payload['text'])
        self.assertIn('손절가  <code>96.00</code> · -200.00%', payload['text'])
        self.assertIn('50배 예상 ROE · 수수료·펀딩 제외', payload['text'])
        self.assertEqual([b['copy_text']['text'] for b in payload['reply_markup']['inline_keyboard'][0]],
                         ['100.00', '104.00', '96.00'])

    def test_telegram_short_shows_signed_roe_on_each_target(self):
        message = (app.RESEARCH_ALERT_PREFIX['xgb'] + '▼ 고점 반전(숏)\n📍 진입가 2,000.00\n'
                   '🛑 손절가 2,010.00\n1차 목표가 1,990.00\n2차 목표가 1,980.00\n'
                   '3차 목표\n🎯 목표가 1,970.00')
        payload = app.telegram_payload('fixture', message)
        for line in ('손절가  <code>2010.00</code> · -25.00%', '1차 목표가 1,990.00 · +25.00%',
                     '2차 목표가 1,980.00 · +50.00%', '목표가  <code>1970.00</code> · +75.00%'):
            self.assertIn(line, payload['text'])
        self.assertEqual([b['copy_text']['text'] for b in payload['reply_markup']['inline_keyboard'][0]],
                         ['2000.00', '1970.00', '2010.00'])

    def test_telegram_rf_plus_title_keeps_copy_buttons_and_roe(self):
        self.assertEqual(app.RESEARCH_ALERT_PREFIX['rf'], 'RF 강화 | 신호 | ')
        tail = ['12/10 09:31 KST · 확정봉', '모델 점수 +0.412 · 기준 0.300', '', '📍 진입가 2,000.00',
                '🎯 목표가 2,040.00', '🛑 손절가 1,960.00', '최대 40분 보유', '신호 ID rfp-1']
        head = app.RESEARCH_ALERT_PREFIX['rf'] + '🟢 LONG (롱) · ETHUSDT · 1분'
        plain = app.telegram_payload('fixture', '\n'.join([head, *tail]))
        self.assertEqual(plain['text'].split('\n')[:3],
                         ['<b>🟢 LONG (롱) · ETHUSDT · 1분</b>', '⚡ RF 강화', '12/10 09:31 KST · 확정봉'])
        cloud = app.telegram_payload('fixture', '\n'.join(
            [head, app.rf_plus.CLOUD_MARK, '☁️ 선행 구름도 같은 방향 · 특별 신호', *tail]))
        self.assertEqual(cloud['text'].split('\n')[:3],
                         ['<b>⭐ 구름 필터 · 🟢 LONG (롱) · ETHUSDT · 1분</b>', '⚡ RF 강화', '☁️ 선행 구름도 같은 방향 · 특별 신호'])
        self.assertNotIn(app.rf_plus.CLOUD_MARK, cloud['text'])
        for payload in (plain, cloud):
            self.assertEqual(payload['parse_mode'], 'HTML')
            self.assertIn('진입가  <code>2000.00</code>', payload['text'])
            self.assertIn('목표가  <code>2040.00</code> · +100.00%', payload['text'])
            self.assertIn('손절가  <code>1960.00</code> · -100.00%', payload['text'])
            self.assertEqual([(b['text'], b['copy_text']['text']) for b in payload['reply_markup']['inline_keyboard'][0]],
                             [('진입가 복사', '2000.00'), ('목표가 복사', '2040.00'), ('손절가 복사', '1960.00')])
        short = app.telegram_payload('fixture', app.RESEARCH_ALERT_PREFIX['rf'] + '🔴 SHORT (숏) · ETHUSDT · 1분\n'
                                     '📍 진입가 2,000.00\n🎯 목표가 1,960.00\n🛑 손절가 2,040.00')
        self.assertTrue(short['text'].startswith('<b>🔴 SHORT (숏) · ETHUSDT · 1분</b>\n⚡ RF 강화\n'))
        self.assertIn('목표가  <code>1960.00</code> · +100.00%', short['text'])

    async def test_home_exposes_final_direction_and_waits_with_no_ready_model(self):
        async with TestClient(TestServer(app.make_app(self.engine, run=False))) as client:
            home = await client.get('/')
            html = await home.text()
            self.assertIn('id="finalSignals42"', html)
            for element in ('direction42', 'macroBanner131', 'macroPopup131', 'position', 'trades'):
                self.assertNotIn(f'id="{element}"', html)
            state = await client.get('/api/state?tf=3')
            self.assertEqual(state.status, 200)
            decisions = (await state.json())['direction42']
            self.assertEqual({k: d['side'] for k,d in decisions.items()}, {'1':0,'3':0,'5':0})
            self.assertEqual(decisions['3']['diagnostics']['price']['reason'], '실시간 연결 대기')
            self.assertEqual((await state.json())['horizon_research42']['side'],0)

    async def test_final_signal_requires_a_current_matching_qualified_unfilled_plan(self):
        db = self.engine.db
        db.execute("""
            INSERT INTO fusion1300(s,tf,side,strategy,created,lim,tp,sl,qualified)
            VALUES (1,3,1,'bos',?,100,102,99,1)
        """,(END-10000,))
        db.execute("""
            INSERT INTO live1212(s,tf,strategy,side,expiry,status,vstatus)
            VALUES (1,3,'bos',1,?,'waiting','waiting')
        """,(END+1000,))
        data={'3':{'side':1,'reasons':[]}}
        self.assertEqual(app.final_signals42(db,END,data,True)['3']['side'],1)
        self.assertEqual(app.final_signals42(db,END,data,False)['3']['side'],0)
        self.assertEqual(app.final_signals42(db,END+1000,data,True)['3']['side'],0)
        self.assertEqual(app.final_signals42(db,END,{'3':{'side':-1,'reasons':[]}},True)['3']['side'],0)
        db.execute("UPDATE live1212 SET vstatus='SL'")
        self.assertEqual(app.final_signals42(db,END,data,True)['3']['side'],0)

    async def test_trend_engine_registers_a_price_candidate_with_no_final_signal(self):
        e = self.engine
        t = END + 16000
        for row in trend_candles():
            e.insert(1, row['s'], tuple(row[k] for k in ('o', 'h', 'l', 'c', 'v')), 'ws_backup')
        e.connected = e.ack = e.telegram = True
        e.last = t
        e.multi915.mode = 'active'
        with patch.object(app, 'now', return_value=t):
            e.multi915.tick(t)
        candidates = e.db.execute("""
            SELECT m.side,m.tier,m.p,l.p,l.status,l.created,m.lim,l.lim,s.agree,m.tp,m.sl
            FROM multi915 m JOIN live1212 l USING(s,tf,strategy,side)
            JOIN context930 s USING(s,tf,strategy,side)
            WHERE m.strategy='trend_follow' AND m.tf=1
        """).fetchall()
        self.assertEqual([tuple(row)[:9] for row in candidates],
                         [(1, 'price', None, None, 'waiting', t, 10294, 10294, 1)])
        plan = candidates[0]
        stamp = END - 60000
        e.live1212.register(stamp, 1, 'bos', 1, 'price', plan['lim'], plan['tp'], plan['sl'], None, False, t)
        e.fusion13.started = t
        judged_at = t + 2000
        e.fusion13.tick(judged_at)
        shadows = e.db.execute('SELECT strategy,lim,tp,sl FROM shadow1300 ORDER BY strategy').fetchall()
        self.assertEqual([tuple(row) for row in shadows],
                         [(key, plan['lim'], plan['tp'], plan['sl']) for key in ('bos', 'trend_follow')])
        decision = e.terminal20.direction_consensus42(1, judged_at)
        self.assertEqual(decision['side'], 0)
        self.assertEqual(app.final_signals42(e.db, judged_at, {'1': decision}, True)['1']['side'], 0)
        self.assertEqual(e.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 0)

    async def test_trend_forecast_uses_only_matching_direction_for_its_challenger(self):
        candidate = dict(tf=1, tier='price', strategy='trend_follow', side=1)
        outcome = dict(candidate, side=-1, regime='up', vnet=.01, vstatus='TP', early=1, mid=1)
        shadows = [dict(outcome, created=END - i * 300000) for i in range(25)]
        shadows.append(dict(outcome, side=1, vnet=-.01, vstatus='SL', created=END))
        forecast = self.engine.fusion13.forecast(candidate, {'regime': 'up'}, [], shadows)
        self.assertEqual(forecast['net_n'], 1)
        self.assertIsNone(forecast['net'])
        self.assertIsNone(forecast['challenger']['tp'])
        self.assertFalse(forecast['local_ready'])

    async def test_fusion_can_qualify_with_three_six_hour_blocks_in_one_day(self):
        fusion = self.engine.fusion13
        candidate = dict(tf=1, tier='price', strategy='trend_follow', side=1)

        def outcomes(count, blocks):
            per_block = (count + blocks - 1) // blocks
            rows = []
            for i in range(count):
                block, position = divmod(i, per_block)
                created = 3 * app.DAY10 + block * 6 * 3600000 + position * 300000
                win = i % 4 != 0
                rows.append(dict(candidate, created=created, regime='up', early=None, mid=None,
                                 vnet=.02 if win else -.005, vstatus='TP' if win else 'SL',
                                 f={'base': {'tp': .5}, 'challenger': {'tp': .9 if win else .1}}))
            return rows

        history = outcomes(100, 3)
        self.assertTrue(fusion.duel(history)['tp']['promoted'])
        self.assertFalse(fusion.duel(history[:-1])['tp']['promoted'])
        self.assertFalse(fusion.duel(outcomes(100, 2))['tp']['promoted'])
        local = outcomes(40, 3)
        result = fusion.forecast(candidate, {'regime': 'up'}, history, local)
        self.assertEqual(result['net_n'], 40)
        self.assertEqual(result['days'], 1)
        self.assertGreater(result['lower'], 0)
        self.assertGreaterEqual(result['pf'], 1.3)
        self.assertTrue(result['local_ready'])
        for condition, ineligible in (('sample count', local[:-1]), ('block count', outcomes(40, 2))):
            with self.subTest(condition=condition):
                self.assertFalse(fusion.forecast(candidate, {'regime': 'up'}, history, ineligible)['local_ready'])
        uneven = [dict(row, vnet=.02, vstatus='TP') if i < 32 else dict(row, vnet=-.03, vstatus='SL')
                  for i, row in enumerate(outcomes(48, 3))]
        conservative = fusion.forecast(candidate, {'regime': 'up'}, history, uneven)
        self.assertGreaterEqual(conservative['pf'], 1.3)
        self.assertLess(conservative['lower'], 0)
        self.assertFalse(conservative['local_ready'])
        low_pf = [dict(row, vnet=.002) if row['vstatus'] == 'TP' else row for row in outcomes(48, 3)]
        low_factor = fusion.forecast(candidate, {'regime': 'up'}, history, low_pf)
        self.assertGreater(low_factor['lower'], 0)
        self.assertLess(low_factor['pf'], 1.3)
        self.assertFalse(low_factor['local_ready'])

    async def test_audit_only_scores_prospective_matching_candidates_available_before_cutoff(self):
        db = self.engine.db
        start, end = END, END + 3600000
        for seq in range(3):
            created = start + seq * 300000
            audit = dict(at=created if seq!=2 else created+1,side=0,diagnostics={
                'price':{'research':1},'structure':{'research':1},'flow':{'research':-1}})
            db.execute(
                "INSERT INTO signal1100(s,tf,strategy,side,created,regime,context) VALUES (?,3,'bos',1,?,'up',?)",
                (seq,created,json.dumps({'direction_audit42':audit})))
            db.execute("""
                INSERT INTO trade1100(s,tf,strategy,side,policy,status,entry,fill_ms,available,net)
                VALUES (?,3,'bos',1,'reference','TP',100,?,?,.01)
            """,(seq,created+2000,created+60000 if seq!=1 else end))
        report = app.model_audit42(db,start,end)
        self.assertEqual(report['recorded'],2)
        groups = report['regimes']['up']
        self.assertEqual(groups['가격 AI']['verified'],1)
        self.assertEqual(groups['수급 AI']['candidates'],0)
        self.assertEqual(groups['연구 모델 합의']['candidates'],0)
        self.assertIsNone(groups['가격 AI']['tp'])

    async def test_registration_persists_model_decision_before_trade_outcome(self):
        e = self.engine
        e.db.execute("""
            INSERT INTO lab940_signal(s,tf,strategy,side,tier,regime,asof,due,lim,tp,sl,atr,context)
            VALUES (?,3,'bos',1,'flow','up',?,?,100,102,99,1,'{}')
        """,(END-app.STEP,END,END+app.STEP))
        decision = dict(side=0, diagnostics={'price':{'research':1}})
        with patch.object(e.terminal20,'direction_consensus42',return_value=decision):
            e.execution11.register(END)
        observed = e.db.execute('SELECT created,context FROM signal1100').fetchone()
        self.assertEqual(observed['created'],END)
        self.assertEqual(json.loads(observed['context'])['direction_audit42'],dict(at=END,**decision))
        rows = e.db.execute('SELECT status,available FROM trade1100').fetchall()
        self.assertTrue(rows and all(tuple(r)==('waiting',None) for r in rows))

    async def test_market_flow_only_returns_verified_windows(self):
        e = self.engine
        e.connected = e.ack = True
        end = END
        stamp = end + 16000
        e.ticker={'lastPrice':(101,stamp),'indexPrice':(100,stamp)}
        for i in range(1,23):
            start=end-i*60000
            price=100 if i>1 else 101
            e.insert(1,start,(price,price,price,price,4),'ws')
            e.db.execute("""
                INSERT INTO flow1200(tf,s,buy,sell,status,oi,liq_long,liq_short)
                VALUES(1,?,3,1,?,?,?,0)
            """,(start,'unverified' if i==3 else 'ok',110 if i==1 else 100,200 if i==2 else 100))
        result=app.market_flow42(e,stamp)
        self.assertEqual(result['frames'][0]['futures_delta'],50.)
        self.assertIsNone(result['frames'][1]['futures_delta'])
        self.assertIsNone(result['frames'][0]['spot_cvd'])
        self.assertAlmostEqual(result['frames'][0]['oi'],10.)
        self.assertAlmostEqual(result['premium'],1.)
        self.assertEqual(result['liquidation']['multiple'],2.)
        self.assertAlmostEqual(result['liquidation']['reaction'],1.)

    async def test_flow_trace_distinguishes_missing_prices_and_partial_tape(self):
        e = self.engine
        stamp = END-app.STEP
        e.insert(3,stamp,VALUES,'ws')
        e.db.execute("INSERT INTO flow1200(tf,s,status) VALUES (1,?,'session_partial')",(stamp,))
        output = app.flow_trace42(e.db,END+16000)
        self.assertEqual(output['frames'][-2]['cause'],'missing_candle')
        self.assertEqual(output['frames'][-1]['cause'],'minute_flow')
        self.assertEqual(output['frames'][-1]['minutes'],['session_partial','missing','missing'])

    async def test_gap_trace_groups_shared_minutes_and_preserves_unclassified_gaps(self):
        db = self.engine.db
        db.execute("INSERT INTO signal1100(s,tf,strategy,side,tier) VALUES (1,3,'bos',1,'flow')")
        db.execute("INSERT INTO quality1210(kind,s,grade) VALUES ('tape',60000,'ohlc_open_high')")
        db.executemany("""
            INSERT INTO trade1100(s,tf,strategy,side,policy,status,closed,entry)
            VALUES (?,3,'bos',1,?,'gap',?,?)
        """, [(1,'reference',60000,100), (1,'adaptive',60000,None), (2,'reference',120000,None)])
        out = trace(db)
        self.assertEqual(out['평가 건수'], 3)
        self.assertEqual(out['진단별 집계'][0]['affected_minutes'], 1)
        self.assertEqual(out['진단별 집계'][0]['evaluations'], 2)
        self.assertEqual(out['진단별 집계'][0]['v42_reference'], 1)
        self.assertEqual(out['진단별 집계'][0]['after_fill'], 1)
        self.assertEqual(out['진단별 집계'][1]['grade'], '기록 없음')

    async def test_funding_sources_keep_separate_snapshots_and_reject_bad_updates(self):
        engine = self.engine
        execution = engine.execution11
        stamp = END
        complete = {'symbol': app.SYMBOL, 'fundingRate': '0.0001',
                    'markPrice': '100', 'nextFundingTime': str(END + 3600000)}
        execution.tape_link('main', stamp, True)
        execution.tape_link('backup', stamp, True)
        malformed = dict(type='snapshot', ts=stamp, data=dict(complete, markPrice='invalid'),
                         topic=f'tickers.{app.SYMBOL}')
        engine.feed(malformed, stamp)
        self.assertEqual(execution.links['main'], stamp)
        self.assertFalse(execution.funding_feed(
            dict(type='delta', ts=stamp, data={'markPrice': '100'}), stamp, 'backup'))
        self.assertTrue(execution.funding_feed(
            dict(type='snapshot', ts=stamp, data=complete), stamp, 'backup'))
        self.assertFalse(execution.funding_feed(
            dict(type='snapshot', ts=stamp, data=complete), stamp + 10001, 'rest'))
        self.assertTrue(execution.funding_feed(
            dict(type='delta', ts=stamp + 5000, data={'markPrice': '102'}), stamp + 5000, 'backup'))
        row = engine.db.execute('SELECT mark,observed FROM funding1100').fetchone()
        self.assertEqual(tuple(row), (102, stamp + 5000))
        sources = execution.funding_state()['sources']
        self.assertEqual(sources['main']['counts']['invalid_fields'], 1)
        self.assertEqual(sources['backup']['counts']['missing_fundingRate'], 1)
        self.assertEqual(sources['rest']['counts']['stale_timestamp'], 1)
        self.assertIsNone(execution.funding_cost(
            {'fill_ms': stamp - 1, 'side': 1, 'entry': 100}, stamp + 6000))

    async def test_rest_funding_recovers_when_ticker_observation_is_missing(self):
        stamp = END
        body = {'retCode': 0, 'time': stamp, 'result': {'category': 'linear', 'list': [
            {'symbol': app.SYMBOL, 'fundingRate': '0.0001', 'markPrice': '100',
             'nextFundingTime': str(stamp + 3600000)}
        ]}}

        class StopPolling(Exception):
            pass

        with (patch.object(app, 'ClientSession', return_value=FakeSession(body)),
              patch.object(app, 'now', return_value=stamp),
              patch.object(app.asyncio, 'sleep', side_effect=StopPolling)):
            with self.assertRaises(StopPolling):
                await app.funding_recover42(self.engine)
        self.assertEqual(self.engine.execution11.funding_diag['rest']['counts']['saved'], 1)
        with closing(sqlite3.connect(self.db_path)) as db:
            self.assertEqual(db.execute('SELECT observed FROM funding1100').fetchone(), (stamp,))

    async def test_retry_ticker_does_not_change_trade_links(self):
        execution = self.engine.execution11
        topic = f'tickers.{app.SYMBOL}'
        stamp = END
        execution.tape_link('main', stamp - 60000, True)
        execution.tape_link('backup', stamp - 30000, True)
        before = execution.links.copy()

        class Socket:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *exc):
                pass

            async def send_json(self, message):
                self.subscription = message

            async def __aiter__(self):
                from unittest.mock import Mock
                payload = dict(topic=topic, type='snapshot', ts=stamp, data={
                    'symbol': app.SYMBOL, 'fundingRate': '0.0001', 'markPrice': '100',
                    'nextFundingTime': str(stamp + 3600000)})
                yield Mock(type=app.WSMsgType.TEXT, **{'json.return_value': payload})

        socket = Socket()
        session = type('Session', (), {'ws_connect': lambda self, *a, **k: socket})()
        with patch.object(app, 'now', return_value=stamp):
            self.assertTrue(await app.funding_ticker_once(session, execution))
        self.assertEqual(socket.subscription['args'], [topic])
        self.assertEqual(execution.links, before)
        self.assertEqual(execution.funding_diag['ticker_retry']['counts']['saved'], 1)

    async def test_tape_pruning_preserves_minutes_needed_by_pending_evaluation(self):
        db = self.engine.db
        execution = self.engine.execution11
        pending = END - 3 * 3600000
        unused = pending - 60000
        db.execute("INSERT INTO signal1100(s,tf,strategy,side,tier,due) VALUES (1,3,'bos',1,'flow',?)", (pending,))
        db.execute("INSERT INTO trade1100(s,tf,strategy,side,policy,status) VALUES (1,3,'bos',1,'reference','waiting')")
        db.executemany("INSERT INTO tape1100(s,blob) VALUES (?,zeroblob(?))",
                       [(unused, 11*1024**2), (pending, 10*1024**2)])
        with (patch.object(execution, 'register'), patch.object(execution, 'settle'),
              patch.object(execution, 'finalize')):
            execution.tick(END)
        self.assertEqual([row[0] for row in db.execute('SELECT s FROM tape1100')], [pending])

    async def test_late_candle_recovers_deduplicated_tape_before_gap_deadline(self):
        e = self.engine
        execution = e.execution11
        stamp = END
        execution.tape_link('main', stamp - 1000, True)
        execution.tape_link('backup', stamp - 1000, True)
        first = {'T': stamp + 1000, 'p': '100', 'v': '1', 'i': 'one', 'S': 'Buy'}
        last = {'T': stamp + 2000, 'p': '102', 'v': '2', 'i': 'two', 'S': 'Sell'}
        execution.tape_feed({'data': [first]}, stamp + 1000, 'main')
        execution.tape_feed({'data': [first,last]}, stamp + 2000, 'backup')
        execution.finalize(stamp + 210000)
        self.assertIsNone(e.db.execute('SELECT s FROM tape1100 WHERE s=?', (stamp,)).fetchone())
        e.insert(1, stamp, (100,102,100,102,3), 'ws_backup')
        execution.finalize(stamp + 240000)
        row = e.db.execute('SELECT n,v,status FROM tape1100 WHERE s=?', (stamp,)).fetchone()
        self.assertEqual(tuple(row), (2,3,'ok'))
        self.assertEqual(execution.tape_state1213()['counts']['retry_recovered'], 1)
        restored = e.db.execute('SELECT buy,sell,status FROM flow1200 WHERE tf=1 AND s=?',(stamp,)).fetchone()
        self.assertEqual(tuple(restored),(1,2,'ok'))

    async def test_complete_flow_survives_reconnects_until_confirmed_candle_arrives(self):
        e = self.engine
        flow = e.flow12
        stamp = END
        e.begin(stamp - 2000)
        e.feed({'op': 'subscribe', 'success': True}, stamp - 1000)
        e.feed({'topic': f'publicTrade.{app.SYMBOL}', 'data': [
            {'T': stamp + 1000, 'p': '100', 'v': '1', 'i': 'one', 'S': 'Buy'},
            {'T': stamp + 2000, 'p': '102', 'v': '2', 'i': 'two', 'S': 'Sell'},
        ]}, stamp + 2000)
        for offset in range(1, 56):
            flow.book(stamp + offset * 1000, [(99, 1)], [(103, 1)], 0.25)
        e.feed({'op': 'pong'}, stamp + 60000)
        for disconnect in (stamp + 62000, stamp + 70000):
            e.connected = e.ack = False
            flow.reset(disconnect)
            e.begin(disconnect + 1000)
            e.feed({'op': 'subscribe', 'success': True}, disconnect + 2000)
        flow.invalid_book(stamp + 59000)
        flow.finalize(stamp + 90000)
        self.assertIsNone(e.db.execute('SELECT s FROM flow1200 WHERE tf=1 AND s=?', (stamp,)).fetchone())
        e.insert(1, stamp, (100, 102, 100, 102, 3), 'ws_backup')
        flow.finalize(stamp + 120000)
        row = e.db.execute('SELECT buy,sell,imb,status FROM flow1200 WHERE tf=1 AND s=?', (stamp,)).fetchone()
        self.assertEqual(tuple(row), (1, 2, 0.25, 'ok'))

    async def test_flow_disconnect_after_minute_without_processed_end_excludes_it(self):
        e = self.engine
        flow = e.flow12
        stamp = END
        e.begin(stamp - 2000)
        e.feed({'op': 'subscribe', 'success': True}, stamp - 1000)
        e.feed({'topic': f'publicTrade.{app.SYMBOL}', 'data': [
            {'T': stamp + 59000, 'p': '100', 'v': '3', 'i': 'one', 'S': 'Buy'},
        ]}, stamp + 59000)
        e.insert(1, stamp, (100, 100, 100, 100, 3), 'ws_backup')
        flow.finalize(stamp + 76000)
        self.assertIn(stamp, flow.buff)
        with self.assertRaises(KeyError):
            e.feed({'topic': f'publicTrade.{app.SYMBOL}', 'data': [{}]}, stamp + 80000)
        e.connected = e.ack = False
        flow.reset(stamp + 81000)
        self.assertNotIn(stamp, flow.buff)
        flow.finalize(stamp + 120000)
        self.assertIsNone(e.db.execute('SELECT s FROM flow1200 WHERE tf=1 AND s=?', (stamp,)).fetchone())

    async def test_reconnect_keeps_candle_checks_and_rejects_midminute_subscription(self):
        e = self.engine
        flow = e.flow12
        first = END
        for index, (ack_offset, official_volume, grade) in enumerate((
            (-1000, 4, 'volume_mismatch'), (500, 3, None),
        )):
            with self.subTest(ack_offset=ack_offset):
                stamp = first + index * 180000
                e.begin(stamp - 2000)
                e.feed({'op': 'subscribe', 'success': True}, stamp + ack_offset)
                e.feed({'topic': f'publicTrade.{app.SYMBOL}', 'data': [
                    {'T': stamp + 1000, 'p': '100', 'v': '3', 'i': f'trade-{index}', 'S': 'Buy'},
                ]}, stamp + 1000)
                e.feed({'op': 'pong'}, stamp + 60000)
                e.connected = e.ack = False
                flow.reset(stamp + 63000)
                e.insert(1, stamp, (100, 100, 100, 100, official_volume), 'ws_backup')
                flow.finalize(stamp + 90000)
                row = e.db.execute("SELECT grade FROM quality1210 WHERE kind='flow' AND s=?", (stamp,)).fetchone()
                self.assertEqual(row[0] if row else None, grade)
                row = e.db.execute('SELECT buy,status FROM flow1200 WHERE tf=1 AND s=?', (stamp,)).fetchone()
                self.assertEqual(tuple(row) if row else None, (None, 'unverified') if grade else None)

    async def test_partial_subscription_stays_excluded_even_when_volume_matches(self):
        e = self.engine
        execution = e.execution11
        stamp = END
        execution.tape_link('main', stamp + 500, True)
        execution.tape_feed({'data': [
            {'T': stamp + 1000, 'p': '100', 'v': '3', 'i': 'one', 'S': 'Buy'},
        ]}, stamp + 1000, 'main')
        e.insert(1, stamp, (100,100,100,100,3), 'ws')
        execution.finalize(stamp + app.TAPE_GAP_GRACE)
        row = e.db.execute('SELECT status,blob FROM tape1100 WHERE s=?', (stamp,)).fetchone()
        self.assertEqual(tuple(row), ('session_partial',None))
        self.assertEqual(execution.tape_state1213()['recent_failures'][0]['grade'], 'session_partial')


class AccuracyComparisonTests(unittest.TestCase):
    def test_only_pre_signal_evidence_and_available_eval_outcomes_are_used(self):
        with closing(sqlite3.connect(':memory:')) as db:
            db.row_factory = sqlite3.Row
            db.executescript("""
                CREATE TABLE signal1100(s,tf,strategy,side,tier,regime);
                CREATE TABLE trade1100(s,tf,strategy,side,policy,status,reason,lim,tp,sl,
                    entry,available,net,fees,slippage);
            """)
            for i in range(32):
                stamp = END + i * 14400000
                status = 'SL' if i == 31 else 'TP'
                available = stamp + 2 * app.STEP
                db.execute("INSERT INTO signal1100 VALUES (?,3,'bos',1,'flow','up')", (stamp,))
                db.execute("""
                    INSERT INTO trade1100 VALUES (?,3,'bos',1,'reference',?,NULL,
                        100,105,97,100,?,.01,0,0)
                """, (stamp, status, available))
            start = END + 30 * 14400000 + app.STEP
            end = END + 31 * 14400000 + 2 * app.STEP
            report = app.compare_accuracy42(db, start, end)
        self.assertEqual(report['후보'], 2)
        self.assertEqual(report['결과미포함'], {'평가 종료 시점까지 결과 없음': 1})
        strict = report['정책별']['동일 국면 강화 후보']
        self.assertEqual((strict['통과'], strict['비용검증완료'], strict['승률']), (2, 1, None))


if __name__ == '__main__':
    unittest.main()


class FakeRfPlusLive:
    def __init__(self, since, symbol):
        self.since, self.symbol, self.wake = since, symbol, asyncio.Event()
        self.error, self.checked, self.checked_after_ms = '', None, None

    async def loop(self, e, clock, alert_time):
        await asyncio.Event().wait()

    def status(self):
        return dict(ready=False, checked=None, checked_after_ms=None, error='', bars=0, trained_through='', reason='데이터 준비 중')

    def chart(self, db, first, end):
        return [dict(s=first, side=1, entry=2000.0, tp=2040.0, sl=1960.0, agree=True, status='open', exit_s=None, pnl=None)]


class RfPlusWiringTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        folder = Path(self.directory.name)
        eth_folder = folder / 'markets' / app.ETH_SYMBOL
        eth_folder.mkdir(parents=True)
        self.eth_path = eth_folder / 'smc900.sqlite3'
        patcher = patch.object(app.rf_plus, 'Live', FakeRfPlusLive, create=True)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.btc = app.Engine(folder / 'smc900.sqlite3')
        self.eth = app.Engine(self.eth_path, symbol=app.ETH_SYMBOL)

    def test_only_the_eth_engine_runs_the_model_and_defaults_its_alert_on(self):
        self.assertIsNone(self.btc.rf_plus)
        self.assertFalse(self.btc.research_alerts['rf'])
        self.assertEqual(self.eth.rf_plus.symbol, app.ETH_SYMBOL)
        self.assertTrue(self.eth.research_alerts['rf'])
        self.eth.db.execute("INSERT OR REPLACE INTO meta922 VALUES('research_alert_rf','0')")
        self.eth.db.commit()
        self.assertFalse(app.Engine(self.eth_path, symbol=app.ETH_SYMBOL).research_alerts['rf'])
        self.btc.db.execute("INSERT OR REPLACE INTO meta922 VALUES('research_alert_rf','1')")
        self.btc.db.commit()
        self.assertFalse(app.Engine(Path(self.directory.name) / 'smc900.sqlite3').research_alerts['rf'])

    def test_confirmed_websocket_minute_wakes_the_model(self):
        stamp = app.bucket(app.now(), 1) - 120000
        self.eth.price922(3, app.bucket(stamp, 3) - 180000, (1800, 1810, 1795, 1805, 30), 'ws_price')
        self.assertFalse(self.eth.rf_plus.wake.is_set())
        self.eth.price922(1, stamp, (1800, 1810, 1795, 1805, 30), 'rest')
        self.assertFalse(self.eth.rf_plus.wake.is_set())
        self.eth.price922(1, stamp + 60000, (1800, 1810, 1795, 1805, 30), 'ws_price')
        self.assertTrue(self.eth.rf_plus.wake.is_set())
        self.btc.price922(1, stamp, (44000, 44100, 43900, 44050, 12), 'ws_price')

    async def test_payloads_page_and_alert_toggle_are_eth_only(self):
        report = dict(fee=0.064, exits=[3, 3, 40], past=None, periods={})
        admin = {'Authorization': 'Basic ' + base64.b64encode(b'admin:pw').decode()}
        self.eth.telegram = True
        with patch.object(app.rf_plus, 'report', return_value=report, create=True) as reporter:
            async with TestClient(TestServer(app.make_app(self.btc, 'pw', False, eth=self.eth))) as client:
                btc_state = await (await client.get('/api/state?tf=1')).json()
                self.assertIsNone(btc_state['rf_plus'])
                eth_state = await (await client.get('/eth/api/state?tf=1')).json()
                self.assertEqual(eth_state['rf_plus']['status'], self.eth.rf_plus.status())
                self.assertEqual([(m['side'], m['agree']) for m in eth_state['rf_plus']['signals']], [(1, True)])
                other = await (await client.get('/eth/api/state?tf=3')).json()
                self.assertEqual(other['rf_plus']['signals'], [])
                self.assertIsNone((await (await client.get('/api/operations')).json()).get('rf_plus'))
                reporter.assert_not_called()
                self.assertEqual((await (await client.get('/eth/api/operations')).json())['rf_plus'], report)
                self.assertIs(reporter.call_args.args[0], self.eth.db)

                btc_page = await (await client.get('/')).text()
                eth_page = await (await client.get('/eth/')).text()
                for page in (btc_page, eth_page):
                    self.assertNotIn('__RF_PLUS_PANEL__', page)
                    self.assertIn('data-eth-only><span>RF 강화 (ETH 1분)</span><input id="researchAlertRf"', page)
                self.assertNotIn('rfPlusPanel', btc_page)
                self.assertIn('<h2>RF 강화 · 통계 (ETH 1분)</h2>', eth_page)
                for text in ('id="rfPlusPeriod"', '24시간', '7일', 'id="rfPlusSide"', '신호 수집 중'):
                    self.assertIn(text, eth_page)

                self.assertEqual((await client.post('/api/research-alerts', headers=admin, json={'rf': True})).status, 400)
                off = await client.post('/eth/api/research-alerts', headers=admin, json={'rf': False})
                self.assertFalse((await off.json())['rf'])
                self.assertEqual(self.eth.queue_research('rf', '꺼짐'), 0)
                on = await client.post('/eth/api/research-alerts', headers=admin, json={'rf': True})
                self.assertTrue((await on.json())['rf'])
                self.assertEqual(self.eth.queue_research('rf', '🟢 LONG (롱) · ETHUSDT · 1분'), 1)
                queued = app.pending_telegram(self.eth, app.now())['msg']
                self.assertEqual(queued, 'RF 강화 | 신호 | 🟢 LONG (롱) · ETHUSDT · 1분')
                self.assertEqual(self.eth.db.execute("SELECT v FROM meta922 WHERE k='research_alert_rf'").fetchone()[0], '1')
