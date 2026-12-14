import sqlite3, unittest
from types import SimpleNamespace
import app, smc_stats

M = 60_000


def db():
    d = sqlite3.connect(':memory:')
    d.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT)')
    d.execute('CREATE TABLE candles(tf INT,s INT,o REAL,h REAL,l REAL,c REAL,v REAL)')
    return d


def rec(**kw):
    base = dict(tf=1, side=1, s=0, price=100.2, entry=100., stop=99., target=102.)
    base.update(kw)
    return base


def bars(*hlc):
    return [dict(s=(i + 1) * M, h=h, l=l, c=c) for i, (h, l, c) in enumerate(hlc)]


class SmcStatsTests(unittest.TestCase):
    def test_limit_must_fill_before_it_can_win(self):
        up = bars((103., 100.1, 102.5)) + bars(*[(102.6, 102.4, 102.5)] * 30)[1:]
        self.assertEqual(smc_stats.resolve(rec(), bars(*[(103., 100.1, 102.5)] * 30))['status'], 'missed')
        won = smc_stats.resolve(rec(), bars((100.3, 99.9, 100.1), (102.1, 100., 102.)))
        self.assertEqual((won['status'], won['fill_s'], round(won['pnl'], 2)), ('tp', M, 2.))
        self.assertTrue(up)

    def test_fill_bar_can_only_lose_and_same_bar_is_a_loss(self):
        self.assertIsNone(smc_stats.resolve(rec(), bars((102.5, 99.9, 102.))))               # target in the fill bar is not counted
        self.assertEqual(smc_stats.resolve(rec(), bars((100.3, 98.9, 99.5)))['status'], 'sl')
        both = smc_stats.resolve(rec(), bars((100.3, 99.9, 100.), (102.5, 98.5, 100.)))
        self.assertEqual(both['status'], 'sl')

    def test_already_inside_enters_at_alert_price_and_short_side(self):
        inside = rec(price=99.8, entry=99.8)
        self.assertEqual(smc_stats.resolve(inside, bars((102.1, 99.7, 102.)))['status'], 'tp')
        short = rec(side=-1, price=99.8, entry=100., stop=101., target=98.)
        out = smc_stats.resolve(short, bars((100.1, 99.5, 99.9), (99.9, 97.9, 98.)))
        self.assertEqual((out['status'], round(out['pnl'], 2)), ('tp', 2.))

    def test_time_exit_missing_bar_and_horizon(self):
        self.assertEqual((smc_stats.horizon(1), smc_stats.horizon(15), smc_stats.horizon(240)), (30, 180, 720))
        flat = bars((100.3, 99.9, 100.1)) + bars(*[(100.6, 100.2, 100.5)] * 30)[1:]
        out = smc_stats.resolve(rec(), flat)
        self.assertEqual((out['status'], round(out['pnl'], 2)), ('time', .5))
        gap = [b for b in flat if b['s'] != 3 * M]
        self.assertEqual(smc_stats.resolve(rec(), gap)['status'], 'unverified')

    def test_store_settle_report(self):
        d = db()
        block = dict(bias=1, kind='swing', name='Swing OB', s=5, low=99., high=100.)
        self.assertEqual(smc_stats.drop_before_start(d), 0)
        kw = dict(tf=15, block=block, stamp=0, price=100.2, near=100., stop=99., target=102., grade=3, merged=['1시간 FVG'])
        self.assertTrue(smc_stats.store(d, **kw))
        self.assertFalse(smc_stats.store(d, **kw))                                    # the same alert is stored once
        self.assertFalse(smc_stats.store(d, **dict(kw, stamp=M, target=99.5)))        # a target on the wrong side is no trade
        d.executemany('INSERT INTO candles VALUES(1,?,0,?,?,?,1)', [(M, 100.3, 99.9, 100.1), (2 * M, 102.1, 100., 102.)])
        self.assertEqual(smc_stats.settle(d, 4 * M), 1)
        rep = smc_stats.report(d, 5 * M, (1, 15))
        d.execute("INSERT INTO meta922 VALUES('hms:0000000000001:x','{}')")
        rows = {(r['group'], r['side']): r for r in rep['by_tf']['15']['periods']['all']['rows']}
        self.assertEqual((rows['all', 0]['n'], rows['swing', 1]['wins'], rows['g3', 0]['n'], rows['fvg', 0]['n']), (1, 1, 1, 0))
        self.assertAlmostEqual(rows['all', 0]['mean_net'], 2 - smc_stats.FEE)
        self.assertEqual(rep['by_tf']['1']['periods']['all']['rows'][0]['n'], 0)
        self.assertTrue(smc_stats.store(d, **dict(kw, stamp=smc_stats.START)))
        self.assertEqual(smc_stats.drop_before_start(d), 1)                           # only the old SMC record goes
        self.assertEqual(d.execute('SELECT count(*) FROM meta922').fetchone()[0], 2)

    def test_same_spot_alerts_merge_into_one(self):
        ob = dict(bias=1, kind='swing', name='Swing OB', s=1, low=99., high=100.)
        gap = dict(bias=1, kind='fvg', name='FVG', s=2, low=99.8, high=100.3)
        far = dict(bias=1, kind='internal', name='Internal OB', s=3, low=90., high=91.)
        sell = dict(bias=-1, kind='fvg', name='FVG', s=4, low=99.5, high=100.5)
        hour = dict(bias=1, kind='internal', name='Internal OB', s=5, low=99.5, high=100.2)
        merged = app.smc_merge([(5, gap), (15, ob), (5, far), (5, sell)], {60: [hour], 15: [ob]}, 100.)
        self.assertEqual([(tf, b['name']) for tf, b, _, _ in merged], [(15, 'Swing OB'), (5, 'Internal OB'), (5, 'FVG')])
        self.assertEqual(merged[0][2:], (['1시간 Internal OB', '5분 FVG'], 2))
        self.assertEqual(merged[1][2:], ([], 0))

    def test_target_is_the_nearest_opposing_place_capped_at_three_r(self):
        state = dict(atr=2., trend=dict(swing=-1, internal=1), trail=dict(top=120., bottom=90.))
        ob = dict(bias=1, kind='swing', name='Swing OB', s=1, low=99., high=100.)          # stop 98.8, risk 1.2
        sell = lambda low, tf=15: {tf: [dict(bias=-1, kind='fvg', name='FVG', s=2, low=low, high=low + 1)]}
        self.assertEqual(app.smc_plan(ob, 100.1, state)[2], 102.4)                          # nothing on the way: 2R
        self.assertEqual(app.smc_plan(ob, 100.1, state, sell(102.))[2], 102.)               # the opposing place itself
        self.assertAlmostEqual(app.smc_plan(ob, 100.1, state, sell(120.))[2], 103.6)        # far away: capped at 3R
        self.assertEqual(app.smc_plan(ob, 100.1, state, sell(100.5))[2], 102.4)             # closer than 1R is ignored
        self.assertEqual(app.smc_plan(ob, 100.1, state, sell(102., 1))[2], 102.4)           # 1-minute places are ignored

    def test_small_chart_places_merge_but_are_not_counted(self):
        ob = dict(bias=1, kind='swing', name='Swing OB', s=1, low=99., high=100.)
        tiny = dict(bias=1, kind='internal', name='Internal OB', s=2, low=99.5, high=100.2)
        merged = app.smc_merge([(15, ob), (1, tiny)], {3: [tiny], 15: [ob]}, 100.)
        self.assertEqual([(tf, others, n) for tf, _, others, n in merged], [(15, [], 0)])
        text = app.smc_alert_text(SimpleNamespace(symbol='BTCUSDT'), ob, 100.1,
                                  dict(atr=2., trend=dict(swing=1, internal=1), trail=dict(top=120., bottom=90.)),
                                  15, 0, None, 2, ['4시간 Swing OB', '1시간 FVG', '5분 EQL'])
        self.assertIn('겹친 자리 3곳: 4시간 Swing OB · 1시간 FVG 외', text)

    def test_grade_and_text(self):
        state = dict(atr=2., trend=dict(swing=1, internal=1), trail=dict(top=120., bottom=90.))
        ob = dict(bias=1, kind='swing', name='Swing OB', s=1, low=99., high=100.)
        self.assertEqual(app.smc_grade(ob, 60, state, 1), 3)                          # 3 + 3 + 1 + 1
        self.assertEqual(app.smc_grade(ob, 15, state), 2)
        self.assertEqual(app.smc_grade(dict(ob, kind='fvg'), 5, dict(state, trend=dict(swing=-1, internal=1))), 1)
        text = app.smc_alert_text(SimpleNamespace(symbol='BTCUSDT'), ob, 100.1, state, 60, 0, None, 3, ['5분 FVG', '15분 EQL'])
        self.assertIn('★★★ Swing OB ▲', text)
        self.assertIn('겹친 자리 2곳: 5분 FVG · 15분 EQL\n', text)

    def test_live_state_lines(self):
        r = rec(status='open')
        self.assertFalse(smc_stats.progress(r, bars((100.5, 100.1, 100.3))))
        self.assertTrue(smc_stats.progress(r, bars((100.5, 99.9, 100.3))))
        self.assertTrue(smc_stats.progress(rec(price=99.8, entry=99.8), []))
        t = 1_800_000_000_000                                                  # 2027-01-15 08:00 UTC = 17:00 KST
        wait = smc_stats.live_text(r, 100.3, t, False)
        self.assertEqual(wait, ['━━ 실시간 상태 · 17:00 KST', '⏳ 체결 대기 · 현재가 100.30 · 지정가까지 0.30%'])
        held = smc_stats.live_text(r, 101., t, True)
        self.assertEqual(held[1], '🟡 체결됨 · 현재가 101.00 · 지금 ROE +50.0%')
        self.assertEqual(held[2], '목표가까지 +0.99% · 손절가까지 1.98%')
        self.assertIn('✅ 목표가 도달 · 17:00 · ROE +100.0%', smc_stats.live_text(dict(r, status='tp', exit=102., exit_s=t), None, t, True)[1])
        self.assertIn('❌ 손절가 도달', smc_stats.live_text(dict(r, status='sl', exit=99., exit_s=t), None, t, True)[1])
        self.assertIn('⚪ 지정가에 안 닿고 종료', smc_stats.live_text(dict(r, status='missed'), None, t, False)[1])
        self.assertEqual(smc_stats.live_text(r, None, t, False)[1], '현재가 받는 중')

    def test_record_keeps_its_telegram_message(self):
        d = db()
        block = dict(bias=1, kind='swing', name='Swing OB', s=5, low=99., high=100.)
        smc_stats.store(d, tf=15, block=block, stamp=smc_stats.START, price=100.2, near=100., stop=99., target=102., grade=2, outbox=7)
        self.assertEqual(smc_stats.records(d)[0]['outbox'], 7)


if __name__ == '__main__':
    unittest.main()


import sqlite3, unittest
from types import SimpleNamespace
import app, smc_stats

M = 60_000


def db():
    d = sqlite3.connect(':memory:')
    d.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT)')
    d.execute('CREATE TABLE candles(tf INT,s INT,o REAL,h REAL,l REAL,c REAL,v REAL)')
    return d


def rec(**kw):
    base = dict(tf=1, side=1, s=0, price=100.2, entry=100., stop=99., target=102.)
    base.update(kw)
    return base


def bars(*hlc):
    return [dict(s=(i + 1) * M, h=h, l=l, c=c) for i, (h, l, c) in enumerate(hlc)]


class SmcStatsTests(unittest.TestCase):
    def test_limit_must_fill_before_it_can_win(self):
        up = bars((103., 100.1, 102.5)) + bars(*[(102.6, 102.4, 102.5)] * 30)[1:]
        self.assertEqual(smc_stats.resolve(rec(), bars(*[(103., 100.1, 102.5)] * 30))['status'], 'missed')
        won = smc_stats.resolve(rec(), bars((100.3, 99.9, 100.1), (102.1, 100., 102.)))
        self.assertEqual((won['status'], won['fill_s'], round(won['pnl'], 2)), ('tp', M, 2.))
        self.assertTrue(up)

    def test_fill_bar_can_only_lose_and_same_bar_is_a_loss(self):
        self.assertIsNone(smc_stats.resolve(rec(), bars((102.5, 99.9, 102.))))               # target in the fill bar is not counted
        self.assertEqual(smc_stats.resolve(rec(), bars((100.3, 98.9, 99.5)))['status'], 'sl')
        both = smc_stats.resolve(rec(), bars((100.3, 99.9, 100.), (102.5, 98.5, 100.)))
        self.assertEqual(both['status'], 'sl')

    def test_already_inside_enters_at_alert_price_and_short_side(self):
        inside = rec(price=99.8, entry=99.8)
        self.assertEqual(smc_stats.resolve(inside, bars((102.1, 99.7, 102.)))['status'], 'tp')
        short = rec(side=-1, price=99.8, entry=100., stop=101., target=98.)
        out = smc_stats.resolve(short, bars((100.1, 99.5, 99.9), (99.9, 97.9, 98.)))
        self.assertEqual((out['status'], round(out['pnl'], 2)), ('tp', 2.))

    def test_time_exit_missing_bar_and_horizon(self):
        self.assertEqual((smc_stats.horizon(1), smc_stats.horizon(15), smc_stats.horizon(240)), (30, 180, 720))
        flat = bars((100.3, 99.9, 100.1)) + bars(*[(100.6, 100.2, 100.5)] * 30)[1:]
        out = smc_stats.resolve(rec(), flat)
        self.assertEqual((out['status'], round(out['pnl'], 2)), ('time', .5))
        gap = [b for b in flat if b['s'] != 3 * M]
        self.assertEqual(smc_stats.resolve(rec(), gap)['status'], 'unverified')

    def test_store_settle_report(self):
        d = db()
        block = dict(bias=1, kind='swing', name='Swing OB', s=5, low=99., high=100.)
        self.assertEqual(smc_stats.drop_before_start(d), 0)
        kw = dict(tf=15, block=block, stamp=0, price=100.2, near=100., stop=99., target=102., grade=3, merged=['1시간 FVG'])
        self.assertTrue(smc_stats.store(d, **kw))
        self.assertFalse(smc_stats.store(d, **kw))                                    # the same alert is stored once
        self.assertFalse(smc_stats.store(d, **dict(kw, stamp=M, target=99.5)))        # a target on the wrong side is no trade
        d.executemany('INSERT INTO candles VALUES(1,?,0,?,?,?,1)', [(M, 100.3, 99.9, 100.1), (2 * M, 102.1, 100., 102.)])
        self.assertEqual(smc_stats.settle(d, 4 * M), 1)
        rep = smc_stats.report(d, 5 * M, (1, 15))
        d.execute("INSERT INTO meta922 VALUES('hms:0000000000001:x','{}')")
        rows = {(r['group'], r['side']): r for r in rep['by_tf']['15']['periods']['all']['rows']}
        self.assertEqual((rows['all', 0]['n'], rows['swing', 1]['wins'], rows['g3', 0]['n'], rows['fvg', 0]['n']), (1, 1, 1, 0))
        self.assertAlmostEqual(rows['all', 0]['mean_net'], 2 - smc_stats.FEE)
        self.assertEqual(rep['by_tf']['1']['periods']['all']['rows'][0]['n'], 0)
        self.assertTrue(smc_stats.store(d, **dict(kw, stamp=smc_stats.START)))
        self.assertEqual(smc_stats.drop_before_start(d), 1)                           # only the old SMC record goes
        self.assertEqual(d.execute('SELECT count(*) FROM meta922').fetchone()[0], 2)

    def test_same_spot_alerts_merge_into_one(self):
        ob = dict(bias=1, kind='swing', name='Swing OB', s=1, low=99., high=100.)
        gap = dict(bias=1, kind='fvg', name='FVG', s=2, low=99.8, high=100.3)
        far = dict(bias=1, kind='internal', name='Internal OB', s=3, low=90., high=91.)
        sell = dict(bias=-1, kind='fvg', name='FVG', s=4, low=99.5, high=100.5)
        hour = dict(bias=1, kind='internal', name='Internal OB', s=5, low=99.5, high=100.2)
        merged = app.smc_merge([(5, gap), (15, ob), (5, far), (5, sell)], {60: [hour], 15: [ob]}, 100.)
        self.assertEqual([(tf, b['name']) for tf, b, _, _ in merged], [(15, 'Swing OB'), (5, 'Internal OB'), (5, 'FVG')])
        self.assertEqual(merged[0][2:], (['1시간 Internal OB', '5분 FVG'], 2))
        self.assertEqual(merged[1][2:], ([], 0))

    def test_target_is_the_nearest_opposing_place_capped_at_three_r(self):
        state = dict(atr=2., trend=dict(swing=-1, internal=1), trail=dict(top=120., bottom=90.))
        ob = dict(bias=1, kind='swing', name='Swing OB', s=1, low=99., high=100.)          # stop 98.8, risk 1.2
        sell = lambda low, tf=15: {tf: [dict(bias=-1, kind='fvg', name='FVG', s=2, low=low, high=low + 1)]}
        self.assertEqual(app.smc_plan(ob, 100.1, state)[2], 102.4)                          # nothing on the way: 2R
        self.assertEqual(app.smc_plan(ob, 100.1, state, sell(102.))[2], 102.)               # the opposing place itself
        self.assertAlmostEqual(app.smc_plan(ob, 100.1, state, sell(120.))[2], 103.6)        # far away: capped at 3R
        self.assertEqual(app.smc_plan(ob, 100.1, state, sell(100.5))[2], 102.4)             # closer than 1R is ignored
        self.assertEqual(app.smc_plan(ob, 100.1, state, sell(102., 1))[2], 102.4)           # 1-minute places are ignored

    def test_small_chart_places_merge_but_are_not_counted(self):
        ob = dict(bias=1, kind='swing', name='Swing OB', s=1, low=99., high=100.)
        tiny = dict(bias=1, kind='internal', name='Internal OB', s=2, low=99.5, high=100.2)
        merged = app.smc_merge([(15, ob), (1, tiny)], {3: [tiny], 15: [ob]}, 100.)
        self.assertEqual([(tf, others, n) for tf, _, others, n in merged], [(15, [], 0)])
        text = app.smc_alert_text(SimpleNamespace(symbol='BTCUSDT'), ob, 100.1,
                                  dict(atr=2., trend=dict(swing=1, internal=1), trail=dict(top=120., bottom=90.)),
                                  15, 0, None, 2, ['4시간 Swing OB', '1시간 FVG', '5분 EQL'])
        self.assertIn('겹친 자리 3곳: 4시간 Swing OB · 1시간 FVG 외', text)

    def test_grade_and_text(self):
        state = dict(atr=2., trend=dict(swing=1, internal=1), trail=dict(top=120., bottom=90.))
        ob = dict(bias=1, kind='swing', name='Swing OB', s=1, low=99., high=100.)
        self.assertEqual(app.smc_grade(ob, 60, state, 1), 3)                          # 3 + 3 + 1 + 1
        self.assertEqual(app.smc_grade(ob, 15, state), 2)
        self.assertEqual(app.smc_grade(dict(ob, kind='fvg'), 5, dict(state, trend=dict(swing=-1, internal=1))), 1)
        text = app.smc_alert_text(SimpleNamespace(symbol='BTCUSDT'), ob, 100.1, state, 60, 0, None, 3, ['5분 FVG', '15분 EQL'])
        self.assertIn('★★★ Swing OB ▲', text)
        self.assertIn('겹친 자리 2곳: 5분 FVG · 15분 EQL\n', text)

    def test_live_state_lines(self):
        r = rec(status='open')
        self.assertFalse(smc_stats.progress(r, bars((100.5, 100.1, 100.3))))
        self.assertTrue(smc_stats.progress(r, bars((100.5, 99.9, 100.3))))
        self.assertTrue(smc_stats.progress(rec(price=99.8, entry=99.8), []))
        t = 1_800_000_000_000                                                  # 2027-01-15 08:00 UTC = 17:00 KST
        wait = smc_stats.live_text(r, 100.3, t, False)
        self.assertEqual(wait, ['━━ 실시간 상태 · 17:00 KST', '⏳ 체결 대기 · 현재가 100.30 · 지정가까지 0.30%'])
        held = smc_stats.live_text(r, 101., t, True)
        self.assertEqual(held[1], '🟡 체결됨 · 현재가 101.00 · 지금 ROE +50.0%')
        self.assertEqual(held[2], '목표가까지 +0.99% · 손절가까지 1.98%')
        self.assertIn('✅ 목표가 도달 · 17:00 · ROE +100.0%', smc_stats.live_text(dict(r, status='tp', exit=102., exit_s=t), None, t, True)[1])
        self.assertIn('❌ 손절가 도달', smc_stats.live_text(dict(r, status='sl', exit=99., exit_s=t), None, t, True)[1])
        self.assertIn('⚪ 지정가에 안 닿고 종료', smc_stats.live_text(dict(r, status='missed'), None, t, False)[1])
        self.assertEqual(smc_stats.live_text(r, None, t, False)[1], '현재가 받는 중')

    def test_record_keeps_its_telegram_message(self):
        d = db()
        block = dict(bias=1, kind='swing', name='Swing OB', s=5, low=99., high=100.)
        smc_stats.store(d, tf=15, block=block, stamp=smc_stats.START, price=100.2, near=100., stop=99., target=102., grade=2, outbox=7)
        self.assertEqual(smc_stats.records(d)[0]['outbox'], 7)


if __name__ == '__main__':
    unittest.main()


class SmcEntryAlertTest(unittest.TestCase):
    def test_alert_is_held_until_the_limit_price_is_reached(self):
        d = db()
        block = dict(bias=1, high=100., low=99., s=0, kind='swing', name='Swing OB')
        text = '\n'.join(['head', 'Swing OB', 'time', '현재가 100.20 · 자리까지 0.20%', '구역', '', '📍 지정가 100.00'])
        smc_stats.store(d, tf=15, block=block, stamp=smc_stats.START, price=100.2, near=100., stop=99., target=102., grade=2, text=text)
        sent = []
        e = SimpleNamespace(db=d, connected=True, live=dict(price=100.1, ts=app.now()),
                            queue_research=lambda kind, body: sent.append(body) or 41)
        self.assertEqual(app.smc_entry_send(e), 0)          # still above the limit price
        e.live = dict(price=99.95, ts=app.now())
        self.assertEqual(app.smc_entry_send(e), 1)
        self.assertIn('✅ 지정가 100.00 닿음', sent[0]); self.assertNotIn('자리까지', sent[0])
        self.assertEqual(app.smc_entry_send(e), 0)          # only once
        rec = smc_stats.records(d)[0]
        self.assertEqual(rec['outbox'], 41); self.assertNotIn('text', rec)


class AbsorbAlertTest(unittest.TestCase):
    def test_loop_skips_restored_records_and_sends_new_ones(self):
        import asyncio, book_heatmap
        heat = book_heatmap.Heatmap(market=book_heatmap.BTC_MARKET)
        sent = []
        e = SimpleNamespace(symbol='ETHUSDT', heat=heat, db=sqlite3.connect(':memory:'),
                            queue_research=lambda kind, body: sent.append(body) or len(sent))
        old = dict(t=app.now() - 3_600_000, price=1.0, side=1, vol=1.0, wall=1.0, x=4.0, mid=1.0, level=None, with_trend=None)
        new = dict(t=app.now(), price=3000.0, side=1, vol=50.0, wall=900.0, x=4.0, mid=3001.0, level=None, stop=2998.0, with_trend=True)

        async def run():
            task = asyncio.create_task(app.absorb_alert_loop(e))
            await asyncio.sleep(0.05)
            heat.absorbs.append(old)          # restored from the saved heatmap after the loop started, no stop
            heat.absorbs.append(dict(new, level='HVN'))
            heat.absorbs.append(dict(new, t=new['t'] + 60_000, level='HVN'))       # too soon after the first
            heat.absorbs.append(dict(new, t=new['t'] + 120_000))                    # no place
            heat.trades.append(dict(side=1, level='HVN', with_trend=True, confirmed=True, entered=app.now() + 1000, delta=0.5,
                                    entry=3001.0, target=3010.0, stop=2998.0, status='open', t=app.now(), pnl=None))
            sleep = asyncio.sleep
            for _ in range(3):
                await sleep(0)
            task.cancel()
        real = app.asyncio.sleep
        app.asyncio.sleep = lambda s: real(0.01)
        try:
            asyncio.run(run())
            asyncio.run(asyncio.sleep(0))
        finally:
            app.asyncio.sleep = real
        self.assertEqual(len(sent), 1, sent)          # only the confirmed entry; absorptions alone are not sent
        self.assertIn('✅ 델타 확인', sent[0])
        self.assertFalse(any('1.00 ·' in x for x in sent))
        self.assertFalse([x for x in heat.alert_log if 'error' in x], list(heat.alert_log))

    def test_text_and_level(self):
        import book_heatmap
        heat = book_heatmap.Heatmap(market=book_heatmap.BTC_MARKET)
        e = SimpleNamespace(symbol='BTCUSDT', smc_standing={15: [dict(low=50_000, high=50_100, name='Internal OB', bias=-1, kind='internal')]})
        self.assertIsNone(app.absorb_place(e, heat, 50_020.0))      # small places do not name an absorption
        e.smc_standing[15].append(dict(low=50_000, high=50_100, name='Swing OB', bias=-1, kind='swing'))
        event = dict(t=1_800_000_000_000, price=50_020.0, side=-1, vol=12.3, wall=80.0, x=4.2, mid=50_005.0,
                     level=app.absorb_place(e, heat, 50_020.0), stop=50_045.0, with_trend=False)
        self.assertEqual(event['level'], '15분 Swing OB')
        stats = heat.trade_stats()
        text = app.absorb_alert_text(e, heat, event, stats)
        self.assertTrue(text.startswith('🔴 SHORT (숏) · BTCUSDT · 히트맵\n★ 자리 + 흡수 · 15분 Swing OB · 매도벽이 시장가 매수를 받아냄'))
        self.assertIn('15분 추세 반대 · 목표 짧게 (손절의 1배)', text)
        self.assertNotIn('📍', text)
        payload = app.telegram_payload('1', app.RESEARCH_ALERT_PREFIX['absorb'] + text)
        self.assertIn('🧲 히트맵 흡수', payload['text'])
        self.assertNotIn('연구 후보', payload['text'])
        stats['against'] = dict(stats['against'], n=5, win=3, sum=0.4)
        trade = dict(side=-1, level='HVN', with_trend=False, entered=1_800_000_060_000, delta=-0.42, entry=50_000.0,
                     target=49_955.0, stop=50_045.0)
        text = app.absorb_entry_text(e, heat, trade, stats)
        self.assertIn('✅ 델타 확인 · ★ HVN + 흡수 진입', text)
        self.assertIn('델타 -42%', text)
        self.assertIn('추세 반대 성적: 5번 중 3번 이익', text)
        self.assertIn('🛑 손절가 50,045.00', text)
        self.assertIsNone(app.absorb_place(SimpleNamespace(symbol='BTCUSDT'), heat, 50_020.0))
    def test_text_and_level(self):
        import book_heatmap
        heat = book_heatmap.Heatmap(market=book_heatmap.BTC_MARKET)
        e = SimpleNamespace(symbol='BTCUSDT', smc_standing={15: [dict(low=50_000, high=50_100, name='Internal OB', bias=-1, kind='internal')]})
        self.assertIsNone(app.absorb_place(e, heat, 50_020.0))      # small places do not name an absorption
        e.smc_standing[15].append(dict(low=50_000, high=50_100, name='Swing OB', bias=-1, kind='swing'))
        event = dict(t=1_800_000_000_000, price=50_020.0, side=-1, vol=12.3, wall=80.0, x=4.2, mid=50_005.0,
                     level=app.absorb_place(e, heat, 50_020.0), stop=50_045.0, with_trend=False)
        self.assertEqual(event['level'], '15분 Swing OB')
        stats = heat.trade_stats()
        text = app.absorb_alert_text(e, heat, event, stats)
        self.assertTrue(text.startswith('🔴 SHORT (숏) · BTCUSDT · 히트맵\n★ 자리 + 흡수 · 15분 Swing OB · 매도벽이 시장가 매수를 받아냄'))
        self.assertIn('15분 추세 반대 · 목표 짧게 (손절의 1배)', text)
        self.assertNotIn('📍', text)
        payload = app.telegram_payload('1', app.RESEARCH_ALERT_PREFIX['absorb'] + text)
        self.assertIn('🧲 히트맵 흡수', payload['text'])
        self.assertNotIn('연구 후보', payload['text'])
        stats['against'] = dict(stats['against'], n=5, win=3, sum=0.4)
        trade = dict(side=-1, level='HVN', with_trend=False, entered=1_800_000_060_000, delta=-0.42, entry=50_000.0,
                     target=49_955.0, stop=50_045.0)
        text = app.absorb_entry_text(e, heat, trade, stats)
        self.assertIn('✅ 델타 확인 · ★ HVN + 흡수 진입', text)
        self.assertIn('델타 -42%', text)
        self.assertIn('추세 반대 성적: 5번 중 3번 이익', text)
        self.assertIn('🛑 손절가 50,045.00', text)
        self.assertIsNone(app.absorb_place(SimpleNamespace(symbol='BTCUSDT'), heat, 50_020.0))
