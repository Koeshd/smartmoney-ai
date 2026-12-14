import sqlite3
import unittest

import harmonic_stats as hs

M = 60_000


def db():
    con = sqlite3.connect(':memory:')
    con.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY, v TEXT)')
    con.execute('CREATE TABLE candles(tf INT, s INT, o REAL, h REAL, l REAL, c REAL, v REAL)')
    return con


def pattern(s=10 * M, side=1, entry=100., atr=1., pid='gartley-1-1'):
    return dict(id=pid, type='gartley', name='가틀리', side=side, confirmed_s=s, entry=entry, atr=atr, score=.6, fit=.8)


def bars(con, start, prices):
    for i, (h, l, c) in enumerate(prices, 1):
        con.execute('INSERT INTO candles VALUES(1,?,?,?,?,?,1)', (start + i * M, c, h, l, c))


class HarmonicStatsTests(unittest.TestCase):
    def test_store_once_and_take_profit(self):
        con = db()
        self.assertEqual(hs.store(con, [pattern()], 'live'), 1)
        self.assertEqual(hs.store(con, [pattern()], 'live'), 0)
        bars(con, 10 * M, [(100.5, 99.5, 100.2), (101.2, 100.1, 101.)])
        self.assertEqual(hs.settle(con, 20 * M), 1)
        rec = hs.records(con)[0]
        self.assertEqual(rec['status'], 'tp')
        self.assertAlmostEqual(rec['pnl'], 1.)

    def test_fast_alert_is_scored_apart(self):
        con = db()
        hs.store(con, [pattern()], 'live')
        f = dict(id='gartley-1-5-9', type='gartley', name='가틀리', side=1, fit=.8)
        self.assertEqual(hs.store_early(con, f, 10 * M, 100., 1.), 1)
        self.assertEqual(hs.store_early(con, f, 10 * M, 100., 0.), 0)
        bars(con, 10 * M, [(101.2, 99.5, 101.)])
        hs.settle(con, 20 * M)
        rep = hs.report(con, 20 * M)
        row = lambda t: t['periods']['all']['rows'][0]
        self.assertEqual((row(rep)['n'], row(rep['early']['1'])['n'], row(rep['early']['all'])['wins']), (1, 1, 1))

    def test_both_sides_in_one_bar_is_a_loss(self):
        con = db()
        hs.store(con, [pattern(side=-1)], 'live')
        bars(con, 10 * M, [(101.5, 98.5, 100.)])
        hs.settle(con, 20 * M)
        rec = hs.records(con)[0]
        self.assertEqual(rec['status'], 'sl')
        self.assertAlmostEqual(rec['pnl'], -1.)

    def test_time_exit_and_report(self):
        con = db()
        hs.store(con, [pattern()], 'replay')
        bars(con, 10 * M, [(100.3, 99.8, 100.1)] * hs.HORIZON)
        self.assertIsNone(hs.resolve(hs.records(con)[0], []))
        hs.settle(con, 40 * M)
        rec = hs.records(con)[0]
        self.assertEqual(rec['status'], 'time')
        rep = hs.report(con, 40 * M)
        row = next(r for r in rep['periods']['all']['rows'] if r['group'] == 'all' and r['side'] == 0)
        self.assertEqual(row['n'], 1)
        self.assertAlmostEqual(row['mean_net'], .1 - hs.FEE)
        self.assertEqual(rep['replayed'], 1)

    def test_missing_minute_is_unverified(self):
        con = db()
        hs.store(con, [pattern()], 'live')
        con.execute('INSERT INTO candles VALUES(1,?,100,100.2,99.9,100,1)', (12 * M,))
        hs.settle(con, 20 * M)
        self.assertEqual(hs.records(con)[0]['status'], 'unverified')

    def test_pattern_without_atr_is_skipped(self):
        con = db()
        self.assertEqual(hs.store(con, [pattern(atr=None)], 'live'), 0)


    def test_other_timeframes_use_their_own_bars(self):
        con = db()
        hs.store(con, [pattern(s=30 * M)], 'live', 5)
        hs.store(con, [pattern(s=30 * M)], 'live')                 # same id on 1-minute bars: a separate record
        self.assertEqual(len(hs.records(con)), 2)
        con.execute('INSERT INTO candles VALUES(5,?,100,100.4,99.6,100.1,1)', (35 * M,))
        con.execute('INSERT INTO candles VALUES(5,?,100,101.5,100.0,101.2,1)', (40 * M,))
        hs.settle(con, 46 * M)
        five = [r for r in hs.records(con) if r['tf'] == 5][0]
        self.assertEqual((five['status'], five['exit_s']), ('tp', 40 * M))
        rep = hs.report(con, 50 * M, (1, 5))
        pick = lambda tf: [r for r in rep['by_tf'][tf]['periods']['all']['rows'] if r['group'] == 'all' and r['side'] == 0][0]
        self.assertEqual(pick('5')['n'], 1)
        self.assertEqual(pick('all')['n'] + pick('all')['open'] + pick('all')['unverified'], 2)
        self.assertEqual(rep['periods'], rep['by_tf']['1']['periods'])


if __name__ == '__main__':
    unittest.main()
