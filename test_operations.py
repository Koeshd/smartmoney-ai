import sqlite3
import unittest

import operations


class OperationTests(unittest.TestCase):
    def test_uses_next_complete_minute_and_excludes_ambiguous_or_missing(self):
        minute = operations.MINUTE
        record = dict(at=minute+16000, side=1, groups=['matched_bybit'], id='example')
        prices = {s*minute: dict(s=s*minute, o=100, h=100, l=100, c=100)
                  for s in range(1,17)}
        prices[minute]['h'] = 150
        prices[2*minute]['h'] = 101
        outcome = operations.evaluate(record, prices, 17*minute)
        self.assertEqual((outcome['start'],outcome['status']), (2*minute,'tp'))
        self.assertEqual(operations.evaluate(record, prices, 16*minute)['status'],'pending')
        prices[2*minute]['l'] = 99
        self.assertEqual(operations.evaluate(record, prices, 17*minute)['status'],'ambiguous')
        del prices[4*minute]
        self.assertEqual(operations.evaluate(record, prices, 17*minute)['status'],'gap')

    def test_rollup_counts_outcomes_and_excludes_signals_outside_kst_session(self):
        minute = operations.MINUTE
        inside = dict(at=minute, side=-1, groups=['matched_bybit','matched_external'], id='inside')
        outside = dict(at=12*60*minute, side=1, groups=['matched_bybit'], id='outside')
        board, trace = operations.report([inside,outside],{},100*minute)
        self.assertEqual(len(board), 2)
        self.assertTrue(all(row['unverified']==1 and row['evaluated']==0 for row in board))
        self.assertEqual([row['id'] for row in trace], ['inside'])

    def test_repair_window_starts_at_the_first_missing_candle(self):
        db = sqlite3.connect(':memory:')
        try:
            db.execute('CREATE TABLE candles(tf INTEGER, s INTEGER)')
            db.executemany('INSERT INTO candles VALUES(1,?)', [(0,),(120000,)])
            self.assertEqual(operations.missing_price_window(db,1,180000,3),(60000,180000,1))
            db.execute('INSERT INTO candles VALUES(1,60000)')
            self.assertIsNone(operations.missing_price_window(db,1,180000,3))
        finally:
            db.close()
