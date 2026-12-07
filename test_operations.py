import sqlite3
import unittest

import operations


class OperationTests(unittest.TestCase):
    def test_anchored_minute_does_not_guess_open_or_order(self):
        trades=[(60000,103,1),(70000,104,1)]
        siblings=[(100,106,99,102,2),None,(104,107,101,105,2)]
        parent=(100,107,99,105,6)
        self.assertEqual(len(operations.anchored_minute_candidates(trades,102,siblings,1,parent)),2)
        self.assertEqual(operations.anchored_minute_candidates(trades,102,siblings,1,
                         (100,107,99,105,7)),set())
        self.assertEqual(operations.anchored_minute_candidates([(60000,105,1),*trades],102,
                         siblings,1,parent),set())

    def test_live_studies_record_only_eligible_current_marks_once(self):
        marks = [dict(kind='confluence', result='aligned', side=1, s=0, regime=1),
                 dict(kind='breakout', result='retest', side=-1, s=0, flow_direction=1),
                 dict(kind='breakout', result='failed', side=-1, s=0),
                 dict(kind='confluence', result='aligned', side=-1, s=0),
                 dict(kind='confluence', result='aligned', side=1, s=-180000)]
        known = set()
        records = operations.study_candidates(marks,0,200000,known)
        self.assertEqual([(r['groups'][0],r['at']) for r in records],
                         [('confluence_live',200000),('breakout_live',200000)])
        self.assertEqual([r['subtype'] for r in records], ['confluence_trend','breakout_flow_opposite'])
        self.assertEqual(operations.study_candidates(marks,0,210000,known), [])

    def test_external_comparison_uses_nested_eligible_cohorts(self):
        cases = (
            (['bybit_observed'], []),
            (['matched_bybit'], ['matched_external_rejected']),
            (['matched_bybit','matched_external'], ['matched_liquidity_rejected']),
            (['matched_bybit','matched_external','matched_liquidity'], []),
        )
        for groups, extra in cases:
            with self.subTest(groups=groups):
                self.assertEqual(operations.comparison_groups(groups),groups+extra)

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

    def test_rollup_includes_signals_day_and_night(self):
        minute = operations.MINUTE
        inside = dict(at=minute, side=-1, groups=['matched_bybit','matched_external'], id='inside')
        outside = dict(at=12*60*minute, side=1, groups=['matched_bybit'], id='outside')
        board, trace = operations.report([inside,outside],{},800*minute)
        self.assertEqual(len(board), 5)
        self.assertTrue(all(row['unverified']==1 and row['evaluated']==0 for row in board))
        self.assertEqual([row['id'] for row in trace], ['outside','inside'])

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

    def test_retest_route_does_not_credit_a_target_on_ambiguous_fill_bar(self):
        m=operations.MINUTE
        candidate=dict(at=0,side=1)
        prices={i*m:dict(s=i*m,o=100,h=100,l=100,c=100) for i in range(1,16)}
        self.assertEqual(operations.evaluate(candidate,prices,16*m,limit_offset=.001)['status'],'unfilled')
        prices[m].update(l=99.8,h=101)
        self.assertEqual(operations.evaluate(candidate,prices,16*m,limit_offset=.001)['status'],'ambiguous')
        prices[m].update(h=100)
        prices[2*m]['h']=101
        self.assertEqual(operations.evaluate(candidate,prices,16*m,limit_offset=.001)['status'],'tp')
