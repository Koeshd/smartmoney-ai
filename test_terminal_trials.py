import sqlite3
import unittest

import terminal_trials


class TerminalTrialsTests(unittest.TestCase):
    def test_challenger_requires_verified_independent_support_and_no_conflict(self):
        market = dict(futures=1, interest=1, spot=None, liquidation=None, premium=0)
        decision = dict(models=dict(price=1), market=market)
        self.assertEqual(terminal_trials.challenger_side(decision), 1)
        for conflicting in (dict(spot=-1), dict(futures=None), dict(premium=1), dict(interest=None)):
            with self.subTest(conflicting=conflicting):
                self.assertEqual(terminal_trials.challenger_side(dict(decision,market=dict(market,**conflicting))), 0)
        self.assertEqual(terminal_trials.challenger_side(dict(decision,models=dict(combined=1))), 0)

    def test_frame_is_recorded_once_and_audit_keeps_waits(self):
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY, v TEXT)')
            terminal_trials.save(db,3,0,220000,'models','대기',0,1)
            terminal_trials.save(db,3,0,230000,'final','확정',1,1)
            records, gates = terminal_trials.snapshot(db,230000)
            self.assertEqual(gates[1]['counts'], {'models':1})
            self.assertEqual(records[0]['groups'], ['direction_challenger_3'])
            self.assertEqual(records[0]['at'], 220000)
