from contextlib import closing
from pathlib import Path
import json
import sqlite3
import tempfile
import unittest
import zlib

from app import Live1212
import xgb_bonus


M=xgb_bonus.MINUTE
PLAN=dict(limit=100,tp=103,sl=98)


class BonusTrialTests(unittest.TestCase):
    def test_bonus_only_changes_score_and_never_demotes_a_candidate(self):
        self.assertEqual(xgb_bonus.flags(60,70,True),(False,True))
        self.assertEqual(xgb_bonus.flags(60,70,False),(False,False))
        self.assertEqual(xgb_bonus.flags(70,70,False),(True,True))

    def test_verified_trade_is_counted_in_each_selected_arm_only_once(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'smc900.sqlite3'
            trial=xgb_bonus.Trial(path,0)
            with closing(trial.db), closing(sqlite3.connect(':memory:')) as prices:
                prices.execute('CREATE TABLE tape1100(s INTEGER PRIMARY KEY, status TEXT, blob BLOB)')
                trial.register(0,1,1,1000,dict(PLAN,score=70),70,False,['ob'])
                trial.register(M,1,1,M+1000,dict(PLAN,score=65),70,True,['fvg'])
                trial.register(M,1,1,M+2000,dict(PLAN,score=90),70,True,['fvg'])
                for stamp,stream in (
                    (0,[(1001,104,1)]),
                    (M,[(M,99,1),(M+1000,104,1)]),
                    (2*M,[(2*M,99,1),(2*M+1000,97,1)]),
                ):
                    prices.execute('INSERT INTO tape1100 VALUES(?,?,?)',
                                   (stamp,'ok',zlib.compress(json.dumps(stream).encode())))
                trial.settle(3*M,prices,Live1212.move)
                trial.settle(4*M,prices,Live1212.move)
                summary=xgb_bonus.report(path,4*M)
        a,b,added=(summary['groups'][k] for k in ('baseline','boosted','bonus_only'))
        self.assertEqual((a['signals'],b['signals'],added['signals']),(1,2,1))
        self.assertEqual((a['trades'],b['trades'],added['trades']),(1,2,1))
        self.assertAlmostEqual(a['mean'],.03-(.0002+1.03*.0002)*.4)
        self.assertAlmostEqual(added['mean'],-.03-(.0002+.97*.0008)*.4)
        self.assertAlmostEqual(b['mean'],(a['mean']+added['mean'])/2)

    def test_missing_tape_does_not_become_a_zero_return_trade(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'smc900.sqlite3'
            trial=xgb_bonus.Trial(path,0)
            with closing(trial.db), closing(sqlite3.connect(':memory:')) as prices:
                prices.execute('CREATE TABLE tape1100(s INTEGER PRIMARY KEY, status TEXT, blob BLOB)')
                trial.register(0,3,-1,1000,dict(limit=100,tp=97,sl=102,score=70),70,True,['fvg'])
                trial.settle(6*M,prices,Live1212.move)
                result=xgb_bonus.report(path,6*M)['groups']['baseline']
                self.assertEqual((result['signals'],result['trades'],result['excluded']),(1,0,1))
                self.assertIsNone(result['mean'])
