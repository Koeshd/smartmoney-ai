from contextlib import closing
import sqlite3
import tempfile
import unittest
from pathlib import Path

import smc_learning as smc


def bar(stamp, o, h, l, c):
    return dict(s=stamp, o=o, h=h, l=l, c=c, v=2)


class SmcLearningTests(unittest.TestCase):
    def test_excludes_unknown_order_and_ignores_signal_minute(self):
        start = smc.MINUTE
        plan = dict(tf=3, at=16000, side=1, lim=100, tp=105, sl=95)
        tape = {0:bar(0,100,110,90,100), start:bar(start,101,106,99,105)}
        self.assertIsNone(smc.outcome(plan,tape,start+smc.HOLD-1,.001))
        self.assertEqual(smc.outcome(plan,tape,start+smc.HOLD,.001),
                         ('ambiguous',100,2*start,None,None))
        tape[start]=bar(start,99,106,98,105)
        status, entry, closed, exit_price, net = smc.outcome(plan,tape,start+smc.HOLD,.001)
        self.assertEqual((status,entry,closed,exit_price),('TP',99,2*start,105))
        self.assertAlmostEqual(net,(105/99-1)-.001)
        tape.pop(start)
        self.assertEqual(smc.outcome(plan,tape,start+smc.HOLD,.001),('gap',None,2*start,None,None))

    def test_train_uses_holdout_for_gate_and_refuses_insufficient_data(self):
        def samples(reverse_holdout=False):
            for i in range(380):
                at = i * 2 * smc.HOLD + 16000
                bullish = i % 2 == 0
                good = bullish if not (reverse_holdout and i >= 285) else not bullish
                yield dict(at=at,x=[float(bullish)],side=1,strategy='sweep',score=40,baseline=1,
                           lim=100,tp=102,sl=99,status='TP' if good else 'SL',
                           entry=100,net=.019 if good else -.011)
        values = list(samples())
        model, report = smc.train(values,.001)
        self.assertIsNotNone(model)
        self.assertTrue(report['ready'])
        self.assertGreater(report['ml']['net'], report['baseline']['net'])
        model, report = smc.train(list(samples(reverse_holdout=True)),.001)
        self.assertIsNone(model)
        self.assertFalse(report['ready'])
        self.assertLess(report['ml']['net'], report['baseline']['net'])
        self.assertIsNone(smc.train(values[:70],.001)[0])

    def test_capture_persists_one_calibrated_signal_and_recovers_plan(self):
        with tempfile.TemporaryDirectory() as d, closing(sqlite3.connect(Path(d)/'market.sqlite3')) as db:
            path=Path(d)/'market.sqlite3'
            db.row_factory=sqlite3.Row
            db.execute('CREATE TABLE candles(tf,s,o,h,l,c)')
            strategies=['sweep','bos']
            model=smc.Research(db,path,None,strategies,.001)
            self.assertIsNone(db.execute("SELECT 1 FROM main.sqlite_master WHERE name='smc_ml_plan'").fetchone())
            step=3*smc.MINUTE
            rows=[bar(i*step,99,102,98,100) for i in range(30)]
            at=rows[-1]['s']+step+16000
            buy=dict(strategy='sweep',side=1,ref=100,limit=100,tp=104,sl=99,coverage=0,
                     score=0,price_score=0,price_structure=0,x=[0.0]*12)
            model.models[3,'price']=((0,[],[]),([],[(.70,30)]))
            with db:
                self.assertEqual(model.capture(rows,3,at,[buy],{False:35,True:60})['p'],.70)
                self.assertIsNone(model.capture(rows,3,at,[buy],{False:35,True:60}))
            model=smc.Research(db,path,None,strategies,.001)
            marker,=model.chart(3,0,at)
            self.assertEqual((marker['side'],marker['engine']), (1,'smc_ml'))
            start=smc.entry_time(at)
            db.execute('INSERT INTO candles VALUES(1,?,?,?,?,?)',(start,99.5,104,99.5,104))
            with db:
                model.settle(start+smc.HOLD+16000)
            signal,=model.state(at)['recent']
            self.assertEqual((signal['status'],signal['calibration_n']),('TP',30))
