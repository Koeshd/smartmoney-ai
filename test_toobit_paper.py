from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest

import toobit_paper
import xgb_bonus


M=60_000


def candle(stamp,o,h,l,c):
    return dict(s=stamp,o=o,h=h,l=l,c=c,v=1)


class ToobitPaperTests(unittest.TestCase):
    def test_public_candles_exclude_forming_and_reject_malformed_ohlc(self):
        records=[[M,100,102,99,101,1],[2*M,101,103,99,102,1]]
        self.assertEqual(list(toobit_paper.closed_candles(records,2*M+15000)),[M])
        with self.assertRaises(ValueError):
            toobit_paper.closed_candles([[M,100,99,98,101,1]],3*M)

    def test_automatic_route_uses_toobit_price_ticks_and_resumes_from_stored_state(self):
        with tempfile.TemporaryDirectory() as root:
            path=Path(root)/'smc900.sqlite3'
            with closing(xgb_bonus.Trial(path,M).db) as trial, closing(sqlite3.connect(':memory:')) as market:
                market.execute('CREATE TABLE candles(tf INTEGER,s INTEGER,c REAL)')
                market.execute('INSERT INTO candles VALUES(1,?,100)',(M,))
                trials=xgb_bonus.Trial(path,M)
                with closing(trials.db):
                    trials.register(M,3,1,2*M+10000,dict(score=61,limit=100,tp=104,sl=98),
                                    70,True,['ob'])
                paper=toobit_paper.Paper(path,2*M)
                with closing(paper.db):
                    paper.choose(trial,market,{M:candle(M,102,103,101,102)},2*M+15000)
                    self.assertAlmostEqual(paper.active()['lim'],102)
                    self.assertAlmostEqual(paper.active()['tp'],106.08)
                    paper.run({3*M:candle(3*M,102,104,101,103)},4*M+15000)
                    self.assertEqual(paper.active()['status'],'open')
                    paper.configure(False,4*M+15000)
                    self.assertEqual(paper.active()['status'],'open')
                reopened=toobit_paper.Paper(path,4*M+15000)
                with closing(reopened.db):
                    self.assertFalse(reopened.enabled)
                    reopened.run({4*M:candle(4*M,103,107,102,106)},5*M+15000)
                    state=reopened.state(5*M+15000)
                    self.assertEqual((state['stats']['trades'],state['history'][0]['status']),(1,'TP'))
                    self.assertFalse(state['live'])

    def test_order_does_not_infer_which_target_hit_first_or_fill_before_placement(self):
        base=dict(side=1,lim=100,tp=104,sl=98,status='open',expiry=5*M,deadline=10*M)
        result=toobit_paper.advance(base,candle(M,100,106,95,101))
        self.assertEqual(result,dict(status='ambiguous'))
        resting=dict(base,status='waiting')
        self.assertEqual(toobit_paper.advance(resting,candle(5*M,99,101,98,100)),dict(status='unfilled'))
