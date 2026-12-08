from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import bybit_performance as trial
import operations


M=trial.MINUTE


def marker(at,engine='breakout_live',side=1):
    return dict(id=operations.signal_id(engine,at,3,side),s=at-M,at=at,engine=engine,tf=3,side=side)


def history(count,kind='win',engine='breakout_live'):
    candidates=[marker(20*i*M,engine) for i in range(1,count+1)]
    result={}
    for r in candidates:
        first=r['at']+M
        for s in range(first,first+trial.WINDOW,M):
            result[s]=dict(s=s,o=100,h=101 if kind=='win' else 100,l=100,c=100)
    return candidates,result


class BybitScoreTests(unittest.TestCase):
    def test_demo_candidates_require_passing_costs_and_valid_confirmed_reference(self):
        records,prices=history(20)
        t=430*M
        candidate=dict(marker(t-5000),s=t-4*M)
        too_new=dict(marker(t-4000),s=t-2*M)
        with TemporaryDirectory() as root:
            path=Path(root)/'market.sqlite3'
            with closing(sqlite3.connect(path)) as db,db:
                db.execute('CREATE TABLE candles(tf INTEGER,s INTEGER,c REAL)')
                db.execute('INSERT INTO candles VALUES(3,?,100)',(candidate['s'],))
            with patch.object(trial,'load_market',return_value=(records+[candidate,too_new],prices,425*M)):
                plans=trial.demo_candidates(path,t,trial.TAKER)
                self.assertEqual([r['id'] for r in plans],[candidate['id']])
                self.assertAlmostEqual(plans[0]['tp'],100.3)
                self.assertEqual(trial.demo_candidates(path,t,.005),[])

    def test_only_nonoverlapping_completed_positive_after_fees_performance_qualifies(self):
        records,prices=history(20)
        stable=trial.leaderboard(records,prices,425*M)[0]
        self.assertTrue(stable['eligible'])
        self.assertAlmostEqual(stable['mean'],.003-.00055*2.003)
        overlapped=sorted(records+[marker(records[0]['at']+M)],key=lambda row:row['at'])
        self.assertEqual(trial.leaderboard(overlapped,prices,425*M)[0]['evaluated'],20)
        self.assertFalse(trial.leaderboard(records[:-1],prices,425*M)[0]['eligible'])
        self.assertFalse(trial.leaderboard(records,prices,415*M)[0]['eligible'])
        records,prices=history(20,'flat')
        self.assertFalse(trial.leaderboard(records,prices,425*M)[0]['eligible'])

        records,prices=history(20)
        last_ten=records[-trial.RECENT_TRADES:]
        for r in last_ten:
            first=r['at']+M
            for stamp in range(first,first+trial.WINDOW,M):
                prices[stamp]['h']=100
        row=trial.leaderboard(records,prices,425*M)[0]
        self.assertGreater(row['mean'],0)
        self.assertEqual(row['reason'],'최근 8건 평균 0 이하')

    def test_entry_requires_current_qualified_signal_and_preserves_an_existing_position(self):
        records,prices=history(20)
        t=430*M
        next_signal=marker(t-1000)
        with TemporaryDirectory() as root:
            paper=trial.Paper(Path(root)/'data.sqlite3',t-2000)
            with closing(paper.db):
                paper.tick(records+[next_signal],prices,t,t,connected=True,session=False)
                self.assertIsNone(paper.active())
                paper.tick(records+[marker(t-1000,'external_live')],prices,t,t,connected=True,session=True)
                self.assertIsNone(paper.active())
                paper.tick(records+[next_signal],prices,t,t,connected=True,session=True)
                self.assertEqual(paper.active()['id'],next_signal['id'])
                for s in range(t+M,t+M+trial.WINDOW,M):
                    prices[s]=dict(s=s,o=100,h=101,l=100,c=100)
                paper.tick(records+[next_signal],prices,t+2*M,t+2*M,connected=True,session=True)
                self.assertEqual(paper.active()['status'],'open')
                paper.configure(False)
                self.assertEqual(paper.active()['status'],'open')
                paper.tick(records+[next_signal],prices,t+17*M,t+17*M,connected=True,session=True)
                self.assertIsNone(paper.active())
                self.assertEqual(paper.state(t+17*M)['orders'][0]['status'],'tp')
