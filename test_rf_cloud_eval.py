import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import rf_cloud_eval as comparison
import rf_alerts


class CloudComparisonTests(unittest.TestCase):
    def test_cloud_requires_confirmed_available_point_and_matching_direction(self):
        tf, stamp = 3, 100*comparison.MINUTE
        step = tf*comparison.MINUTE
        trial = dict(s=stamp,side=1,base=False,score=.58,threshold=.60,bonus_candidate=True)
        at = stamp+step+1000
        future = stamp+step, 102, 101, 1
        stale = stamp-3*step, 102, 101, 1
        wrong = stamp-step, 99, 100, -1
        for point in (None, future, stale, wrong):
            self.assertFalse(comparison.observation(tf,trial,at,point)['bonus'])
        saved = comparison.observation(tf,trial,at,(stamp-step,102,101,1))
        self.assertTrue(saved['bonus'])
        self.assertFalse(saved['base'])
        self.assertEqual(saved['cloud']['projected'],stamp+25*step)

    def test_live_records_share_one_unchanged_outcome_and_use_observation_time(self):
        minute = comparison.MINUTE
        # RF baseline long, a near-threshold long, and baseline short with opposite cloud.
        times = (80*minute,100*minute,130*minute)
        observations = []
        for stamp,side,base,cloud_side in zip(times,(1,1,-1),(True,False,True),(1,1,1)):
            trial=dict(s=stamp,side=side,base=base,score=.62 if base else .58,
                       threshold=.60,bonus_candidate=not base)
            observations.append(comparison.observation(1,trial,stamp+minute+900,(stamp-minute,102,101,cloud_side)))
        prices = {stamp:dict(s=stamp,o=100,h=101,l=100,c=100.1) for stamp in range(0,155*minute,minute)}
        report = comparison.summarize(observations,prices,155*minute,since=0,through=155*minute)
        long=next(row for row in report['rows'] if row['tf']==1 and row['side']==1 and row['period']=='all')
        self.assertEqual((long['baseline']['signals'],long['bonus']['signals'],long['filter']['signals']),(1,2,1))
        self.assertEqual(long['baseline']['mean'],long['bonus']['mean'])
        short=next(row for row in report['rows'] if row['tf']==1 and row['side']==-1 and row['period']=='all')
        self.assertEqual(short['baseline']['sl'],1)
        self.assertEqual(short['filter']['signals'],0)
        self.assertIsNone(short['filter']['mean'])

    def test_capture_preserves_first_observation_when_flow_is_recovered_later(self):
        with sqlite3.connect(':memory:') as db:
            db.executescript("""
                CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT);
                CREATE TABLE flow1200(s,tf,buy,sell,cluster_buy,cluster_sell,oi,imb,status);
            """)
            minute = comparison.MINUTE
            rows=[dict(s=stamp*minute,o=100,h=110,l=90,c=100) for stamp in range(65)]
            trial=dict(s=64*minute,side=1,base=True,score=.65,threshold=.60,bonus_candidate=False)
            at=65*minute+3000
            comparison.capture(db,1,rows,trial,at)
            db.executemany('INSERT INTO flow1200 VALUES(?,?,?,?,?,?,?,?,?)',
                           [(row['s'],1,5,1,100,0,100,.1,'ok') for row in rows])
            comparison.capture(db,1,rows,trial,at+40000)
            report=comparison.report(db,{},70*minute,70*minute)
            self.assertEqual(report['candidates'],1)
            self.assertEqual(report['covered'],0)

    def test_archive_replay_uses_cloud_from_an_earlier_fully_closed_candle(self):
        minute=comparison.MINUTE
        trial=dict(s=70*minute,side=1,base=True,score=.65,threshold=.60,bonus_candidate=False)
        points=[(69*minute,102,101,-1),(70*minute,102,101,1)]
        result,=comparison.replay_records(1,[trial],points,16000)
        self.assertEqual(result['cloud']['s'],69*minute)
        self.assertFalse(result['filter'])


class CloudCaptureTests(unittest.IsolatedAsyncioTestCase):
    async def test_live_observes_near_threshold_candidate_without_sending_signal(self):
        minute=comparison.MINUTE
        close=100*minute
        stamp=close-minute
        at=close+1500
        rows=[dict(s=s,o=100,h=110,l=90,c=100,v=3,source='ws') for s in range(0,close,minute)]
        with sqlite3.connect(':memory:') as db:
            db.executescript("""
                CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT);
                CREATE TABLE flow1200(s,tf,buy,sell,cluster_buy,cluster_sell,oi,imb,status);
            """)
            db.executemany('INSERT INTO flow1200 VALUES(?,?,?,?,?,?,?,?,?)',
                           [(row['s'],1,5,1,100,0,100,.1,'ok') for row in rows[:-1]])
            engine=SimpleNamespace(db=db,connected=True,ack=True,last=at,telegram=True,
                                   research_alerts={'rf':True},queue_research=Mock(),
                                   contiguous=lambda tf,cut,n:rows if tf==1 and cut==close else [])
            alert=rf_alerts.Alerts(0)
            candidate=dict(s=stamp,side=1,base=False,score=.58,threshold=.60,bonus_candidate=True)
            with patch.object(rf_alerts,'calculate',return_value={'1':{'signal':None,'trial':candidate}}):
                await alert.tick(engine,lambda:at,lambda ts,tf:'')
            engine.queue_research.assert_not_called()
            result=comparison.report(db,{},at,at)
            self.assertEqual((result['covered'],result['candidates']),(1,1))
            long=next(row for row in result['rows'] if row['tf']==1 and row['side']==1 and row['period']=='all')
            self.assertEqual((long['baseline']['signals'],long['bonus']['signals']),(0,1))
