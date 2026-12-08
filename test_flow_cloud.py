import sqlite3
import unittest

import flow_cloud


STEP=flow_cloud.EXTERNAL_STEP


def price_rows(n):
    return [dict(s=i*STEP,h=110,l=90,c=100) for i in range(n)]


def flow_rows(n,side):
    return {i*STEP:dict(buy=9 if side>0 else 1,sell=1 if side>0 else 9,
                        cluster_buy=300 if side>0 else 0,cluster_sell=0 if side>0 else 300,
                        oi=100,imb=0) for i in range(n)}


class FlowCloudTests(unittest.TestCase):
    def test_identical_price_history_gives_opposite_clouds_from_opposite_actual_trades(self):
        prices=price_rows(60)
        for side in (1,-1):
            result=flow_cloud.build(prices,STEP,flow_rows(60,side),[],expected=59*STEP,
                                    decision=dict(models=dict(price=side)))
            observed,fast,slow,direction=result['points'][-1]
            self.assertEqual((observed,result['asof'],result['lead_bars']),(59*STEP,60*STEP,26))
            self.assertEqual((result['side'],direction),(side,side))
            self.assertGreater(side*(fast-slow),0)
        empty=flow_cloud.build(prices,STEP,{},[],expected=59*STEP,decision=dict(models=dict(price=1)))
        self.assertEqual((empty['points'],empty['side']),([],0))

    def test_external_market_observation_cannot_affect_earlier_bars(self):
        prices=price_rows(60)
        flows=flow_rows(60,1)
        outside=[dict(close=50*STEP,at=50*STEP+30000,score=-1,venues=['OKX','Coinbase'],wall=-1)]
        previous=flow_cloud.build(prices[:50],STEP,flows,[])
        updated=flow_cloud.build(prices,STEP,flows,outside)
        self.assertEqual([p for p in updated['points'] if p[0]<50*STEP],previous['points'])
        during=flow_cloud.build(prices[:51],STEP,flows,outside)
        self.assertEqual(during['sources']['external'],-1)
        self.assertNotEqual(during['points'][-1][1:3],flow_cloud.build(prices[:51],STEP,flows,[])['points'][-1][1:3])
        self.assertIsNone(updated['sources']['external'])

    def test_checked_market_feed_needs_two_venues_and_records_one_snapshot(self):
        self.assertEqual(flow_cloud.external_pressure(dict(coinbase=20)),(None,['Coinbase']))
        self.assertEqual(flow_cloud.external_pressure(dict(okx=.12,kraken=.12)),(None,['OKX','Kraken']))
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT)')
            flow_cloud.save_external(db,STEP,STEP+40000,dict(okx=.12,kraken_flow=15),0)
            flow_cloud.save_external(db,STEP,STEP+65000,dict(okx=-.12,kraken_flow=-15),0)
            saved=flow_cloud.external_history(db)
            self.assertEqual((len(saved),saved[0]['score'],saved[0]['venues']),(1,1,['OKX','Kraken']))

    def test_ambiguous_or_missing_verified_flow_leaves_the_current_stamp_empty(self):
        rows=price_rows(60)
        flows=flow_rows(60,1)
        flows.pop(59*STEP)
        result=flow_cloud.build(rows,STEP,flows,[],expected=59*STEP,decision=dict(models=dict(price=1)))
        self.assertEqual(result['side'],0)
        self.assertEqual(result['points'][-1][0],58*STEP)
        opposed=flow_cloud.build(rows[:-1],STEP,flows,[],expected=58*STEP,
                                 decision=dict(models=dict(price=1,combined=-1)))
        self.assertEqual((opposed['structure'],opposed['side']),(1,0))
