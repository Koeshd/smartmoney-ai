import unittest

import xgb_first_hit


class FirstHitTrials(unittest.TestCase):
    def test_overlapping_bars_and_unresolved_target_order_are_not_labels(self):
        step=xgb_first_hit.STEP
        rows=[dict(s=i*step,o=100,h=101,l=99,c=100) for i in range(40)]
        rows[28].update(l=98,c=100)
        features=[(50,1,0,25)]*len(rows)
        first=rows[28]['s']+4*60000
        minutes={first+i*60000:dict(s=first+i*60000,o=100,h=100,l=100,c=100)
                 for i in range(15)}
        minutes[first]['h']=101
        fit_before=first+15*60000
        data=xgb_first_hit._labeled_samples(rows,features,minutes,fit_before)
        self.assertEqual([sample[-1] for sample in data[1]],[1])
        self.assertEqual(xgb_first_hit._labeled_samples(rows,features,minutes,fit_before-60000)[1],[])
        minutes[first]['l']=99
        self.assertEqual(xgb_first_hit._labeled_samples(rows,features,minutes,fit_before)[1],[])
