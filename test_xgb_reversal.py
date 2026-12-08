import unittest
from unittest.mock import patch

import xgb_reversal as xgb


STEP = 60_000


def bar(index, low=98.0, high=102.0, close=100.0):
    return dict(s=index * STEP, o=100.0, h=high, l=low, c=close, v=1.0)


class XgbReversalTests(unittest.TestCase):
    def test_paper_summary_counts_closed_plans_and_excludes_gaps(self):
        def plan(index):
            return dict(s=index*STEP, side=1, active=True, entry=100, stop=95,
                        tp1=105, tp2=108, tp3=110, hits=[False, False, False])
        bars = [bar(0, high=120), bar(1, high=111), bar(2, high=106),
                bar(3, high=111), bar(4), bar(6)]
        result = xgb.paper_summary(bars, [plan(0), plan(1), plan(4), plan(6)], STEP)
        self.assertEqual((result['bars'], result['evaluated'], result['wins'],
                          result['open'], result['gaps']), (6, 2, 1, 1, 1))
        self.assertAlmostEqual(result['average'], .05)

    def test_label_uses_all_fifteen_following_bars_and_excludes_candidate(self):
        bars = [bar(0, low=73, high=120), *[bar(i) for i in range(1, 16)]]
        atr = [4.0] * len(bars)
        self.assertEqual(xgb._excursions(bars, 0, atr), (0, .5, 0, .5))
        bars[15] = bar(15, low=93, high=109)
        self.assertEqual(xgb._excursions(bars, 0, atr), (1, 2.25, 1, 1.75))

    def test_training_labels_do_not_include_scoring_candle(self):
        bars = [bar(i) for i in range(251)]
        points = [(float(i), 0.0, 0.0, 0.0) for i in range(len(bars))]
        atr = [4.0] * len(bars)
        with patch.object(xgb, "_fit", return_value=None) as first:
            xgb._train(bars, points, atr, 250)
        bars[250] = bar(250, low=5.0, high=500.0)
        with patch.object(xgb, "_fit", return_value=None) as second:
            xgb._train(bars, points, atr, 250)
        self.assertEqual(first.call_args_list, second.call_args_list)
        self.assertEqual(len(first.call_args_list[0].args[0]), 235)

    def test_tree_both_prioritizes_and_scores_the_predictive_feature(self):
        points = [(float(i), 0.0, 0.0, 0.0) for i in range(40)]
        labels = [float(i >= 20) for i in range(40)]
        indices = list(range(39))
        orders = [(indices, [i + .5 for i in indices]), *[(indices, [None] * 39)] * 3]
        fitted = xgb._fit(points, labels, orders, classifier=True)
        self.assertLess(xgb._predict(fitted, points[3], classifier=True), .25)
        self.assertGreater(xgb._predict(fitted, points[30], classifier=True), .75)
        self.assertGreater(fitted[2][0], 0)
        self.assertEqual(fitted[2][1:], [0, 0, 0])

    def test_signals_stay_on_confirmed_candle_and_gaps_reset_training(self):
        bars = [bar(i) for i in range(302)]
        bars[300] = bar(300, low=96, high=102, close=101)
        feature_stub = ([(50.0, 1.0, 0.0, 30.0)] * len(bars), [4.0] * len(bars))
        classifier = (1.6, [], [2, 1, 0, 1])
        regressor = (3.0, [], [0, 0, 0, 0])
        models = (classifier, regressor, classifier, regressor)
        with (patch.object(xgb, "_features", return_value=feature_stub),
              patch.object(xgb, "_train", return_value=models)):
            early, _ = xgb.replay(bars[:301], step=STEP)
            later, _ = xgb.replay(bars, step=STEP)
            gap, _ = xgb.replay(bars[:200] + bars[201:], step=STEP)
        self.assertEqual(early, later)
        self.assertEqual([(row["s"], row["side"]) for row in later], [(300 * STEP, 1)])
        self.assertEqual(tuple(later[0][k] for k in ("entry", "sl", "tp1", "tp2", "tp3")),
                         (101, 95, 107, 110, 113))
        self.assertAlmostEqual(sum(later[0]["importance"]), 100)
        self.assertEqual(gap, [])

    def test_plan_stop_priority_and_breakeven_on_later_candle(self):
        plan = dict(s=STEP, last_s=STEP, side=1, active=True, status="open",
                    entry=100, sl=95, stop=95, tp1=105, tp2=108, tp3=110,
                    hits=[False, False, False])
        move = xgb.advance(plan, bar(2, low=98, high=106))
        self.assertTrue(move["active"])
        self.assertEqual((move["stop"], move["hits"]), (100, [True, False, False]))
        self.assertEqual(plan["stop"], 95)
        closed = xgb.advance(move, bar(3, low=98, high=111))
        self.assertEqual((closed["status"], closed["closed_s"]), ("sl", 3 * STEP))
        both = xgb.advance(plan, bar(2, low=94, high=111))
        self.assertEqual((both["status"], both["hits"]), ("sl", [False, False, False]))
