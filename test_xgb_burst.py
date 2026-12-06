import unittest
from unittest.mock import call, patch

import xgb_burst as burst


def candle(stamp, *, open_price=1000.0, high=1001.0, low=999.0, close=1000.0):
    return dict(s=stamp, o=open_price, h=high, l=low, c=close, v=1.0)


class XgbBurstTests(unittest.TestCase):
    def test_outcome_starts_at_first_full_minute_and_uses_its_open(self):
        confirmed = burst.STEP
        minutes = {
            stamp: candle(stamp)
            for stamp in range(confirmed, confirmed + burst.HORIZON + burst.MINUTE, burst.MINUTE)
        }
        minutes[confirmed] = candle(confirmed, high=1100.0)
        end = confirmed + burst.HORIZON
        minutes[end] = candle(end, low=900.0)
        start = confirmed + burst.MINUTE
        minutes[start] = candle(start, open_price=1003.0, high=1003.0, low=1000.0)
        for stamp in range(start + burst.MINUTE, end, burst.MINUTE):
            minutes[stamp] = candle(stamp, low=1000.0)

        self.assertEqual(burst.first_hit(minutes, confirmed, 5.0), (0, None))
        last = end - burst.MINUTE
        minutes[last] = candle(last, high=1008.0, low=1000.0)
        self.assertEqual(burst.first_hit(minutes, confirmed, 5.0), (1, last))

    def test_ambiguous_bar_or_missing_minute_does_not_create_a_label(self):
        confirmed = burst.STEP
        minutes = {
            stamp: candle(stamp)
            for stamp in range(confirmed + burst.MINUTE, confirmed + burst.HORIZON, burst.MINUTE)
        }
        second = confirmed + 2 * burst.MINUTE
        minutes[second] = candle(second, high=1004.0, low=996.0)
        self.assertIsNone(burst.first_hit(minutes, confirmed, 3.0))
        minutes[second] = candle(second, open_price=997.0, high=1004.0, low=996.0)
        self.assertEqual(burst.first_hit(minutes, confirmed, 3.0), (-1, second))
        del minutes[confirmed + burst.HORIZON - burst.MINUTE]
        self.assertIsNone(burst.first_hit(minutes, confirmed, 3.0))

    def test_training_uses_only_the_previous_window_with_complete_outcomes(self):
        stamp = (burst.LOOKBACK + 100) * burst.STEP
        oldest = stamp - burst.LOOKBACK * burst.STEP
        latest = stamp - burst.STEP - burst.HORIZON
        point = (1.0, 2.0, 3.0, 4.0)
        samples = [(s, point, 5.0) for s in (oldest - burst.STEP, oldest, latest, latest + burst.STEP)]
        minutes = {}
        with (patch.object(burst, "MIN_TRAIN", 2), patch.object(burst, "MIN_SIDE", 1),
              patch.object(burst, "first_hit", side_effect=[(1, None), (-1, None)]) as labels,
              patch.object(burst, "_fit", side_effect=["long model", "short model"]) as fit):
            self.assertEqual(burst._train(samples, minutes, stamp), (("long model", "short model"), 2))
        self.assertEqual(labels.call_args_list, [
            call(minutes, oldest + burst.STEP, 5.0),
            call(minutes, latest + burst.STEP, 5.0),
        ])
        self.assertEqual([invocation.args[1] for invocation in fit.call_args_list],
                         [[1.0, 0.0], [0.0, 1.0]])

    def test_training_requires_valid_examples_on_both_sides(self):
        stamp = burst.LOOKBACK * burst.STEP
        samples = [(i * burst.STEP, (1, 2, 3, 4), 3.0) for i in range(burst.MIN_TRAIN)]
        with (patch.object(burst, "first_hit", return_value=(1, None)),
              patch.object(burst, "_fit") as fit):
            self.assertEqual(burst._train(samples, {}, stamp), (None, burst.MIN_TRAIN))
        fit.assert_not_called()

    def test_incremental_replay_is_causal_and_deduplicated(self):
        bars = [candle(i * burst.STEP) for i in range(365)]
        fitted = ((1.6, [], []), (-2.0, [], []))
        anchor = 3 * burst.RETRAIN_EVERY * burst.STEP

        def train(_samples, _minutes, stamp):
            return (fitted, 321) if stamp == anchor else (None, 0)

        with (patch.object(burst, "_train", side_effect=train),
              patch.object(burst, "MIN_SCORE_HISTORY", 0)):
            tracker = burst.Tracker()
            prefix, _ = tracker.update(bars[:361], {})
            more, _ = tracker.update(bars[359:], {})
            repeated, _ = tracker.update(bars, {})
            replay, status = burst.replay(bars, {})
            gap, gap_status = burst.replay(bars[:361] + bars[362:], {})
        self.assertEqual(repeated, [])
        self.assertEqual(prefix + more, replay)
        self.assertEqual(gap, prefix)
        self.assertTrue(gap_status["ready"])
        self.assertIsNone(gap_status["long_score"])
        self.assertTrue(status["ready"])
        self.assertEqual([(mark["s"], mark["side"]) for mark in replay],
                         [(anchor, 1), (anchor + burst.COOLDOWN, 1)])
        self.assertEqual(tuple(prefix[0][k] for k in ("entry", "tp", "sl", "confirmed")),
                         (1000.0, 1003.0, 997.0, anchor + burst.STEP))

    def test_gap_preserves_matured_samples_and_missing_anchor_can_refit(self):
        bars = [candle(i * burst.STEP) for i in range(507)]
        fitted = ((1.6, [], []), (-2.0, [], []))
        anchors = {}

        def train(samples, _minutes, stamp):
            anchors[stamp] = list(samples)
            return (fitted, 321) if stamp == 3 * burst.RETRAIN_STEP else (None, 0)

        with (patch.object(burst, "_train", side_effect=train),
              patch.object(burst, "MIN_SCORE_HISTORY", 0)):
            tracker = burst.Tracker()
            tracker.update(bars[:480], {})
            missing, warming = tracker.update(bars[481:501], {})
            recovered, status = tracker.update(bars[501:], {})
        missed_anchor = 4 * burst.RETRAIN_STEP
        self.assertIn(missed_anchor, anchors)
        self.assertTrue(anchors[missed_anchor])
        self.assertLess(max(row[0] for row in anchors[missed_anchor]), missed_anchor)
        self.assertEqual(missing, [])
        self.assertTrue(warming["ready"])
        self.assertIsNone(warming["long_score"])
        self.assertTrue(status["ready"])
        self.assertEqual(status["n"], 321)
        self.assertGreater(status["long_score"], burst.MIN_SCORE)
        self.assertTrue(recovered)

    def test_already_expanded_candle_emits_no_signal(self):
        bars = [candle(i * burst.STEP) for i in range(361)]
        stamp = bars[-1]["s"]
        bars[-1] = candle(stamp, high=1008.0)
        with patch.object(burst, "_train", return_value=(((1.6, [], []), (-2.0, [], [])), 400)):
            marks, status = burst.replay(bars, {}, first=stamp)
        self.assertEqual(marks, [])
        self.assertTrue(status["ready"])
        self.assertIsNone(status["long_score"])

    def test_rank_gate_compares_only_with_preceding_scores(self):
        tracker = burst.Tracker()
        tracker._scores.extend([.2] * (burst.MIN_SCORE_HISTORY - 1))
        self.assertFalse(tracker._passes_gate(.9, .1))
        self.assertFalse(tracker._passes_gate(.19, .05))
        self.assertFalse(tracker._passes_gate(.25, .23))
        self.assertTrue(tracker._passes_gate(.26, .12))


if __name__ == "__main__":
    unittest.main()
