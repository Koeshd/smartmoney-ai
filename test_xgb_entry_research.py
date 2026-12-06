import unittest

from xgb_entry_research import MINUTE, STEP, evaluate, simulate
from xgb_selection import DAY, HORIZON, TRAIN_DAYS, eligible_samples


class XgbEntryResearchTests(unittest.TestCase):
    def setUp(self):
        self.plan = dict(s=0, side=1, entry=100, sl=96, tp1=104, tp3=108)
        self.minutes = {
            i * MINUTE: dict(o=100, h=101, l=99.5, c=100)
            for i in range(3, 47)
        }
        self.end = 60 * MINUTE

    def candle(self, i, opened=100, high=101, low=99.5, close=100):
        self.minutes[i * MINUTE] = dict(o=opened, h=high, l=low, c=close)

    def test_signal_close_minute_cannot_be_used_to_enter_or_hit_a_target(self):
        self.candle(3, high=110)
        self.candle(5, high=109)
        result = simulate(self.plan, self.minutes, self.end)
        self.assertEqual((result.status, result.until, result.tp1_first), ('tp3', 5 * MINUTE, True))

    def test_stop_wins_when_a_minute_touches_both_levels_in_unknown_order(self):
        self.candle(4, high=110, low=95)
        result = simulate(self.plan, self.minutes, self.end)
        self.assertEqual((result.status, result.tp1_first), ('stop', False))
        self.assertAlmostEqual(result.pnl, -0.04)

    def test_limit_fill_cannot_claim_an_ambiguous_same_minute_target(self):
        self.candle(4, high=110, low=98, close=100)
        self.candle(5, low=95)
        result = simulate(self.plan, self.minutes, self.end, pullback=True)
        self.assertEqual((result.status, result.tp1_first), ('stop', False))
        self.assertAlmostEqual(result.pnl, -3 / 99)

    def test_pending_limit_expires_without_using_prices_after_its_lifetime(self):
        self.candle(10, low=98)
        result = simulate(self.plan, self.minutes, self.end, pullback=True)
        self.assertEqual((result.status, result.until, result.pnl), ('unfilled', 9 * MINUTE, None))

    def test_target_first_uses_confirmed_open_order_when_observable(self):
        self.candle(5, opened=104, high=105, low=94)
        result = simulate(self.plan, self.minutes, self.end)
        self.assertEqual((result.status, result.tp1_first), ('stop', True))

    def test_missing_minute_and_open_positions_are_not_reported_as_closed(self):
        del self.minutes[5 * MINUTE]
        result = evaluate([self.plan], self.minutes, 0, self.end)
        self.assertEqual((result['trades'], result['exclusions']['missing_minute']), (0, 1))
        early_end = simulate(self.plan, self.minutes, STEP + 2 * MINUTE)
        self.assertEqual((early_end.status, early_end.pnl), ('window_end', None))

    def test_daily_training_cannot_include_unfinished_or_outdated_labels(self):
        day = 50 * DAY
        first = day - TRAIN_DAYS * DAY
        last = day - HORIZON
        data = [(stamp, (0.0,) * 5, .001)
                for stamp in (first - MINUTE, first, last, last + MINUTE)]
        self.assertEqual(eligible_samples(data, day), data[1:3])


if __name__ == '__main__':
    unittest.main()
