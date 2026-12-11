import random
import unittest

import harmonic_detector as detector


STEP = 60_000


def make_bars(prices):
    return [dict(s=index * STEP, o=price, h=price + .02, l=price - .02, c=price, v=500 + index % 19)
            for index, price in enumerate(prices)]


def gartley_bars():
    prices = [106 + distance / 50 for distance in range(20)]
    anchors = [prices[-1], 100., 110., 103.82, 108.10, 102.14, 107.]
    for left, right in zip(anchors, anchors[1:]):
        prices.extend(left + (right - left) * part / 6 for part in range(1, 7))
    return make_bars(prices), 19 + 5 * 6


def market_fixture():
    rng = random.Random(250)
    prices = [100.]
    for _ in range(4700):
        change = rng.gauss(0., .30) + (100. - prices[-1]) * .035
        prices.append(prices[-1] + change)
    return make_bars(prices)


class HarmonicDetectorTests(unittest.TestCase):
    def test_harmonic_families_match_both_directions(self):
        patterns = {
            'gartley': (100., 110., 103.82, 108.10, 102.14),
            'bat': (100., 110., 105., 108., 101.14),
            'butterfly': (100., 110., 102.14, 108., 97.30),
            'crab': (100., 110., 104., 109.10, 93.82),
        }
        for family, prices in patterns.items():
            for side in (-1, 1):
                with self.subTest(family=family, side=side):
                    values = prices if side == 1 else tuple(215 - price for price in prices)
                    pivots = [detector.Pivot(index * STEP * 4, price, -side * (-1) ** index)
                              for index, price in enumerate(values)]
                    last = values[-1] + .6 * side
                    bar = detector.Candle(18 * STEP, last, last + .2, last - .2, last, 12.)
                    shape = detector._geometry(pivots, bar, 1., last, 10., STEP)
                    self.assertEqual((shape.side, shape.family[0]), (side, family))

    def test_d_pivot_waits_for_confirmation_and_every_match_is_drawn_with_the_historical_rate(self):
        rows, d_index = gartley_bars()
        before = detector.build(rows[:d_index + 2], 1)
        confirmed = detector.build(rows[:d_index + 3], 1)
        self.assertEqual(before['candidates'], 0)
        self.assertEqual(before['patterns'], [])
        self.assertEqual(confirmed['candidates'], 1)
        self.assertEqual(confirmed['status'], 'ready')
        self.assertEqual(confirmed['scored'], 0)
        self.assertEqual(len(confirmed['patterns']), 1)
        self.assertEqual(confirmed['patterns'][0]['score'], detector.HISTORICAL_RATE)
        self.assertIsNone(confirmed['patterns'][0]['samples'])

    def test_classifier_changes_its_scores_based_on_labels(self):
        model = detector.OnlineClassifier()
        bull_features = (1.,) * 10
        bear_features = (1.,) + (-1.,) * 9
        self.assertEqual(model.estimate(bull_features), .5)
        for _ in range(30):
            model.learn(bull_features, 1)
            model.learn(bear_features, 0)
        self.assertTrue(model.ready)
        self.assertGreater(model.estimate(bull_features), .75)
        self.assertLess(model.estimate(bear_features), .25)

    def test_outcomes_use_first_touch_and_ambiguous_bars_do_not_train(self):
        shape = detector.Geometry((), 1, (1.,) * 10, .8, ('gartley', '가틀리'))
        model, validation = detector.OnlineClassifier(), []
        both = detector.Evaluation(STEP, 100., 1., shape, .7, .5, True, True, None)
        detector._update_outcome(both, detector.Candle(STEP, 100., 102., 98., 100., 1.))
        detector._close_out(both, model, validation)
        self.assertEqual((both.outcome, model.samples, validation), ('ambiguous', 0, []))
        first = detector.Evaluation(2 * STEP, 100., 1., shape, .7, .5, True, True, None)
        detector._update_outcome(first, detector.Candle(STEP, 100., 101.2, 99.8, 101., 1.))
        detector._update_outcome(first, detector.Candle(2 * STEP, 101., 101.2, 98.9, 99., 1.))
        detector._close_out(first, model, validation)
        self.assertEqual((first.outcome, model.samples), ('reversed', 1))
        self.assertAlmostEqual(validation[0][0], .09)
        self.assertAlmostEqual(validation[0][1], .25)

    def test_missing_candle_does_not_confirm_pattern_or_train_on_gap(self):
        rows, d_index = gartley_bars()
        expected = rows[d_index + 2]['s']
        missing = detector.build(rows[:d_index + 2], 1, expected=expected)
        self.assertEqual((missing['status'], missing['candidates']), ('gap', 0))
        broken = detector.build(rows[:d_index + 1] + rows[d_index + 2:], 1)
        self.assertEqual((broken['candidates'], broken['samples']), (0, 0))

    def test_prequential_scores_are_unchanged_by_future_candles(self):
        rows = market_fixture()
        earlier = detector.build(rows[:4100], 1)
        later = detector.build(rows, 1)
        self.assertEqual(later['status'], 'ready')
        self.assertGreater(later['validation']['count'], 0)
        self.assertGreater(len(earlier['patterns']), 0)
        prefix = {item['id']: item for item in earlier['patterns']}
        shared = [item for item in later['patterns'] if item['id'] in prefix]
        self.assertTrue(shared)
        for item in shared:
            self.assertEqual((item['score'], item['samples'], item['confirmed_s'], item['points']),
                             (prefix[item['id']]['score'], prefix[item['id']]['samples'],
                              prefix[item['id']]['confirmed_s'], prefix[item['id']]['points']))
        guard = detector.build(rows, 1, expected=rows[4099]['s'])
        self.assertEqual(guard, earlier)
        later['patterns'][0]['points'][0]['price'] = -500.
        self.assertNotEqual(detector.build(rows, 1)['patterns'][0]['points'][0]['price'], -500.)


class HarmonicFormingTests(unittest.TestCase):
    def forming(self, anchors, tail):
        prices = [anchors[0] + .3 + distance / 50 for distance in range(20)]
        for left, right in zip([prices[-1]] + anchors, anchors):
            prices.extend(left + (right - left) * part / 6 for part in range(1, 7))
        prices.extend(tail)
        detector._report.cache_clear()
        return detector.build(make_bars(prices), 1)['forming']

    def test_gartley_shows_a_d_zone_before_d_forms(self):
        # X 100, A 110, B 103.82, C 108.10, then price falls a little: D (about 102.14) is still ahead.
        items = self.forming([100., 110., 103.82, 108.10], [107.6, 107.2, 106.8, 106.4, 106., 105.6, 105.2, 104.8])
        bullish = [item for item in items if item['side'] == 1]
        self.assertTrue(bullish)
        item = bullish[0]
        self.assertEqual([point['label'] for point in item['points']], ['X', 'A', 'B', 'C'])
        low, high = item['prz']
        self.assertLess(low, high)
        self.assertLessEqual(high, 103.82 + 1e-9)
        self.assertFalse(item['touched'])

    def test_new_c_extreme_drops_the_forming_pattern(self):
        items = self.forming([100., 110., 103.82, 108.10], [108.0, 108.4, 108.8, 109.2, 109.0, 108.6])
        self.assertFalse([item for item in items if item['side'] == 1 and item['points'][3]['price'] == 108.10 + .02])

    def test_report_without_candles_has_no_forming(self):
        detector._report.cache_clear()
        self.assertEqual(detector.build([], 1)['forming'], [])


class HarmonicFormingWaitTests(unittest.TestCase):
    def test_d_wait_counts_bars_after_the_newest_extreme(self):
        prices = [100.3 + distance / 50 for distance in range(20)]
        for left, right in zip([prices[-1], 100., 110., 103.82], [100., 110., 103.82, 108.10]):
            prices.extend(left + (right - left) * part / 6 for part in range(1, 7))
        prices.extend([107., 105.5, 104., 103.2, 102.6, 102.9])
        detector._report.cache_clear()
        items = [item for item in detector.build(make_bars(prices), 1)['forming'] if item['side'] == 1]
        self.assertTrue(items)
        item = items[0]
        self.assertAlmostEqual(item['d_price'], 102.6 - .02)
        self.assertEqual(item['d_wait'], item['radius'] - 1)

    def test_forming_pattern_is_hidden_once_its_d_is_drawn(self):
        prices = [100.3 + distance / 50 for distance in range(20)]
        for left, right in zip([prices[-1], 100., 110., 103.82], [100., 110., 103.82, 108.10]):
            prices.extend(left + (right - left) * part / 6 for part in range(1, 7))
        prices.extend([107., 105.5, 104., 103.2, 102.6, 102.9, 103.1])
        detector._report.cache_clear()
        report = detector.build(make_bars(prices), 1)
        drawn = {(p['side'], p['points'][-1]['s']) for p in report['patterns']}
        self.assertTrue(drawn)
        self.assertFalse([item for item in report['forming'] if (item['side'], item['d_s']) in drawn])
