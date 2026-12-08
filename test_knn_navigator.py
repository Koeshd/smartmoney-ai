import unittest

import knn_navigator as knn


STEP = 60_000


def ascending_bars(count, start=knn.DAY_MS - 50 * STEP, increment=1):
    """Synthetic candle fixture with a known slope."""
    result = []
    for index in range(count):
        close = 1000 + increment * index
        result.append(dict(s=start + STEP * index, o=close, h=close + 1,
                           l=close - 1, c=close, v=8 + index % 3))
    return result


class TestKnnNavigator(unittest.TestCase):
    def test_settings_defaults_ranges_and_rejection(self):
        defaults = knn.parse_settings({})
        self.assertEqual(defaults, knn.Settings('hl2', 'price_action', 5, 5, 3, 50))
        upper = knn.parse_settings({'price': 'hma', 'target': 'vwap', 'price_period': '200',
                                    'target_period': '200', 'neighbors': '200', 'smoothing': '500'})
        self.assertEqual(upper, knn.Settings('hma', 'vwap', 200, 200, 200, 500))
        self.assertIsInstance(hash(upper), int)
        for options in ({'price': 'volatility'}, {'target': 'hl2'}, {'neighbors': '201'},
                        {'smoothing': '2.5'}, {'price_period': True}, {'window': '1000'}, {'price': []}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                knn.parse_settings(options)

    def test_nearest_mean_uses_prior_values_only(self):
        values = [11, 17, 10, 15, 1000]
        results = knn._neighbor_means(values, [13, 13, 13, 16, 12], 2)
        self.assertEqual(results, [None, None, 14, 14, 10.5])

    def test_known_ramp_and_symmetric_background(self):
        settings = knn.Settings(price_period=2, target_period=2, neighbors=2, smoothing=2)
        for increment, side in ((1, 1), (-1, -1), (0, 0)):
            with self.subTest(increment=increment):
                rows = ascending_bars(100, increment=increment)
                report = knn.build(rows, 1, settings, expected=rows[-1]['s'])
                self.assertEqual(report['status'], 'ready')
                self.assertEqual(report['direction'], side)
                self.assertEqual(report['points'][-1]['side'], side)
                self.assertAlmostEqual(report['points'][-1]['fast'], rows[-1]['c'] - increment * 10 / 3)
                self.assertAlmostEqual(report['points'][-1]['slow'], rows[-1]['c'] - increment * 3)

    def test_price_and_target_methods_and_fixed_atr_window(self):
        rows = ascending_bars(160)
        for price, target in (('hl2', 'price_action'), ('sma', 'sma'), ('ema', 'ema'),
                              ('wma', 'wma'), ('hma', 'hma'), ('vwap', 'vwap')):
            with self.subTest(price=price, target=target):
                settings = knn.Settings(price=price, target=target, smoothing=10)
                self.assertEqual(knn.build(rows, 1, settings)['status'], 'ready')
        first = knn.build(rows, 1, knn.Settings(target='volatility', target_period=2))
        second = knn.build(rows, 1, knn.Settings(target='volatility', target_period=200))
        self.assertEqual(first['points'], second['points'])

    def test_daily_vwap_uses_shifted_close_and_current_volume(self):
        times = range(knn.DAY_MS - 2 * STEP, knn.DAY_MS + 2 * STEP, STEP)
        candles = [knn.Candle(stamp, close+1, close-1, close, volume)
                   for stamp, close, volume in zip(times, (10, 20, 30, 40), (1, 9, 20, 30))]
        self.assertEqual(knn._daily_vwap(candles, 2), [None, None, 10, 16])

    def test_prefix_is_causal_and_live_or_future_candles_are_excluded(self):
        rows = ascending_bars(150)
        settings = knn.Settings()
        earlier = knn.build(rows[:100], 1, settings)
        full = knn.build(rows, 1, settings)
        self.assertEqual(earlier['points'], full['points'][:100])
        allowed = rows[99]['s']
        self.assertEqual(knn.build(rows, 1, settings, expected=allowed), earlier)
        missing = knn.build(rows[:100] + [dict(rows[100], forming=True)], 1,
                            settings, expected=rows[100]['s'])
        self.assertEqual((missing['status'], missing['s'], missing['direction']), ('gap', allowed, None))

    def test_gap_resets_the_lines_and_response_is_bounded(self):
        rows = ascending_bars(1800)
        settings = knn.Settings(price='hma', price_period=200, target_period=200,
                                neighbors=200, smoothing=500)
        limited = knn.build(rows, 1, settings)
        self.assertEqual(limited['status'], 'ready')
        self.assertEqual(len(limited['points']), knn.PLOT_LIMIT)
        with_gap = knn.build(rows[:100] + rows[101:102], 1, knn.Settings())
        self.assertEqual(with_gap['status'], 'warming')
        self.assertIsNone(with_gap['points'][-1]['fast'])
        self.assertIsNone(with_gap['points'][-1]['slow'])


if __name__ == '__main__':
    unittest.main()
