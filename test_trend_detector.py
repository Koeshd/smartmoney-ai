from math import sin
import unittest

import trend_detector


def bars(count, tf=1, *, trend_follow=False):
    rows = []
    for index in range(count):
        close = 100 + 5 * sin(index * .25) + 2 * sin(index * .41)
        if trend_follow:
            close = 100 + 8 * sin(index * .085) + sin(index * .31)
        opening = rows[-1]['c'] if rows else close
        rows.append(dict(s=index * tf * 60_000, o=opening, h=max(opening, close) + .25,
                         l=min(opening, close) - .25, c=close, v=10 + index % 13))
    return rows


class TrendDetectorTests(unittest.TestCase):
    def test_trend_follow_signals_require_alignment_and_are_causal(self):
        rows = bars(420, trend_follow=True)
        report = trend_detector.build_follow(rows, 1)
        signals = report['signals']
        self.assertTrue(signals)
        self.assertEqual({signal['side'] for signal in signals}, {-1, 1})
        by_stamp = {row['s']: row for row in rows}
        for signal in signals:
            stamp = signal['s']
            prefix = trend_detector.build_follow(rows, 1, expected=stamp)
            self.assertEqual((prefix['trend'], prefix['model_side'], prefix['side']),
                             (signal['side'],) * 3)
            self.assertEqual(signal['price'], by_stamp[stamp]['l' if signal['side'] == 1 else 'h'])
        gap = trend_detector.build_follow(rows[:-1], 1, expected=rows[-1]['s'])
        self.assertEqual((gap['status'], gap['side']), ('gap', None))

    def test_model_has_three_normalized_scores_only_after_training(self):
        self.assertEqual(trend_detector.build([], 1)['status'], 'waiting')
        untrained = trend_detector.build(bars(30), 1)
        self.assertEqual(untrained['status'], 'warming')
        self.assertIsNone(untrained['scores'])
        result = trend_detector.build(bars(250, 3), 3)
        self.assertEqual((result['status'], result['horizon']), ('ready', 6))
        self.assertEqual(set(result['scores']), {'up', 'neutral', 'down'})
        self.assertAlmostEqual(sum(result['scores'].values()), 1.0)
        self.assertEqual(len(result['points']), trend_detector.CHART_POINTS)
        self.assertGreaterEqual(result['samples'], trend_detector.MIN_SAMPLES)

    def test_historical_scores_ignore_candles_after_their_origin(self):
        rows = bars(250)
        earlier = trend_detector.build(rows[:224], 1)
        full = trend_detector.build(rows, 1)
        point = next(p for p in full['points'] if p['s'] == earlier['s'])
        self.assertEqual((point['scores'], point['side']), (earlier['scores'], earlier['side']))
        guarded = trend_detector.build(rows, 1, expected=earlier['s'])
        self.assertEqual(guarded, earlier)

    def test_returned_values_do_not_mutate_cached_reports(self):
        rows = bars(250)
        first = trend_detector.build(rows, 1)
        changed = trend_detector.build(rows, 1)
        changed['scores']['up'] = 2
        changed['points'][-1]['scores']['up'] = 3
        self.assertEqual(trend_detector.build(rows, 1), first)

    def test_missing_and_forming_bars_cannot_supply_model_features_or_targets(self):
        history = bars(250)
        forming = dict(history[-1], forming=True)
        delayed = trend_detector.build(history[:-1] + [forming], 1, expected=forming['s'])
        self.assertEqual((delayed['status'], delayed['scores']), ('gap', None))

        after_gap = trend_detector.build(history[:112] + history[240:], 1)
        self.assertEqual((after_gap['status'], after_gap['scores']), ('warming', None))
        self.assertIn('연속 확정봉 부족', after_gap['reason'])
        self.assertEqual(after_gap['samples'], trend_detector.build(history[:112], 1)['samples'])
        recovered = trend_detector.build(history[:222] + history[232:], 1)
        self.assertEqual(recovered['status'], 'ready')

    def test_missing_label_classes_do_not_produce_a_direction_score(self):
        rows = [dict(s=i * 60_000, o=100, h=101, l=99, c=100, v=10) for i in range(180)]
        result = trend_detector.build(rows, 1)
        self.assertGreater(result['samples'], result['min_samples'])
        self.assertEqual((result['status'], result['scores']), ('warming', None))
        self.assertIn('일부 방향의 학습 표본 부족', result['reason'])
