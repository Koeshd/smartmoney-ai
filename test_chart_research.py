import unittest

from chart_research import STEP, confluence, replay, trend_cloud


def bar(index, close=100, high=101, low=99):
    return dict(s=index * STEP, o=100, h=high, l=low, c=close, v=1)


def flow(long=0, short=0, buy=2, sell=1, status='ok', oi=None):
    return dict(status=status, liq_long=long, liq_short=short, buy=buy, sell=sell, oi=oi)


class ChartResearchTests(unittest.TestCase):
    def setUp(self):
        self.base = [bar(i) for i in range(20)]

    def test_trend_cloud_requires_agreement_and_keeps_only_contemporaneous_bars(self):
        for side in (1,-1):
            with self.subTest(side=side):
                rows=[bar(i,300+side*i,301+side*i,299+side*i) for i in range(60)]
                stamp=rows[-1]['s']
                result=trend_cloud(rows,STEP,expected=stamp,decision=dict(models=dict(price=side,structure=side,flow=None)))
                self.assertEqual((result['side'],result['confirmed'],result['asof']),(side,2,stamp+STEP))
                earlier=trend_cloud(rows[:55],STEP)['points']
                self.assertEqual(result['points'][:len(earlier)],earlier)
                opposed=trend_cloud(rows,STEP,expected=stamp,decision=dict(models=dict(price=side,combined=-side)))
                self.assertEqual((opposed['side'],opposed['structure']),(0,side))
                stale=trend_cloud(rows,STEP,expected=stamp+STEP,decision=dict(models=dict(price=side)))
                self.assertEqual(stale['side'],0)

    def test_trend_cloud_restarts_after_missing_candles(self):
        rows=[bar(i,300+i,301+i,299+i) for i in range(65) if i!=55]
        result=trend_cloud(rows,STEP,expected=64*STEP,decision=dict(models=dict(price=1)))
        self.assertEqual(result['points'][-1][0],54*STEP)
        self.assertEqual(result['side'],0)
        self.assertEqual(result['reason'],'연속 확정봉 9/52')

    def test_retest_uses_confirmed_flow_and_excludes_the_open_bar(self):
        rows = self.base + [bar(20, 102, 103), bar(21, 102, 103, 101)]
        observed = {21 * STEP: flow()}
        self.assertEqual(replay(rows, observed, 0, 21 * STEP), [])
        marks = replay(rows, observed, 0, 22 * STEP)
        self.assertEqual([(m['s'], m['side'], m['result'], m['flow']) for m in marks],
                         [(21 * STEP, 1, 'retest', True)])
        self.assertIsNone(replay(rows, {}, 0, 22 * STEP)[0]['flow'])

    def test_short_breakout_failure_and_gap(self):
        rows = self.base + [bar(20, 98, 101, 97), bar(21)]
        mark, = replay(rows, {}, 0, 22 * STEP)
        self.assertEqual((mark['side'], mark['result']), (-1, 'failed'))
        self.assertEqual(replay(rows[:-1] + [bar(22)], {}, 0, 23 * STEP), [])

    def test_absorption_requires_verified_liquidations_and_reclaim(self):
        rows = self.base + [bar(20, 98, 101, 96), bar(21, 100, 101, 97)]
        observed = {i * STEP: flow() for i in range(22)}
        observed[20 * STEP] = flow(long=90_000)
        marks = replay(rows, observed, 0, 22 * STEP)
        absorb, = [m for m in marks if m['kind'] == 'absorption']
        self.assertEqual((absorb['s'], absorb['side'], absorb['flow']), (21 * STEP, 1, True))
        observed[3 * STEP] = flow(status='session_partial')
        self.assertFalse(any(m['kind'] == 'absorption' for m in replay(rows, observed, 0, 22 * STEP)))

    def test_confluence_requires_observed_oi_and_directional_cvd(self):
        for side in (-1, 1):
            with self.subTest(side=side):
                rows = [bar(i, 100 + side * i / 2, 101 + side * i / 2, 99 + side * i / 2)
                        for i in range(15)]
                flows = {i * STEP: flow(buy=2 + side, sell=2 - side, oi=100 + i)
                         for i in range(15)}
                full = confluence(rows, flows, set(), 0, 15 * STEP)
                self.assertEqual([m['side'] for m in full['signals']], [side])
                self.assertEqual(full['confluence']['regime'], side)
                self.assertEqual(confluence(rows, {}, set(), 0, 15 * STEP)['signals'], [])
                for row in flows.values():
                    row['oi'] = 100
                self.assertEqual(confluence(rows, flows, set(), 0, 15 * STEP)['signals'], [])

    def test_anchor_starts_on_failure_and_does_not_bridge_missing_candles(self):
        rows = [bar(i) for i in range(14)]
        rows.append(bar(15))
        output = confluence(rows, {}, {10 * STEP}, 0, 16 * STEP)
        self.assertEqual(output['vwap'][-1]['anchor'], 10 * STEP)
        self.assertEqual(output['vwap'][-1]['s'], 13 * STEP)
        self.assertEqual(output['confluence'], {})
        self.assertEqual(output['signals'], [])
