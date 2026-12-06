import unittest

from chart_research import STEP, replay


def bar(index, close=100, high=101, low=99):
    return dict(s=index * STEP, o=100, h=high, l=low, c=close)


def flow(long=0, short=0, buy=2, sell=1, status='ok'):
    return dict(status=status, liq_long=long, liq_short=short, buy=buy, sell=sell)


class ChartResearchTests(unittest.TestCase):
    def setUp(self):
        self.base = [bar(i) for i in range(20)]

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
