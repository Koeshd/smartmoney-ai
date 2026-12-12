import unittest
from types import SimpleNamespace

import app
import smc_lux

M = 60_000


def bars(prices, start=0):
    """Candles from a list of (high, low, close); each opens at the previous close."""
    rows, last = [], prices[0][2]
    for i, (h, l, c) in enumerate(prices):
        rows.append(dict(s=start + i * M, o=last, h=h, l=l, c=c, v=1.))
        last = c
    return rows


def wave(n=700):
    """A rising zig-zag: clear swings so that pivots, BOS and order blocks all appear."""
    out, price = [], 100.
    for i in range(n):
        step = 1.0 if (i // 70) % 2 == 0 else -0.6
        price += step
        out.append((price + .4, price - .4, price))
    return out


class SmcLuxTests(unittest.TestCase):
    def test_structure_blocks_and_report(self):
        rows = bars(wave())
        state = smc_lux.analyze(rows)
        self.assertEqual(state['trend']['swing'], 1)
        self.assertTrue(any(e['kind'] == 'BOS' and not e['internal'] for e in state['events']))
        self.assertTrue(state['blocks']['swing'])
        for block in state['blocks']['swing']:
            self.assertEqual(block['bias'], 1)
            self.assertLess(block['high'], state['close'])            # an unbroken bullish block sits under price
        report = smc_lux.build(rows, 1, expected=rows[-1]['s'])
        self.assertEqual(report['status'], 'ready')
        self.assertTrue(report['low']['strong'])                      # rising swing trend: the low is the strong side
        self.assertEqual(smc_lux.build(rows, 1, expected=rows[-1]['s'] + M)['status'], 'gap')
        self.assertEqual(smc_lux.build(rows[:20], 1)['status'], 'warming')

    def test_no_lookahead(self):
        rows = bars(wave())
        full = smc_lux.analyze(rows)
        cut = smc_lux.analyze(rows[:500])
        stamp = rows[499]['s']
        self.assertEqual([e for e in full['events'] if e['s'] <= stamp], cut['events'])
        self.assertEqual([x for x in full['signals'] if x['s'] <= stamp], cut['signals'])

    def test_fvg_is_cut_then_removed_when_filled(self):
        flat = [(100.2, 99.8, 100.)] * 60
        jump = [(100.3, 99.9, 100.2), (103.2, 100.2, 103.), (104., 102.5, 103.8)]      # gap 100.3 .. 102.5
        gaps = smc_lux.analyze(bars(flat + jump))['gaps']
        self.assertEqual([(g['bias'], g['far'], g['near']) for g in gaps], [(1, 100.3, 102.5)])
        half = smc_lux.analyze(bars(flat + jump + [(104., 101.2, 103.)]))['gaps']
        self.assertEqual((half[0]['near'], half[0]['half']), (101.2, True))
        self.assertEqual(smc_lux.analyze(bars(flat + jump + [(104., 100.1, 103.)]))['gaps'], [])

    def test_alert_fires_once_when_price_comes_near(self):
        block = dict(bias=1, high=100., low=99., s=5 * M, kind='swing')
        seen = set()
        self.assertEqual(app.smc_alert_pick([block], 100.5, seen, 15), [])            # 0.5% away
        self.assertEqual(app.smc_alert_pick([block], 100.1, seen, 15), [block])       # 0.1% away
        self.assertEqual(app.smc_alert_pick([block], 99.5, seen, 15), [])             # already told
        self.assertEqual(app.smc_alert_pick([block], 100.1, seen, 60), [block])       # another timeframe is its own zone
        short = dict(bias=-1, high=111., low=110., s=6 * M, kind='swing')
        self.assertEqual(app.smc_alert_pick([short], 109.9, set(), 15), [short])
        self.assertEqual(app.smc_alert_pick([short], 109., set(), 15), [])

    def test_alert_text_shows_the_position(self):
        e = SimpleNamespace(symbol='BTCUSDT')
        state = dict(atr=2., trend=dict(swing=-1, internal=1), trail=dict(top=120., bottom=90.))
        text = app.smc_alert_text(e, dict(bias=1, high=100., low=99.), 100.1, state, 15, 1_800_000_000_000)
        self.assertTrue(text.startswith('🟢 LONG (롱) · BTCUSDT · 15분\nSwing OB ▲'))
        for line in ('구역까지 0.10%', '📍 지정가 100.00', '🛑 손절가 98.80', '🎯 목표가 120.00', '⚠️ Swing 추세와 반대 방향'):
            self.assertIn(line, text)
        sent = app.telegram_payload('fixture', app.RESEARCH_ALERT_PREFIX['smc'] + text)
        self.assertEqual(sent['text'].split('\n')[:2], ['<b>🟢 LONG (롱) · BTCUSDT · 15분</b>', '🧱 SMC 구역 근접'])
        book = dict(bid=1234.4, ask=10., bid_x=2.5, ask_x=.2)
        walled = app.smc_alert_text(e, dict(bias=1, high=100., low=99.), 100.1, state, 15, 1_800_000_000_000, book)
        self.assertIn('구역 안 매수 잔량 1,234 BTC · 호가창 평균의 2.5배 · 벽 있음', walled)
        thin = app.smc_alert_text(e, dict(bias=-1, high=111., low=110.), 109.9, state, 15, 1_800_000_000_000, book)
        self.assertIn('구역 안 매도 잔량 10 BTC · 호가창 평균의 0.2배 · 벽 없음', thin)
        inside = app.smc_alert_text(e, dict(bias=-1, high=111., low=110.), 110.4, state, 5, 1_800_000_000_000)
        self.assertIn('구역 안에 들어옴', inside)
        self.assertIn('🎯 목표가 90.00', inside)


if __name__ == '__main__':
    unittest.main()
