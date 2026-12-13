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
        for line in ('자리까지 0.10%', '📍 지정가 100.00', '🛑 손절가 98.80', '🎯 목표가 102.40', '⚠️ Swing 추세와 반대 방향'):
            self.assertIn(line, text)
        sent = app.telegram_payload('fixture', app.RESEARCH_ALERT_PREFIX['smc'] + text)
        self.assertEqual(sent['text'].split('\n')[:2], ['<b>🟢 LONG (롱) · BTCUSDT · 15분</b>', '🧱 SMC 구역 근접'])
        book = dict(bid=1234.4, ask=10., bid_x=2.5, ask_x=.2)
        walled = app.smc_alert_text(e, dict(bias=1, high=100., low=99.), 100.1, state, 15, 1_800_000_000_000, book)
        self.assertIn('구역 안 매수 잔량 1,234 BTC · 호가창 평균의 2.5배 · 벽 있음', walled)
        thin = app.smc_alert_text(e, dict(bias=-1, high=111., low=110.), 109.9, state, 15, 1_800_000_000_000, book)
        self.assertIn('구역 안 매도 잔량 10 BTC · 호가창 평균의 0.2배 · 벽 없음', thin)
        inside = app.smc_alert_text(e, dict(bias=-1, high=111., low=110.), 110.4, state, 5, 1_800_000_000_000)
        self.assertIn('자리 안에 들어옴', inside)
        self.assertIn('🎯 목표가 107.60', inside)

    def test_every_important_place_can_alert(self):
        gap = dict(bias=1, high=100., low=99., s=5 * M, kind='fvg', name='FVG')
        self.assertEqual(app.smc_alert_pick([gap], 100.1, set(), 1), [])             # small timeframes skip gaps
        self.assertEqual(app.smc_alert_pick([gap], 100.1, set(), 15), [gap])
        level = dict(bias=-1, high=110., low=110., s=0, kind='level', name='약한 고점', weak=True)
        old = 15 * M * 20
        self.assertEqual(app.smc_alert_pick([level], 109.9, set(), 15, 15 * M * 3), [])   # the high was only just made
        self.assertEqual(app.smc_alert_pick([level], 109.9, set(), 15, old), [level])
        self.assertEqual(app.smc_alert_pick([level], 112., set(), 15, old), [])           # far through it already
        e = SimpleNamespace(symbol='BTCUSDT')
        state = dict(atr=2., trend=dict(swing=1, internal=1), trail=dict(top=110., bottom=90.))
        text = app.smc_alert_text(e, level, 109.9, state, 15, 0)
        self.assertIn('약한 고점 · 뚫리기 쉬운 자리', text)
        self.assertNotIn('📍', text)
        text = app.smc_alert_text(e, gap, 100.1, state, 15, 0)
        self.assertIn('FVG ▲', text)
        self.assertIn('📍 지정가 100.00', text)

    def test_zones_lists_all_kinds(self):
        state = dict(blocks=dict(swing=[dict(bias=1, high=2., low=1., s=1)], internal=[dict(bias=-1, high=9., low=8., s=2)]),
                     gaps=[dict(bias=1, near=5., far=4., mid=4.5, s=3, half=False)],
                     equals=[dict(kind='EQH', side=-1, price=10., s=4, from_s=1, from_price=10.)],
                     trail=dict(top=12., bottom=.5, top_s=5, bottom_s=6), trend=dict(swing=1, internal=1))
        names = [z['name'] for z in smc_lux.zones(state)]
        self.assertEqual(names, ['Swing OB', 'Internal OB', 'FVG', 'EQH', '약한 고점', '강한 저점'])

    def test_alert_without_prices_gets_the_same_heading(self):
        e = SimpleNamespace(symbol='BTCUSDT')
        state = dict(atr=2., trend=dict(swing=-1, internal=1), trail=dict(top=120., bottom=90.))
        weak = dict(bias=1, high=90., low=90., s=0, kind='level', name='약한 저점', weak=True)
        sent = app.telegram_payload('fixture', app.RESEARCH_ALERT_PREFIX['smc'] + app.smc_alert_text(e, weak, 90.1, state, 1, 0))
        self.assertEqual(sent['text'].split('\n')[:3], ['<b>🟢 LONG (롱) · BTCUSDT · 1분</b>', '🧱 SMC 구역 근접', '약한 저점 · 뚫리기 쉬운 자리'])
        self.assertEqual(sent['parse_mode'], 'HTML')
        self.assertNotIn('reply_markup', sent)
        self.assertNotIn('연구 후보', sent['text'])
        plain = app.telegram_payload('fixture', 'a <b> plain note')
        self.assertEqual((plain['text'], 'parse_mode' in plain), ('a <b> plain note', False))


if __name__ == '__main__':
    unittest.main()


class PineParityTest(unittest.TestCase):
    def series(self, n, seed=3):
        import random
        rnd = random.Random(seed); rows = []; p = 100.
        for i in range(n):
            o = p; p *= 1 + rnd.gauss(0, .004)
            rows.append(dict(s=i * 60_000, o=o, h=max(o, p) * 1.001, l=min(o, p) * .999, c=p, v=1))
        return rows

    def test_atr_is_na_until_200_bars(self):
        state = smc_lux.analyze(self.series(150))
        self.assertFalse(state['atr_ready'])
        self.assertEqual(state['signals'], [])          # stops need ta.atr
        self.assertEqual(state['equals'], [])           # EQ comparison with na is false
        self.assertTrue(smc_lux.analyze(self.series(400))['atr_ready'])

    def test_first_swing_reads_hl_or_lh(self):
        swings = smc_lux.analyze(self.series(3000))['swings']
        first_low = next(x for x in swings if x['side'] == smc_lux.BULL)
        first_high = next(x for x in swings if x['side'] == smc_lux.BEAR)
        self.assertEqual((first_low['tag'], first_high['tag']), ('HL', 'LH'))
        self.assertTrue({x['tag'] for x in swings} <= {'HH', 'HL', 'LH', 'LL'})

    def test_htf_bias(self):
        up = [dict(s=i, o=0, h=5 if i == 10 else 1, l=-1, c=0, v=1) for i in range(30)]
        self.assertEqual(smc_lux.htf_bias(up), 0)        # no close above the pivot high yet
        up += [dict(s=30, o=0, h=7, l=-1, c=6, v=1)]
        self.assertEqual(smc_lux.htf_bias(up), smc_lux.BULL)

    def test_period_levels(self):
        hour = 3_600_000; day = 24 * hour
        start = 1_798_675_200_000                        # 2027-01-01 00:00 UTC, a Friday
        rows = [dict(s=start + k * hour, o=1, h=10 + k, l=5 - k / 100, c=1, v=1) for k in range(48)]
        levels = smc_lux.period_levels(rows, start + day + 5 * hour)
        self.assertEqual(levels['day']['high'], 33)
        self.assertEqual(levels['day']['low'], 5 - 23 / 100)
        self.assertNotIn('week', levels)                 # the previous week is not stored

    def test_scoreboard_and_build_fields(self):
        rows = self.series(5000)
        report = smc_lux.build(rows, 1, htf={15: rows[::15], 60: rows[::60]}, hourly=[])
        guide = report['guide']
        stats = guide['stats']
        self.assertEqual(stats['count'], stats['win'] + stats['loss'])
        self.assertEqual(set(guide['htf']), {'15', '60'})
        if guide['checklist']:
            self.assertEqual(len(guide['checklist']['items']), 5)
        zones = report['zones']
        self.assertLess(zones['discount'][0], zones['eq'][0])
        self.assertLess(zones['eq'][1], zones['premium'][1])
        self.assertEqual(len(report['colours']), smc_lux.COLOURED_BARS)
