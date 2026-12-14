import unittest
from types import SimpleNamespace
import app


def pat(i, s, side=1):
    return dict(id=f'gartley-{side}-{i}', type='gartley', name='가틀리', side=side, confirmed_s=s, score=.634, samples=120,
                fit=.81, outcome='pending', points=[dict(label=k, s=s - 60000 * (5 - j), price=1480 + j) for j, k in enumerate('XABCD')])


class HarmonicAlertTest(unittest.TestCase):
    def test_pick_skips_existing_and_stale(self):
        exp = 1_800_000_000_000
        fresh, seen = app.harmonic_alert_pick([pat(1, exp - 600000)], None, exp)
        self.assertEqual(fresh, [])
        pats = [pat(1, exp - 600000), pat(2, exp), pat(3, exp - 300000)]
        fresh, seen = app.harmonic_alert_pick(pats, seen, exp)
        self.assertEqual([x['id'] for x in fresh], ['gartley-1-2'])      # old replayed id 3 is not sent
        fresh, seen = app.harmonic_alert_pick(pats, seen, exp)
        self.assertEqual(fresh, [])

    def test_early_text_and_key(self):
        e = SimpleNamespace(symbol='ETHUSDT')
        rows = [dict(s=1_800_000_000_000 + i * 60000, h=1502., l=1500., c=1501.) for i in range(30)]
        f = dict(name='가틀리', side=1, fit=.8, prz=[1499., 1501.5], touched=True, points=pat(1, rows[-1]['s'])['points'][:4])
        msg = app.harmonic_early_text(e, f, rows, 1)
        for line in ('가틀리 패턴 · 상승 반전 · D 구역 도달', 'D 확정 전 (빠른 알림)', 'D 구역 1,499.00 ~ 1,501.50',
                     '📍 진입가 1,501.00', '🎯 목표가 1,503.00', '🛑 손절가 1,499.00'):
            self.assertIn(line, msg)
        live = app.harmonic_early_text(e, f, rows, 1, 1500.5, 1_800_000_000_000)
        self.assertIn('📍 진입가 1,500.50', live); self.assertIn('🛑 손절가 1,498.50', live)
        self.assertEqual([app.harmonic_live_touch(f, x) for x in (1502., 1501.5, 1499., 1498.9, None)], [False, True, True, False, False])
        done = pat(1, rows[-1]['s'])          # the confirmed pattern on the same X-A-B-C is the same trade
        self.assertEqual(app.harmonic_early_key(1, f['points']), app.harmonic_early_key(1, done['points']))

    def test_text(self):
        e = SimpleNamespace(symbol='ETHUSDT')
        msg = app.harmonic_alert_text(e, pat(2, 1_800_000_000_000, -1), dict(horizon=12, validation=dict(model_brier=.231, baseline_brier=.244)))
        self.assertTrue(msg.startswith('🔴 SHORT (숏) · ETHUSDT · 1분\n가틀리 패턴 · 하락 반전\n'))
        self.assertIn('1년 반전 비율 약 63%', msg)
        self.assertNotIn('진입가', msg)                      # no entry or ATR on the pattern: no price lines
        priced = app.harmonic_alert_text(e, dict(pat(2, 1_800_000_000_000, -1), entry=1484., atr=2.), {})
        for line in ('📍 진입가 1,484.00', '🎯 목표가 1,482.00', '🛑 손절가 1,486.00', '최대 12봉 보유'):
            self.assertIn(line, priced)
        sent = app.telegram_payload('fixture', app.RESEARCH_ALERT_PREFIX['harmonic'] + priced)
        self.assertEqual(sent['text'].split('\n')[:2], ['<b>🔴 SHORT (숏) · ETHUSDT · 1분</b>', '🦋 AI 하모닉'])
        self.assertIn('목표가  <code>1482.00</code> · +', sent['text'])
        self.assertIn('D 1,484.00', msg)
        self.assertNotIn('학습 점수', msg)
        self.assertTrue((app.RESEARCH_ALERT_PREFIX['harmonic'] + msg).startswith('AI 하모닉 | 연구 후보 | '))


    def test_same_points_on_two_timeframes_share_a_key(self):
        a = pat(1, 1_800_000_000_000)
        b = dict(a, id='other-tf', confirmed_s=a['confirmed_s'] + 120000)
        self.assertEqual(app.harmonic_alert_key(a), app.harmonic_alert_key(b))
        c = dict(a, points=[dict(x) for x in a['points']])
        c['points'][0]['price'] += 1
        self.assertNotEqual(app.harmonic_alert_key(a), app.harmonic_alert_key(c))


if __name__ == '__main__':
    unittest.main()
