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

    def test_text(self):
        e = SimpleNamespace(symbol='ETHUSDT')
        msg = app.harmonic_alert_text(e, pat(2, 1_800_000_000_000, -1), dict(horizon=12, validation=dict(model_brier=.231, baseline_brier=.244)))
        self.assertIn('🔴 하락 반전 · 가틀리 패턴', msg)
        self.assertIn('ETHUSDT · 1분', msg)
        self.assertIn('1년 검증 반전 비율 약 63% (AI 점수 없음)', msg)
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
