import unittest

from external_ensemble import HOUR, MINUTE, STEP, decide, kraken_flow, observation


class ExternalConsensusTests(unittest.TestCase):
    def test_exact_closed_intervals_and_taker_flow(self):
        stamp = 10 * STEP
        row = [stamp, '100', '101', '99', '101', '10', stamp + STEP - 1, '0', 8, '7']
        previous = list(row)
        previous[0], previous[6] = stamp - STEP, stamp - 1
        self.assertAlmostEqual(observation('binance', [previous, row], stamp), 40)
        self.assertIsNone(observation('binance', [row], stamp))
        row[9] = '11'
        self.assertIsNone(observation('binance', [previous, row], stamp))
        unclosed = [str(stamp), '100', '101', '99', '101', '1', '1', '1', '0']
        self.assertIsNone(observation('okx', {'code': '0', 'data': [unclosed]}, stamp))

    def test_signed_evidence_required_and_risks_can_veto(self):
        local = {'side': 1, 'oi': .01, 'cvd': 5}
        data = {'coinbase': 12, 'okx': .08}
        self.assertEqual(decide(HOUR, local, data)['side'], 1)
        self.assertEqual(decide(HOUR, local, data, funding=.001)['side'], 0)
        self.assertEqual(decide(HOUR, local, dict(data, kraken=-.08))['side'], 0)
        self.assertEqual(decide(HOUR, local, {'okx': .08, 'kraken': .12})['side'], 0)
        self.assertEqual(decide(12 * HOUR, local, data)['side'], 0)
        self.assertEqual(decide(HOUR, dict(local, oi=None), data)['side'], 0)
        short = {'side': -1, 'oi': .01, 'cvd': -5}
        self.assertEqual(decide(HOUR, short, {'binance': -10, 'kraken': -.08})['side'], -1)

    def test_kraken_excludes_current_and_gapped_minutes(self):
        stamp = 10 * STEP
        rows = [[s // 1000, '100', '103', '99', str(100+i), '100', '1', 1]
                for i, s in enumerate(range(stamp-MINUTE, stamp+4*MINUTE, MINUTE))]
        payload = {'error': [], 'result': {'XXBTZUSD': rows, 'last': 0}}
        self.assertAlmostEqual(observation('kraken', payload, stamp), 3)
        rows.pop(1)
        self.assertIsNone(observation('kraken', payload, stamp))

    def test_kraken_trades_require_volume_reconciliation_and_count_once(self):
        stamp = 10 * STEP
        candles = [[(stamp+s*MINUTE)//1000, '100', '100', '100', '100', '100', '1', 1]
                   for s in range(4)]
        trades = [['100', '1', (stamp+s*MINUTE)//1000, 'b', 'm', '', s] for s in range(3)]
        candle_payload = {'result': {'BTC': candles}}
        self.assertEqual(kraken_flow(candle_payload, {'result': {'BTC': trades}}, stamp), 100)
        self.assertIsNone(kraken_flow(candle_payload, {'result': {'BTC': trades[:-1]}}, stamp))
        local = {'side': 1, 'oi': .1, 'cvd': 3}
        self.assertEqual(decide(HOUR, local, {'kraken': .1, 'kraken_flow': 10})['side'], 0)
        self.assertEqual(decide(HOUR, local, {'kraken_flow': 10, 'okx': .08})['side'], 1)
