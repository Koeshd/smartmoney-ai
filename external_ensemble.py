"""Closed BTC market inputs for the external consensus chart study."""

from math import isfinite

STEP = 180_000
MINUTE = 60_000
HOUR = 3_600_000
SOURCES = {
    'binance': 'https://fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval=3m&limit=6',
    'okx': 'https://www.okx.com/api/v5/market/candles?instId=BTC-USDT-SWAP&bar=3m&limit=6',
    'kraken': 'https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval=1',
}
KRAKEN_TRADES = 'https://api.kraken.com/0/public/Trades'


def number(raw):
    value = float(raw)
    if not isfinite(value):
        raise ValueError('non-finite market observation')
    return value


def observation(source, payload, stamp):
    """Use only exact preceding/target intervals, never latest by position."""
    if source == 'binance':
        rows = {int(r[0]): r for r in payload}
        row, old = rows.get(stamp), rows.get(stamp - STEP)
        if (not row or not old or int(row[6]) != stamp + STEP - 1
                or int(old[6]) != stamp - 1):
            return None
        volume, buys = number(row[5]), number(row[9])
        if not 0 <= buys <= volume or not volume:
            return None
        return (2 * buys / volume - 1) * 100
    if source == 'okx':
        if payload.get('code') != '0':
            return None
        rows = {int(r[0]): r for r in payload['data'] if r[8] == '1'}
        current, previous = rows.get(stamp), rows.get(stamp - STEP)
    else:
        if payload.get('error'):
            return None
        series = [r for key, r in payload['result'].items() if key != 'last']
        if len(series) != 1:
            return None
        rows = {int(r[0]) * 1000: r for r in series[0][:-1]}
        needed = [stamp - MINUTE + n * MINUTE for n in range(4)]
        if any(s not in rows for s in needed):
            return None
        current, previous = rows[needed[-1]], rows[needed[0]]
    if not current or not previous:
        return None
    latest, baseline = number(current[4]), number(previous[4])
    return (latest / baseline - 1) * 100 if latest > 0 and baseline > 0 else None


def kraken_flow(candles, trades, stamp):
    """Reconcile signed prints with each official closed one-minute volume."""
    if candles.get('error') or trades.get('error'):
        return None
    candle_sets = [r for k, r in candles['result'].items() if k != 'last']
    trade_sets = [r for k, r in trades['result'].items() if k != 'last']
    if len(candle_sets) != 1 or len(trade_sets) != 1:
        return None
    expected = {int(row[0]) * 1000: number(row[6]) for row in candle_sets[0][:-1]}
    counts = {stamp + i * MINUTE: [0., 0.] for i in range(3)}
    ids = set()
    for row in trade_sets[0]:
        at = int(number(row[2]) * 1000)
        minute = at // MINUTE * MINUTE
        if minute not in counts:
            continue
        side, size = row[3], number(row[1])
        if len(row) < 7 or row[6] in ids or side not in ('b', 's') or size <= 0:
            return None
        ids.add(row[6])
        counts[minute][side == 's'] += size
    if any(s not in expected or abs(sum(pair) - expected[s]) > max(1e-7, expected[s]*1e-6)
           for s, pair in counts.items()):
        return None
    buy, sell = map(sum, zip(*counts.values()))
    return 100 * (buy - sell) / (buy + sell) if buy + sell > 0 else None


def session_open(close):
    return 9 <= (close // HOUR + 9) % 24 < 21


def vote(value, threshold):
    if value is None or not isfinite(value):
        return None
    return 1 if value >= threshold else -1 if value <= -threshold else 0


def decide(close, local, external, premium=None, funding=None, liquidation=None):
    """Require a local setup and two aligned external venues, including signed flow."""
    values = dict(external)
    votes = {name: vote(values.get(name), threshold) for name, threshold in
             (('coinbase', 5), ('binance', 5), ('okx', .04), ('kraken', .04))}
    signed_kraken = vote(values.get('kraken_flow'), 5)
    if signed_kraken is not None:
        votes['kraken'] = signed_kraken
    side = local.get('side', 0)

    def result(reason, direction=0):
        return dict(side=direction, reason=reason, votes=votes)

    if not session_open(close):
        return result('거래 시간 밖 · KST 09–21시')
    if local.get('oi') is None or local.get('cvd') is None:
        return result('Bybit 검증 OI·CVD 자료 대기')
    if side not in (-1, 1):
        return result('Bybit VWAP·장세 합의 대기')
    if -side in votes.values():
        return result('거래소 방향 충돌')
    signed = (votes['coinbase'], votes['binance'], signed_kraken)
    if sum(direction == side for direction in votes.values()) < 2 or side not in signed:
        return result('외부 두 거래소 및 체결 방향 확인 대기')
    if (premium is not None and side * premium >= .15
            or funding is not None and side * funding >= .0005):
        return result('선물 프리미엄·펀딩 과열')
    if liquidation == -side:
        return result('청산 이후 가격 반응 충돌')
    return result('거래소 합의', side)
