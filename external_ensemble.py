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
    if sum(direction == side for direction in votes.values()) < 2 or not any(
            votes[name] == side for name in ('coinbase', 'binance')):
        return result('외부 두 거래소 및 체결 방향 확인 대기')
    if (premium is not None and side * premium >= .15
            or funding is not None and side * funding >= .0005):
        return result('선물 프리미엄·펀딩 과열')
    if liquidation == -side:
        return result('청산 이후 가격 반응 충돌')
    return result('거래소 합의', side)
