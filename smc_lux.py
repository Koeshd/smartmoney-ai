"""Smart Money Concepts structure for the site chart and the zone-approach alert.

A Python port of the calculation in 'Smart Money Concepts [LuxAlgo]' (c) LuxAlgo, licensed CC BY-NC-SA 4.0
(https://creativecommons.org/licenses/by-nc-sa/4.0/), with the Korean edition's additions (FVG fill rule, guide,
entry arrows). Same licence, non-commercial use. Every value comes from closed candles only.

Per bar, in the indicator's order: trailing extremes -> FVG upkeep -> pivots (swing 50, internal 5, equal 3)
-> BOS / CHoCH and new order blocks -> broken order blocks -> new FVG -> entry signal."""

SWING, INTERNAL, EQUAL = 50, 5, 3
ATR_LENGTH = 200
EQUAL_THRESHOLD = 0.1          # x ATR
SHOWN_BLOCKS = 5               # newest order blocks kept on screen, per kind
SHOWN_GAPS = 8
SHOWN_EVENTS = 30
SIGNAL_LOOKBACK = 10           # bars between touching a zone and the internal CHoCH
MIN_RR = 1.0
MIN_BARS = SWING + 2
CANDLE_LIMIT = 20000           # bars used for the structure; TradingView keeps 5,000-20,000 depending on the plan
HTF = (15, 60)                 # the guide's higher timeframes (Pine defaults)
HTF_LENGTH = 5
FEE = 0.064                    # % round trip, the indicator's default
COLOURED_BARS = 600            # bars returned with their trend colour
BULL, BEAR = 1, -1


class _Pivot:
    __slots__ = ('level', 'last', 'crossed', 's', 'i', 'prev')

    def __init__(self):
        self.level = self.last = self.s = self.i = self.prev = None
        self.crossed = False


class _Leg:
    """leg(size): 0 after a confirmed pivot high, 1 after a confirmed pivot low."""

    def __init__(self, size):
        self.size, self.leg = size, 0

    def step(self, highs, lows, i):
        """Returns +1 for a new pivot low at i - size, -1 for a new pivot high, 0 otherwise."""
        size = self.size
        if i < size:
            return 0
        before = self.leg
        if highs[i - size] > max(highs[i - size + 1:i + 1]):
            self.leg = 0
        elif lows[i - size] < min(lows[i - size + 1:i + 1]):
            self.leg = 1
        return self.leg - before


def analyze(rows, closes=None):
    """Full state after the last row. rows: closed candles, oldest first, with s, o, h, l, c."""
    n = len(rows)
    stamps = [int(r['s']) for r in rows]
    opens = [float(r['o']) for r in rows]
    highs = [float(r['h']) for r in rows]
    lows = [float(r['l']) for r in rows]
    close = [float(r['c']) for r in rows]
    parsed_high, parsed_low = [], []
    swing_high, swing_low, int_high, int_low, eq_high, eq_low = (_Pivot() for _ in range(6))
    legs = dict(swing=_Leg(SWING), internal=_Leg(INTERNAL), equal=_Leg(EQUAL))
    trend = dict(swing=0, internal=0)
    trail = dict(top=None, bottom=None, top_s=None, bottom_s=None, s=None)
    blocks = dict(swing=[], internal=[])       # newest first
    gaps = []                                  # newest first
    events, equals, signals = [], [], []
    atr = None                                 # ta.atr(200): na for the first 199 bars, then Wilder's average
    mean_tr = None                             # running mean of the true range, used only while atr is still na
    tr_sum = 0.
    delta_sum = 0.
    last_long_setup = last_short_setup = None
    big_bar = [False] * n
    swings = []                                # HH / HL / LH / LL labels
    colours = []                               # internal trend each bar is painted with
    trade = None                               # the guide's 'recent signal': one trade at a time
    stats = dict(count=0, win=0, loss=0, sum=0.)
    last_result = None

    def touch(kind, bias, i):
        return any(b['bias'] == bias and lows[i] <= b['high'] and highs[i] >= b['low'] for b in blocks[kind][:SHOWN_BLOCKS])

    def touch_gap(bias, i):
        return any(g['bias'] == bias and lows[i] <= max(g['near'], g['far']) and highs[i] >= min(g['near'], g['far'])
                   for g in gaps)

    def structure(kind, i, bull_alert, bear_alert):
        internal = kind == 'internal'
        for bias, pivot, other in ((BULL, int_high if internal else swing_high, swing_high),
                                   (BEAR, int_low if internal else swing_low, swing_low)):
            if pivot.level is None or pivot.crossed or i == 0:
                continue
            before = pivot.prev if pivot.prev is not None else pivot.level
            crossed = (close[i] > pivot.level and close[i - 1] <= before) if bias == BULL else \
                      (close[i] < pivot.level and close[i - 1] >= before)
            if not crossed or (internal and pivot.level == other.level):
                continue
            tag = 'CHoCH' if trend[kind] == -bias else 'BOS'
            pivot.crossed = True
            trend[kind] = bias
            events.append(dict(kind=tag, side=bias, internal=internal, from_s=pivot.s, s=stamps[i], price=pivot.level))
            (bull_alert if bias == BULL else bear_alert).append(tag)
            if pivot.i < i:
                window = (parsed_low if bias == BULL else parsed_high)[pivot.i:i]
                k = pivot.i + (window.index(min(window)) if bias == BULL else window.index(max(window)))
                blocks[kind].insert(0, dict(high=parsed_high[k], low=parsed_low[k], s=stamps[k], bias=bias))
                del blocks[kind][100:]

    for i in range(n):
        h, l, c = highs[i], lows[i], close[i]
        tr = h - l if i == 0 else max(h - l, abs(h - close[i - 1]), abs(l - close[i - 1]))
        tr_sum += tr
        mean_tr = tr_sum / (i + 1)
        if i == ATR_LENGTH - 1:
            atr = tr_sum / ATR_LENGTH
        elif i >= ATR_LENGTH:
            atr = (atr * (ATR_LENGTH - 1) + tr) / ATR_LENGTH
        big_bar[i] = atr is not None and h - l >= 2 * atr     # na ATR compares false, as in Pine
        parsed_high.append(l if big_bar[i] else h)
        parsed_low.append(h if big_bar[i] else l)

        bull_touch = touch('internal', BULL, i) or touch('swing', BULL, i) or touch_gap(BULL, i)
        bear_touch = touch('internal', BEAR, i) or touch('swing', BEAR, i) or touch_gap(BEAR, i)

        if trail['top'] is not None and h >= trail['top']:
            trail['top'], trail['top_s'] = h, stamps[i]
        if trail['bottom'] is not None and l <= trail['bottom']:
            trail['bottom'], trail['bottom_s'] = l, stamps[i]

        for g in gaps[:]:                                 # FVG: 100% fill removes it, the filled part is cut off
            bull = g['bias'] == BULL
            if not g['half'] and (l <= g['mid'] if bull else h >= g['mid']):
                g['half'] = True
            if (bull and l < g['far']) or (not bull and h > g['far']):
                gaps.remove(g)
            elif bull and l < g['near']:
                g['near'] = l
            elif not bull and h > g['near']:
                g['near'] = h

        for kind, low_pivot, high_pivot in (('swing', swing_low, swing_high), ('internal', int_low, int_high),
                                            ('equal', eq_low, eq_high)):
            for pivot in (low_pivot, high_pivot):
                pivot.prev = pivot.level
            change = legs[kind].step(highs, lows, i)
            if not change:
                continue
            size = legs[kind].size
            pivot, level = (low_pivot, lows[i - size]) if change > 0 else (high_pivot, highs[i - size])
            if kind == 'equal' and pivot.level is not None and atr is not None and abs(pivot.level - level) < EQUAL_THRESHOLD * atr:
                equals.append(dict(kind='EQL' if change > 0 else 'EQH', side=BULL if change > 0 else BEAR,
                                   from_s=pivot.s, s=stamps[i - size], from_price=pivot.level, price=level))
            pivot.last, pivot.level, pivot.crossed, pivot.s, pivot.i = pivot.level, level, False, stamps[i - size], i - size
            if kind == 'swing':
                side = 'bottom' if change > 0 else 'top'
                trail[side], trail[side + '_s'], trail['s'] = level, pivot.s, pivot.s
                # Pine compares with na on the first pivot: that one reads HL / LH.
                if change > 0:
                    tag = 'LL' if pivot.last is not None and level < pivot.last else 'HL'
                else:
                    tag = 'HH' if pivot.last is not None and level > pivot.last else 'LH'
                swings.append(dict(s=pivot.s, price=level, tag=tag, side=BULL if change > 0 else BEAR))

        bull_now, bear_now = [], []
        structure('internal', i, bull_now, bear_now)
        structure('swing', i, [], [])

        for kind in blocks:                               # a wick through the far side breaks the block
            blocks[kind] = [b for b in blocks[kind] if not ((b['bias'] == BEAR and h > b['high']) or
                                                            (b['bias'] == BULL and l < b['low']))]

        if i >= 1:
            # ta.cum over every bar from the second one, divided by bar_index (the first bar's delta is na)
            delta = (close[i - 1] - opens[i - 1]) / (opens[i - 1] * 100)
            delta_sum += abs(delta)
            threshold = delta_sum / i * 2
        if i >= 2:
            if l > highs[i - 2] and close[i - 1] > highs[i - 2] and delta > threshold:
                gaps.insert(0, dict(bias=BULL, near=l, far=highs[i - 2], mid=(l + highs[i - 2]) / 2, s=stamps[i - 1], half=False))
            if h < lows[i - 2] and close[i - 1] < lows[i - 2] and -delta > threshold:
                gaps.insert(0, dict(bias=BEAR, near=h, far=lows[i - 2], mid=(h + lows[i - 2]) / 2, s=stamps[i - 1], half=False))

        top, bottom = trail['top'], trail['bottom']
        if top is not None and bottom is not None and top > bottom:
            if bull_touch and (l - bottom) / (top - bottom) <= .5:
                last_long_setup = i
            if bear_touch and (h - bottom) / (top - bottom) >= .5:
                last_short_setup = i
            first = max(0, i - SIGNAL_LOOKBACK)
            if atr is None:
                pass                                      # the stop needs ta.atr, which is still na
            elif trend['swing'] == BULL and 'CHoCH' in bull_now and last_long_setup is not None and i - last_long_setup <= SIGNAL_LOOKBACK:
                stop = min(lows[first:i + 1]) - .1 * atr
                target = top if top > c else c + 2 * (c - stop)
                if c > stop and (target - c) / (c - stop) >= MIN_RR:
                    signals.append(dict(s=stamps[i], side=BULL, entry=c, stop=stop, target=target))
            if atr is not None and trend['swing'] == BEAR and 'CHoCH' in bear_now and last_short_setup is not None and i - last_short_setup <= SIGNAL_LOOKBACK:
                stop = max(highs[first:i + 1]) + .1 * atr
                target = bottom if bottom < c else c - 2 * (stop - c)
                if stop > c and (c - target) / (stop - c) >= MIN_RR:
                    signals.append(dict(s=stamps[i], side=BEAR, entry=c, stop=stop, target=target))

        if i >= n - COLOURED_BARS:
            colours.append(trend['internal'])        # barcolor: the internal trend after this bar
        # Recent signal and scoreboard: a stop and a target in the same bar count as the stop.
        if trade is not None:
            hit_stop = l <= trade['stop'] if trade['side'] == BULL else h >= trade['stop']
            hit_target = h >= trade['target'] if trade['side'] == BULL else l <= trade['target']
            if hit_stop or hit_target:
                exit_price = trade['stop'] if hit_stop else trade['target']
                pnl = (exit_price - trade['entry']) / trade['entry'] * 100 * trade['side'] - FEE
                stats['count'] += 1; stats['win'] += not hit_stop; stats['loss'] += hit_stop; stats['sum'] += pnl
                last_result = dict(side=trade['side'], hit='stop' if hit_stop else 'target', pnl=pnl, s=stamps[i])
                trade = None
        if trade is None and signals and signals[-1]['s'] == stamps[i]:
            trade = dict(signals[-1])

    since = lambda last: None if last is None else n - 1 - last
    return dict(atr=atr if atr is not None else mean_tr, atr_ready=atr is not None, trend=trend, trail=trail, blocks=blocks,
                gaps=gaps, events=events, equals=equals, signals=signals, swings=swings,
                big_bar=bool(n and (big_bar[-1] or (n > 1 and big_bar[-2]))), close=close[-1] if n else None,
                long_setup_ago=since(last_long_setup), short_setup_ago=since(last_short_setup),
                trade=trade, stats=stats, last_result=last_result,
                colours=[[stamps[n - len(colours) + k], opens[n - len(colours) + k], highs[n - len(colours) + k],
                          lows[n - len(colours) + k], close[n - len(colours) + k], b] for k, b in enumerate(colours)])


def htf_bias(rows, length=HTF_LENGTH):
    """The guide's higher-timeframe trend: ta.pivothigh / ta.pivotlow(length, length) on closed bars; a close above the
    last pivot high turns it up, below the last pivot low turns it down. Returns the trend after the last closed bar,
    which is what the indicator shows on the forming bar (nz(bias[1]) with lookahead)."""
    bias, last_high, last_low = 0, None, None
    highs = [float(r['h']) for r in rows]
    lows = [float(r['l']) for r in rows]
    for i, r in enumerate(rows):
        k = i - length
        if k >= length:
            left_h, right_h = highs[k - length:k], highs[k + 1:i + 1]
            left_l, right_l = lows[k - length:k], lows[k + 1:i + 1]
            if highs[k] > max(left_h) and highs[k] >= max(right_h):
                last_high = highs[k]
            if lows[k] < min(left_l) and lows[k] <= min(right_l):
                last_low = lows[k]
        c = float(r['c'])
        if last_high is not None and c > last_high:
            bias, last_high = BULL, None
        if last_low is not None and c < last_low:
            bias, last_low = BEAR, None
    return bias


def period_levels(rows, end):
    """Previous day, week (from Monday) and month high and low in UTC, with the time of each extreme.
    rows: closed hourly (or finer) candles. end: the start of the forming chart bar."""
    import datetime as dt
    utc = dt.timezone.utc
    now = dt.datetime.fromtimestamp(end / 1000, utc)
    day = now.replace(hour=0, minute=0, second=0, microsecond=0)
    week = day - dt.timedelta(days=day.weekday())
    month = day.replace(day=1)
    prev_month = (month - dt.timedelta(days=1)).replace(day=1)
    spans = dict(day=(day - dt.timedelta(days=1), day), week=(week - dt.timedelta(days=7), week), month=(prev_month, month))
    out = {}
    for name, (start, stop) in spans.items():
        a, b = int(start.timestamp() * 1000), int(stop.timestamp() * 1000)
        inside = [r for r in rows if a <= int(r['s']) < b]
        if not inside or int(inside[0]['s']) > a + 3_600_000:
            continue                                      # the period is not fully stored
        top = max(inside, key=lambda r: float(r['h']))
        low = min(inside, key=lambda r: float(r['l']))
        out[name] = dict(high=float(top['h']), high_s=int(top['s']), low=float(low['l']), low_s=int(low['s']), start=a, end=b)
    return out


def _guide(state, htf=None, tf=None):
    """The Korean edition's guide rows: where price is and what the textbook SMC routine says to wait for."""
    trail, close, trend = state['trail'], state['close'], state['trend']
    top, bottom = trail['top'], trail['bottom']
    position = (close - bottom) / (top - bottom) if top is not None and bottom is not None and top > bottom else None
    premium = position is not None and position >= .525
    discount = position is not None and position <= .475

    def inside(bias):
        return any(b['bias'] == bias and b['low'] <= close <= b['high'] for kind in state['blocks'] for b in state['blocks'][kind][:SHOWN_BLOCKS]) \
            or any(g['bias'] == bias and min(g['near'], g['far']) <= close <= max(g['near'], g['far']) for g in state['gaps'])

    in_bull, in_bear = inside(BULL), inside(BEAR)
    swing, internal = trend['swing'], trend['internal']
    tip, tone = '아직 추세 판단 전이에요 · 구조가 잡힐 때까지 기다리세요', 0
    if swing == BULL:
        if discount and in_bull:
            tip, tone = '롱 자리 후보 · Internal 상승 CHoCH 확인 후 롱 · 손절은 OB/FVG 바로 아래 · 목표는 약한 고점', 1
        elif discount:
            tip, tone = '롱이 유리한 가격대 · Bullish OB나 FVG 50%까지 눌림을 기다리세요', 1
        elif premium:
            tip, tone = '추격 롱 금지 · 눌림을 기다리세요 · 롱 보유 중이면 약한 고점 근처 익절', 2
        else:
            tip = '중간 가격대 · 기다리기 · Discount까지 눌리면 롱 준비'
        if internal == BEAR:
            tip += ' (지금 Internal 하락 = 눌림 진행 중)'
    elif swing == BEAR:
        if premium and in_bear:
            tip, tone = '숏 자리 후보 · Internal 하락 CHoCH 확인 후 숏 · 손절은 OB/FVG 바로 위 · 목표는 약한 저점', -1
        elif premium:
            tip, tone = '숏이 유리한 가격대 · Bearish OB나 FVG 50%까지 반등을 기다리세요', -1
        elif discount:
            tip, tone = '추격 숏 금지 · 반등을 기다리세요 · 숏 보유 중이면 약한 저점 근처 익절', 2
        else:
            tip = '중간 가격대 · 기다리기 · Premium까지 반등하면 숏 준비'
        if internal == BULL:
            tip += ' (지금 Internal 상승 = 반등 진행 중)'
    warnings = []
    htf = htf or {}
    h1, h2 = htf.get(HTF[0]), htf.get(HTF[1])
    if state['big_bar']:
        warnings.append('방금 아주 큰 봉 · 추격 금지, 되돌림을 기다리세요')
    if swing == BULL and h1 == BEAR and h2 == BEAR:
        warnings.append('큰 시간봉은 둘 다 하락 · 롱은 짧게, 비중 작게')
    if swing == BEAR and h1 == BULL and h2 == BULL:
        warnings.append('큰 시간봉은 둘 다 상승 · 숏은 짧게, 비중 작게')
    if position is not None and not 0 <= position <= 1:
        warnings.append('범위 밖으로 막 나감 · 새 구조가 잡힐 때까지 기다리세요')
    checklist = None
    if swing in (BULL, BEAR):
        up = swing == BULL
        ago = state['long_setup_ago'] if up else state['short_setup_ago']
        items = [('Swing ' + ('상승' if up else '하락'), '큰 흐름 방향', True),
                 ('Discount' if up else 'Premium', '싼 쪽(50% 아래)에 있음' if up else '비싼 쪽(50% 위)에 있음',
                  position is not None and (position <= .5 if up else position >= .5)),
                 ('구역 닿음', ('Bullish' if up else 'Bearish') + f' OB/FVG · 최근 {SIGNAL_LOOKBACK}봉', ago is not None and ago <= SIGNAL_LOOKBACK),
                 ('Internal 전환', 'Internal 상승 (CHoCH 뒤)' if up else 'Internal 하락 (CHoCH 뒤)', internal == swing),
                 ('큰 시간봉', '①② 모두 ' + ('상승' if up else '하락'), h1 == swing and h2 == swing)]
        checklist = dict(side=swing, ok=sum(ok for *_, ok in items), items=[dict(name=a, note=b, ok=bool(ok)) for a, b, ok in items])
    trade, stats, last = state['trade'], state['stats'], state['last_result']
    open_pnl = None
    if trade is not None:
        open_pnl = (close - trade['entry']) / trade['entry'] * 100 * trade['side'] - FEE
    return dict(position=position, zone='premium' if premium else 'discount' if discount else 'eq' if position is not None else None,
                area='both' if in_bull and in_bear else 'bull' if in_bull else 'bear' if in_bear else 'none',
                tip=tip, tone=tone, warnings=warnings, htf={str(k): v for k, v in htf.items()}, checklist=checklist,
                trade=None if trade is None else dict(trade, pnl=open_pnl), last_result=last,
                stats=dict(stats), fee=FEE)


def zones(state):
    """Every important place still standing, for the approach alert: order blocks, fair value gaps, equal highs/lows
    and the trailing strong/weak high and low. A level has low == high."""
    out = [dict(bias=b['bias'], low=b['low'], high=b['high'], s=b['s'], kind=kind, name=name)
           for kind, name in (('swing', 'Swing OB'), ('internal', 'Internal OB')) for b in state['blocks'][kind][:SHOWN_BLOCKS]]
    out += [dict(bias=g['bias'], low=min(g['near'], g['far']), high=max(g['near'], g['far']), s=g['s'], kind='fvg', name='FVG')
            for g in state['gaps'][:SHOWN_GAPS]]
    out += [dict(bias=q['side'], low=q['price'], high=q['price'], s=q['s'], kind='equal', name=q['kind']) for q in state['equals'][-4:]]
    trail, swing = state['trail'], state['trend']['swing']
    if trail['top'] is not None:
        strong = swing == BEAR
        out.append(dict(bias=BEAR, low=trail['top'], high=trail['top'], s=trail['top_s'], kind='level', weak=not strong,
                        name=('강한' if strong else '약한') + ' 고점'))
    if trail['bottom'] is not None:
        strong = swing == BULL
        out.append(dict(bias=BULL, low=trail['bottom'], high=trail['bottom'], s=trail['bottom_s'], kind='level', weak=not strong,
                        name=('강한' if strong else '약한') + ' 저점'))
    return out


def swing_blocks(state):
    """Swing order blocks still standing, newest first, as the alert uses them."""
    return [dict(b, kind='swing') for b in state['blocks']['swing'][:SHOWN_BLOCKS]]


def build(rows, tf, *, expected=None, htf=None, hourly=None):
    """Report for the chart endpoint. htf: {15: rows, 60: rows} of closed higher-timeframe bars; hourly: closed 1-hour
    bars for the previous day / week / month levels."""
    report = dict(tf=tf, s=rows[-1]['s'] if rows else None)
    if not rows:
        return dict(report, status='waiting', reason='확정봉 수신 대기')
    if expected is not None and rows[-1]['s'] != expected:
        return dict(report, status='gap', reason='최신 확정봉 수신 대기')
    if len(rows) < MIN_BARS:
        return dict(report, status='warming', reason=f'확정봉 {len(rows)}/{MIN_BARS}개 · 구조 계산 준비 중')
    state = analyze(rows)
    trail, trend = state['trail'], state['trend']
    htf_trend = {k: htf_bias(v) for k, v in (htf or {}).items() if v}
    first = rows[0]['s']
    shown = lambda items: [x for x in items if x['s'] >= first]
    return dict(
        report, status='ready', atr=state['atr'], close=state['close'], trend=trend,
        blocks=[dict(b, kind=kind) for kind in ('swing', 'internal') for b in state['blocks'][kind][:SHOWN_BLOCKS]],
        gaps=[dict(bias=g['bias'], top=max(g['near'], g['far']), bottom=min(g['near'], g['far']), mid=g['mid'], s=g['s'],
                   half=g['half']) for g in state['gaps'][:SHOWN_GAPS]],
        events=shown(state['events'])[-SHOWN_EVENTS:], equals=shown(state['equals'])[-10:], signals=shown(state['signals'])[-20:],
        high=None if trail['top'] is None else dict(price=trail['top'], s=trail['top_s'], strong=trend['swing'] == BEAR),
        low=None if trail['bottom'] is None else dict(price=trail['bottom'], s=trail['bottom_s'], strong=trend['swing'] == BULL),
        guide=_guide(state, htf_trend, tf), swings=shown(state['swings'])[-20:], colours=state['colours'],
        zones=_premium_discount(trail), levels=period_levels(hourly or [], rows[-1]['s'] + tf * 60_000) if tf < 1440 else {},
        atr_ready=state['atr_ready'], bars=len(rows),
    )


def _premium_discount(trail):
    """Premium / equilibrium / discount bands between the trailing swing high and low, from the last swing pivot."""
    top, bottom = trail['top'], trail['bottom']
    if top is None or bottom is None or not top > bottom:
        return None
    return dict(s=trail['s'], premium=[.95 * top + .05 * bottom, top], eq=[.525 * bottom + .475 * top, .525 * top + .475 * bottom],
                discount=[bottom, .95 * bottom + .05 * top])
