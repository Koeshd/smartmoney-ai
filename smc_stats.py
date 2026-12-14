"""Live results table for the SMC approach alerts of one market.

Every alert is stored once in the engine's meta922 table under KEY and scored on 1-minute candles as the trade the
alert describes: a limit order at the near edge of the place (or the alert price when price was already inside),
stop outside the far edge, target at the alert's target. Stop and target inside the same bar count as a loss, and
the bar that fills the order can only lose. An order that never fills inside the window is 'missed'; a filled trade
still open at the end of the window leaves at that bar's close. A missing bar makes the record 'unverified'."""

import json

MINUTE = 60_000
DAY = 86_400_000
FEE = 0.064                  # % round trip, taker both sides
KEY = 'sms:'
KEY_END = 'sms;'
SETTLED = ('tp', 'sl', 'time')
KINDS = (('swing', 'Swing OB'), ('internal', 'Internal OB'), ('fvg', 'FVG'), ('equal', 'EQH·EQL'), ('level', '강한 고점·저점'))
GRADES = (('g3', '★★★'), ('g2', '★★'), ('g1', '★'))


def horizon(tf):
    """Minutes an alert stays in play: twelve bars of its timeframe, at least half an hour, at most twelve hours."""
    return max(30, min(720, 12 * tf))


def _key(rec):
    return f"{KEY}{rec['s']:013d}:{rec['tf']}m:{rec['kind']}:{rec['side']}:{rec['zone_s']}"


def records(db):
    return [json.loads(r[0]) for r in db.execute('SELECT v FROM meta922 WHERE k>=? AND k<? ORDER BY k', (KEY, KEY_END))]


START = 1_797_053_820_000    # 2026-12-12 05:37 UTC: alerts before this used a target far beyond reach (owner approved removal)


def drop_before_start(db):
    """Remove the records written before START. Returns how many went."""
    return db.execute('DELETE FROM meta922 WHERE k>=? AND k<?', (KEY, f'{KEY}{START:013d}')).rowcount


def store(db, *, tf, block, stamp, price, near, stop, target, grade, merged=(), outbox=0, text=None):
    """Remember one alert. `text` is the Telegram body kept for sending once the limit order fills. Returns True when new."""
    side = int(block['bias'])
    entry = near if side * (price - near) > 0 else price
    if not side * (target - entry) > 0 < side * (entry - stop):
        return False
    rec = dict(tf=tf, kind=block['kind'], name=block['name'], side=side, zone_s=int(block['s']), s=int(stamp),
               price=float(price), entry=float(entry), stop=float(stop), target=float(target), grade=int(grade),
               merged=list(merged), outbox=int(outbox or 0), status='open', fill_s=None, exit=None, exit_s=None, pnl=None)
    if text and not outbox:
        rec['text'] = text
    cur = db.execute('INSERT OR IGNORE INTO meta922(k,v) VALUES(?,?)', (_key(rec), json.dumps(rec, ensure_ascii=False)))
    return cur.rowcount > 0


def waiting(db):
    """Open records whose alert is held back until the limit order fills."""
    return [r for r in records(db) if r['status'] == 'open' and not r.get('outbox') and r.get('text')]


def sent(db, rec, outbox):
    """The held alert went out: remember its outbox id and drop the kept text."""
    rec['outbox'] = int(outbox or 0); rec.pop('text', None)
    db.execute('UPDATE meta922 SET v=? WHERE k=?', (json.dumps(rec, ensure_ascii=False), _key(rec)))


def resolve(rec, later_rows):
    """Outcome from 1-minute rows after the alert bar, or None while undecided."""
    s0, side, entry, stop, target = rec['s'], rec['side'], rec['entry'], rec['stop'], rec['target']
    by = {int(r['s']): r for r in later_rows if int(r['s']) > s0 and r.get('c') is not None}
    newest = max(by) if by else s0
    filled = rec['price'] == entry          # price was already inside: in at the alert bar's close
    fill_s = s0 if filled else None
    last = horizon(rec['tf'])

    def done(status, px, s):
        return dict(status=status, fill_s=fill_s, exit=px, exit_s=s,
                    pnl=None if px is None else 100 * side * (px - entry) / entry)

    for j in range(1, last + 1):
        s = s0 + j * MINUTE
        r = by.get(s)
        if r is None:
            return done('unverified', None, s) if newest > s else None
        hi, lo = float(r['h']), float(r['l'])
        fresh = False
        if not filled and ((lo <= entry) if side > 0 else (hi >= entry)):
            filled, fill_s, fresh = True, s, True
        if filled:
            if (lo <= stop) if side > 0 else (hi >= stop):
                return done('sl', stop, s)
            if not fresh and ((hi >= target) if side > 0 else (lo <= target)):
                return done('tp', target, s)
        if j == last:
            return done('time', float(r['c']), s) if filled else done('missed', None, s)
    return None


def progress(rec, later_rows):
    """While a record is open: whether its limit order has filled yet, from 1-minute rows after the alert bar."""
    if rec['price'] == rec['entry']:
        return True
    side, entry = rec['side'], rec['entry']
    return any(((float(r['l']) <= entry) if side > 0 else (float(r['h']) >= entry))
               for r in later_rows if int(r['s']) > rec['s'])


def live_text(rec, price, now, filled, leverage=50):
    """Lines appended to the Telegram alert: where the trade stands now, or how it ended."""
    side, entry = rec['side'], rec['entry']
    roe = lambda px: side * (px - entry) / entry * 100 * leverage
    stamp = lambda ms: __import__('time').strftime('%H:%M', __import__('time').gmtime(ms / 1000 + 9 * 3600))
    head = f'━━ 실시간 상태 · {stamp(now)} KST'
    status = rec['status']
    if status == 'tp':
        return [head, f'✅ 목표가 도달 · {stamp(rec["exit_s"])} · ROE {roe(rec["exit"]):+.1f}% (수수료 전)']
    if status == 'sl':
        return [head, f'❌ 손절가 도달 · {stamp(rec["exit_s"])} · ROE {roe(rec["exit"]):+.1f}% (수수료 전)']
    if status == 'time':
        return [head, f'⏱ 시간 종료 · 종가 {rec["exit"]:,.2f} · ROE {roe(rec["exit"]):+.1f}% (수수료 전)']
    if status == 'missed':
        return [head, '⚪ 지정가에 안 닿고 종료 · 주문 취소 권장']
    if status == 'unverified':
        return [head, '— 봉 기록이 빠져 결과 확인 불가']
    if price is None:
        return [head, '현재가 받는 중']
    if filled:
        return [head, f'🟡 체결됨 · 현재가 {price:,.2f} · 지금 ROE {roe(price):+.1f}%',
                f'목표가까지 {side * (rec["target"] - price) / price:+.2%} · 손절가까지 {side * (price - rec["stop"]) / price:.2%}']
    return [head, f'⏳ 체결 대기 · 현재가 {price:,.2f} · 지정가까지 {abs(price - entry) / price:.2%}']


def settle(db, now):
    """Resolve open records from the stored 1-minute candles. Returns how many settled."""
    settled = 0
    for rec in records(db):
        if rec['status'] != 'open' or now < rec['s'] + 2 * MINUTE:
            continue
        last = horizon(rec['tf'])
        rows = [dict(zip(('s', 'h', 'l', 'c'), r)) for r in db.execute(
            'SELECT s,h,l,c FROM candles WHERE tf=1 AND s>? AND s<=? AND s+?<=? ORDER BY s',
            (rec['s'], rec['s'] + (last + 1) * MINUTE, MINUTE, now))]
        out = resolve(rec, rows)
        if out is None and now > rec['s'] + (last + 15) * MINUTE:
            out = dict(status='unverified', fill_s=None, exit=None, exit_s=None, pnl=None)
        if out is None:
            continue
        rec.update(out)
        db.execute('UPDATE meta922 SET v=? WHERE k=?', (json.dumps(rec, ensure_ascii=False), _key(rec)))
        settled += 1
    return settled


def report(db, now, tfs=(1,)):
    every = records(db)

    def member(rec, group):
        return group == 'all' or rec['kind'] == group or group == f"g{rec['grade']}"

    def block(recs, since):
        scoped = [r for r in recs if since is None or r['s'] >= since]
        rows = []
        for group in ('all',) + tuple(k for k, _ in KINDS + GRADES):
            for side in (0, 1, -1):
                sel = [r for r in scoped if member(r, group) and (not side or r['side'] == side)]
                pnl = [r['pnl'] for r in sel if r['status'] in SETTLED]
                n = len(pnl)
                wins = sum(p > 0 for p in pnl)
                gross = sum(pnl) / n if n else None
                rows.append(dict(group=group, side=side, n=n, wins=wins, win=wins / n if n else None,
                                 mean_gross=gross, mean_net=gross - FEE if n else None,
                                 sum_net=sum(pnl) - FEE * n if n else None,
                                 **{k: sum(r['status'] == k for r in sel) for k in (*SETTLED, 'missed', 'open', 'unverified')}))
        return dict(since=since if since is not None else (recs[0]['s'] if recs else None), rows=rows)

    def table(recs):
        return dict(first=recs[0]['s'] if recs else None,
                    periods=dict(day=block(recs, now - DAY), week=block(recs, now - 7 * DAY), all=block(recs, None)))

    by_tf = {str(tf): table([r for r in every if r['tf'] == tf]) for tf in tfs}
    by_tf['all'] = table(every)
    return dict(fee=FEE, names=dict(KINDS + GRADES), tfs=list(tfs), by_tf=by_tf)
