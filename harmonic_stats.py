"""Live results table for the AI harmonic study, for every chart timeframe of one market.

Every drawn (confirmed) pattern is stored once in the engine's meta922 table under KEY. It is scored as a trade
entered at the close of the confirmation bar, in the pattern's direction: +1 ATR first is a win, -1 ATR first a loss
(both inside the same bar counts as a loss), otherwise the close of bar HORIZON. This is the same +-1 ATR / HORIZON
window the study learns from. A missing bar inside the window makes the record 'unverified'.
Records without a 'tf' field are 1-minute records written before the other timeframes were added."""

import json

import harmonic_detector

MINUTE = 60_000
DAY = 86_400_000
HORIZON = harmonic_detector.HORIZON
FEE = 0.064                  # % round trip, taker both sides
KEY = 'hms:'
KEY_END = 'hms;'
SETTLED = ('tp', 'sl', 'time')
FAMILIES = tuple(key for key, _, _ in harmonic_detector.FAMILIES)


def _key(stamp, pattern_id, tf=1):
    return f'{KEY}{stamp:013d}:{pattern_id}' if tf == 1 else f'{KEY}{stamp:013d}:{tf}m:{pattern_id}'


def records(db):
    return [json.loads(r[0]) for r in db.execute('SELECT v FROM meta922 WHERE k>=? AND k<? ORDER BY k', (KEY, KEY_END))]


def store(db, patterns, source, tf=1):
    """Remember new drawn patterns. Returns how many were added."""
    added = 0
    for p in patterns:
        entry, atr = p.get('entry'), p.get('atr')
        if not (isinstance(entry, (int, float)) and isinstance(atr, (int, float)) and atr > 0):
            continue
        rec = dict(id=p['id'], tf=tf, type=p['type'], name=p['name'], side=int(p['side']), s=int(p['confirmed_s']),
                   entry=float(entry), atr=float(atr), score=p.get('score'), fit=p.get('fit'), source=source,
                   status='open', exit=None, exit_s=None, pnl=None)
        cur = db.execute('INSERT OR IGNORE INTO meta922(k,v) VALUES(?,?)',
                         (_key(rec['s'], rec['id'], tf), json.dumps(rec, ensure_ascii=False)))
        added += cur.rowcount > 0
    return added


def store_early(db, forming, stamp, entry, atr, tf=1):
    """Remember a pattern whose D zone price reached at the close of bar `stamp`, before D is a confirmed pivot."""
    if not (entry and atr and atr > 0):
        return 0
    return store(db, [dict(id='early-' + forming['id'], type=forming['type'], name=forming['name'], side=forming['side'],
                           confirmed_s=stamp, entry=entry, atr=atr, fit=forming.get('fit'))], 'early', tf)


def resolve(rec, later_rows):
    """Outcome from candle rows after the confirmation bar, or None while undecided."""
    s0, side, entry, atr = rec['s'], rec['side'], rec['entry'], rec['atr']
    step = rec.get('tf', 1) * MINUTE
    tp, sl = entry + side * atr, entry - side * atr
    by = {int(r['s']): r for r in later_rows if int(r['s']) > s0 and r.get('c') is not None}
    newest = max(by) if by else s0

    def done(status, px, s):
        return dict(status=status, exit=px, exit_s=s, pnl=None if px is None else 100 * side * (px - entry) / entry)

    for j in range(1, HORIZON + 1):
        s = s0 + j * step
        r = by.get(s)
        if r is None:
            return done('unverified', None, s) if newest > s else None
        hi, lo = float(r['h']), float(r['l'])
        if (lo <= sl) if side > 0 else (hi >= sl):
            return done('sl', sl, s)
        if (hi >= tp) if side > 0 else (lo <= tp):
            return done('tp', tp, s)
        if j == HORIZON:
            return done('time', float(r['c']), s)
    return None


def settle(db, now):
    """Resolve open records from the stored candles of each record's timeframe. Returns how many settled."""
    settled = 0
    for rec in records(db):
        tf = rec.get('tf', 1)
        step = tf * MINUTE
        if rec['status'] != 'open' or now < rec['s'] + 2 * step:
            continue
        rows = [dict(zip(('s', 'h', 'l', 'c'), r)) for r in db.execute(
            'SELECT s,h,l,c FROM candles WHERE tf=? AND s>? AND s<=? AND s+?<=? ORDER BY s',
            (tf, rec['s'], rec['s'] + (HORIZON + 1) * step, step, now))]
        out = resolve(rec, rows)
        if out is None and now > rec['s'] + (HORIZON + 15) * step:
            out = dict(status='unverified', exit=None, exit_s=None, pnl=None)
        if out is None:
            continue
        rec.update(out)
        db.execute('UPDATE meta922 SET v=? WHERE k=?', (json.dumps(rec, ensure_ascii=False), _key(rec['s'], rec['id'], tf)))
        settled += 1
    return settled


def report(db, now, tfs=(1,)):
    every = records(db)

    def block(recs, since):
        scoped = [r for r in recs if since is None or r['s'] >= since]
        rows = []
        for group in ('all',) + FAMILIES:
            for side in (0, 1, -1):
                sel = [r for r in scoped if (group == 'all' or r['type'] == group) and (not side or r['side'] == side)]
                pnl = [r['pnl'] for r in sel if r['status'] in SETTLED]
                n = len(pnl)
                wins = sum(p > 0 for p in pnl)
                gross = sum(pnl) / n if n else None
                rows.append(dict(group=group, side=side, n=n, wins=wins, win=wins / n if n else None,
                                 mean_gross=gross, mean_net=gross - FEE if n else None,
                                 sum_net=sum(pnl) - FEE * n if n else None,
                                 **{k: sum(r['status'] == k for r in sel) for k in (*SETTLED, 'open', 'unverified')}))
        return dict(since=since if since is not None else (recs[0]['s'] if recs else None), rows=rows)

    def table(recs):
        return dict(first=recs[0]['s'] if recs else None, replayed=sum(r.get('source') == 'replay' for r in recs),
                    periods=dict(day=block(recs, now - DAY), week=block(recs, now - 7 * DAY), all=block(recs, None)))

    fast = [r for r in every if r.get('source') == 'early']      # sent when price reached the D zone, before D was confirmed
    every = [r for r in every if r.get('source') != 'early']
    early = {str(tf): table([r for r in fast if r.get('tf', 1) == tf]) for tf in tfs}
    early['all'] = table(fast)
    by_tf = {str(tf): table([r for r in every if r.get('tf', 1) == tf]) for tf in tfs}
    by_tf['all'] = table(every)
    return dict(fee=FEE, horizon=HORIZON, names={key: name for key, name, _ in harmonic_detector.FAMILIES},
                tfs=list(tfs), by_tf=by_tf, early=early, **by_tf[str(tfs[0])])
