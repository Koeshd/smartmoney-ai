"""Confirmed price recovery, paper ledger guards and atomic SQLite backups."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3


_PRICE_RECOVERY_PREFIX = 'confirmed_rest_recovery:'
_RESEARCH_MINIMUM = 30


def record_official_candles(engine, tf, candles, observed_at):
    """Persist an already validated official batch and its recovery record together."""
    step = tf*60_000
    if step<=0 or any(stamp%step or stamp+step>observed_at for stamp in candles):
        raise ValueError('공식 확정봉 복구 시각 불일치')
    recovered = []
    with engine.db:
        for stamp, values in candles.items():
            if engine.insert(tf, stamp, values, 'rest'):
                recovered.append(stamp)
        if recovered:
            record = dict(at=observed_at, count=len(recovered), start=min(recovered), end=max(recovered))
            engine.db.execute('INSERT OR REPLACE INTO meta922(k,v) VALUES(?,?)',
                              (_PRICE_RECOVERY_PREFIX+str(tf),json.dumps(record)))
    return len(recovered)


def candle_status(db, frames, errors, retry, now):
    """Describe recent gaps and the last committed REST repair for each timeframe."""
    keys = [_PRICE_RECOVERY_PREFIX+str(tf) for tf in frames]
    if not keys:
        return {}
    placeholders = ','.join('?' for _ in keys)
    persisted = dict(db.execute(f'SELECT k,v FROM meta922 WHERE k IN ({placeholders})',keys))
    result = {}
    for key, frame in frames.items():
        tf = int(key)
        next_retry = retry.get(tf,0)
        issue = errors.get(tf,'')
        pending = not frame['total'] or frame['missing'] or frame['delayed']
        ready = frame['continuous']>=_RESEARCH_MINIMUM
        state = ('retry' if pending and next_retry>now
                 else 'pending' if pending
                 else 'ready' if ready else 'collecting')
        saved = persisted.get(_PRICE_RECOVERY_PREFIX+str(tf))
        result[str(tf)] = dict(state=state, price_ready=ready, retry_at=next_retry if pending and next_retry>now else None,
                               last_repair=json.loads(saved) if saved else None, issue=issue if pending else '')
    return result


def paper_ledger(db):
    open_orders = db.execute("""SELECT id,status,qty,remain,realized,entry FROM orders
                                WHERE status IN ('waiting','open','suspended')""").fetchall()
    if len(open_orders)>1:
        return '동시 모의 포지션 원장 불일치'
    for row in open_orders:
        if row['status']=='waiting':
            continue
        net = db.execute('SELECT coalesce(sum(net),0) FROM pnl WHERE oid=?',(row['id'],)).fetchone()[0]
        if not (row['entry'] and row['qty'] and row['remain'] is not None and 0<row['remain']<=row['qty']
                and abs(net-row['realized'])<=.000001):
            return '모의 포지션 수량 또는 손익 대조 필요'
    return ''


def backup(source, destination):
    source,destination=Path(source),Path(destination)
    temporary=destination.with_suffix('.tmp')
    try:
        temporary.unlink(missing_ok=True)
        with closing(sqlite3.connect(source.resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as origin:
            with closing(sqlite3.connect(temporary)) as target:
                origin.backup(target,pages=128,sleep=.05)
                if target.execute('PRAGMA quick_check(1)').fetchone()[0]!='ok':
                    raise sqlite3.DatabaseError('백업 검증 실패')
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
