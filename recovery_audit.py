"""Paper ledger consistency guards and atomic SQLite backups."""

from contextlib import closing
from pathlib import Path
import sqlite3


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
