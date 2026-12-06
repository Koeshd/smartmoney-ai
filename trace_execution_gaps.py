"""SQLite 스냅샷에서 검증 체결 평가의 gap을 실패한 1분과 대조한다."""

import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path


def trace(db):
    rows = db.execute("""
        SELECT coalesce(q.grade, p.status, '기록 없음') AS grade,
               count(*) AS evaluations,
               count(DISTINCT t.closed) AS affected_minutes,
               sum(CASE WHEN t.policy='reference' AND t.tf=3
                                 AND s.tier='flow' THEN 1 ELSE 0 END) AS v42_reference,
               sum(CASE WHEN t.entry IS NOT NULL THEN 1 ELSE 0 END) AS after_fill,
               min(t.closed) AS first_minute_ms, max(t.closed) AS last_minute_ms
        FROM trade1100 t
        LEFT JOIN quality1210 q ON q.kind='tape' AND q.s=t.closed
        LEFT JOIN tape1100 p ON p.s=t.closed
        LEFT JOIN signal1100 s ON s.s=t.s AND s.tf=t.tf
                               AND s.strategy=t.strategy AND s.side=t.side
        WHERE t.status='gap'
        GROUP BY grade
        ORDER BY evaluations DESC, grade
    """).fetchall()
    return {
        '평가 건수': sum(row['evaluations'] for row in rows),
        '진단별 집계': [dict(row) for row in rows],
        '기록 해석': '분봉 진단은 대조 결과이며 종료 시점의 원인을 항상 증명하지 않습니다. '
                    'strict·anchored_open·ok는 현재 검증 기록이 있다는 뜻입니다.',
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('db', type=Path, help='운영 DB의 별도 SQLite 스냅샷')
    args = parser.parse_args()
    with closing(sqlite3.connect(args.db.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        print(json.dumps(trace(db), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
