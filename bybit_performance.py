"""Select prospective paper orders using completed, causal Bybit performance."""

from collections import defaultdict
from contextlib import closing
import json
from math import isfinite
from pathlib import Path
import sqlite3
from statistics import fmean

import operations


MINUTE=operations.MINUTE
WINDOW=15*MINUTE
FRESH=90_000
MIN_TRADES=20
RECENT_TRADES=8
TAKER=.00055
STRATEGIES={
    'confluence_live':'VWAP·수급',
    'breakout_live':'돌파 안착',
    'external_live':'외부시장 종합',
    'xgb_live':'XGBoost 반전',
    'xgb_path_challenger':'XGBoost TP 선도달',
    'xgb_bonus_live':'SMC·흡수 XGBoost 가점',
}


def _read_only(path):
    db=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=3)
    db.row_factory=sqlite3.Row
    return db


def _recent(t):
    return t-operations.WEEK


def _candidate(source,row,tf=3):
    return dict(id=operations.signal_id(source,row['s'],tf,row['side']),
                engine=source,s=row['s'],at=row['at'],side=row['side'],tf=tf)


def load_market(path,t):
    path=Path(path)
    end=(t-16000)//MINUTE*MINUTE
    first=_recent(t)
    records=[]
    with closing(_read_only(path)) as db:
        prices={row['s']:dict(row) for row in db.execute(
            'SELECT s,o,h,l,c FROM candles WHERE tf=1 AND s>=? AND s<?',(first,end))}
        sources={'ops_live_studies':None,'external_consensus_marks':'external_live',
                 'xgb_path_trial':None}
        for key,default in sources.items():
            row=db.execute('SELECT v FROM meta922 WHERE k=?',(key,)).fetchone()
            for record in json.loads(row[0]) if row else []:
                if not first <= record.get('at',0) <= t:
                    continue
                names=[default] if default else [name for name in record['groups'] if name in STRATEGIES]
                records.extend(_candidate(name,record) for name in names)
    xgb=path.with_name('reversal_ai.sqlite3')
    if xgb.is_file():
        with closing(_read_only(xgb)) as db:
            rows=db.execute("""SELECT s,tf,side,json_extract(plan,'$.observed_at') AS at
                               FROM xgb_markers WHERE s>=? AND s<?""",(first-5*MINUTE,end))
            records.extend(_candidate('xgb_live',row,row['tf'])
                           for row in rows if row['at'] is not None and first<=row['at']<=t)
    bonus=path.with_name('xgb_bonus.sqlite3')
    if bonus.is_file():
        with closing(_read_only(bonus)) as db:
            rows=db.execute('SELECT s,tf,side,at FROM candidates WHERE boosted=1 AND at>=? AND at<=?',
                            (first,t))
            records.extend(_candidate('xgb_bonus_live',row,row['tf']) for row in rows)
    return sorted(records,key=lambda r:(r['at'],r['id'])),prices,end


def quote_net(outcome,rate=TAKER):
    return outcome['gross']-rate*(1+outcome['exit']/outcome['entry'])


def key(record):
    return record['engine'],record['tf'],record['side']


def leaderboard(records,prices,end,rate=TAKER):
    counts=defaultdict(int)
    verified=defaultdict(list)
    last={}
    for record in records:
        group=key(record)
        counts[group]+=1
        outcome=operations.evaluate(record,prices,end)
        if outcome.get('gross') is None:
            continue
        start=outcome['start']
        if start<last.get(group,0):
            continue
        last[group]=start+WINDOW
        verified[group].append(quote_net(outcome,rate))
    rows=[]
    for (engine,tf,side),signals in counts.items():
        net=verified[engine,tf,side]
        mean=fmean(net) if net else None
        recent=fmean(net[-RECENT_TRADES:]) if net else None
        if len(net)<MIN_TRADES:
            reason='독립 평가 표본 부족'
        elif mean<=0:
            reason='수수료 차감 평균 0 이하'
        elif recent<=0:
            reason='최근 8건 평균 0 이하'
        else:
            reason=''
        rows.append(dict(engine=engine,label=STRATEGIES[engine],tf=tf,side=side,signals=signals,
                         evaluated=len(net),mean=mean,recent=recent,eligible=not reason,reason=reason))
    return sorted(rows,key=lambda row:(not row['eligible'],-(row['mean'] or 0),
                                      -row['evaluated'],row['engine'],row['tf'],row['side']))


def demo_candidates(path,t,rate):
    """Build protected demo plans only from currently eligible prospective strategy groups."""
    records,prices,end=load_market(path,t)
    eligible={key(row):row for row in leaderboard(records,prices,end,rate) if row['eligible']}
    fresh=[r for r in records if key(r) in eligible and t-FRESH<r['at']<=t
           and r['s']%(r['tf']*MINUTE)==0 and r['s']+r['tf']*MINUTE<=r['at']]
    if len({r['side'] for r in fresh})>1:
        return []
    plans=[]
    with closing(_read_only(Path(path))) as db:
        for r in fresh:
            row=db.execute('SELECT c FROM candles WHERE tf=? AND s=?',(r['tf'],r['s'])).fetchone()
            if not row or row[0] is None or not isfinite(row[0]) or row[0]<=0:
                continue
            ref=row[0]
            stats=eligible[key(r)]
            plans.append(dict(r,lim=ref,tp=ref*(1+r['side']*.003),sl=ref*(1-r['side']*.003),
                              expiry=r['at']+FRESH,label=stats['label'],evaluated=stats['evaluated'],mean=stats['mean']))
    return sorted(plans,key=lambda r:(-r['mean'],r['at'],r['id']))


class Paper:
    def __init__(self,path,t):
        self.path=Path(path).with_name('bybit_score_paper.sqlite3')
        self.db=sqlite3.connect(self.path)
        self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY,v INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS orders(
                id TEXT PRIMARY KEY,engine TEXT,tf INTEGER,side INTEGER,signal INTEGER,
                at INTEGER,start INTEGER,status TEXT,entry REAL,tp REAL,sl REAL,
                exit REAL,net REAL,evidence TEXT NOT NULL);
            CREATE UNIQUE INDEX IF NOT EXISTS single_active ON orders((1)) WHERE status IN ('waiting','open');
        """)
        row=self.db.execute("SELECT v FROM settings WHERE k='enabled'").fetchone()
        self.enabled=bool(row[0]) if row else True
        self.started=t
        self.board=[]
        self.reason='성과 확인 대기'
        self.at=None
        self.rates=TAKER

    def configure(self,enabled):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO settings VALUES('enabled',?)",(int(enabled),))
            if not enabled:
                self.db.execute("UPDATE orders SET status='cancelled' WHERE status='waiting'")
        self.enabled=enabled

    def active(self):
        row=self.db.execute("SELECT * FROM orders WHERE status IN ('waiting','open')").fetchone()
        return dict(row) if row else None

    def _settle(self,prices,end,rate):
        active=self.active()
        if not active:
            return
        outcome=operations.evaluate(active,prices,end)
        status=outcome['status']
        if status=='pending':
            entry=prices.get(active['start'])
            if active['status']=='waiting' and entry is not None:
                op=entry['o']
                side=active['side']
                with self.db:
                    self.db.execute("UPDATE orders SET status='open',entry=?,tp=?,sl=? WHERE id=?",
                                    (op,op*(1+side*.003),op*(1-side*.003),active['id']))
            return
        net=quote_net(outcome,rate) if outcome.get('gross') is not None else None
        with self.db:
            self.db.execute("""UPDATE orders SET status=?,entry=coalesce(?,entry),
                tp=coalesce(?,tp),sl=coalesce(?,sl),exit=?,net=? WHERE id=?""",
                (status,outcome.get('entry'),outcome.get('tp'),outcome.get('sl'),outcome.get('exit'),net,active['id']))

    def tick(self,records,prices,end,t,*,connected,session,rate=TAKER):
        self.board=leaderboard(records,prices,end,rate)
        self.rates=rate
        self.at=t
        self._settle(prices,end,rate)
        eligible={key(row):row for row in self.board if row['eligible']}
        reason=next((label for check,label in (
            (not self.enabled,'모의 신규 진입 OFF'),
            (not connected,'Bybit 실시간 연결 대기'),
            (not session,'신규 진입 시간 외 · KST 09–21시'),
            (bool(self.active()),'기존 모의 포지션 평가 중'),
            (not eligible,'통합 성과 기준을 통과한 전략 대기'),
        ) if check),None)
        if reason:
            self.reason=reason
            return
        candidates=[record for record in records if key(record) in eligible
                    and max(self.started,t-FRESH)<=record['at']<=t]
        candidates.sort(key=lambda r:(-eligible[key(r)]['mean'],r['at'],r['id']))
        if len({r['side'] for r in candidates})>1:
            self.reason='동시 LONG·SHORT 후보 충돌'
            return
        for record in candidates:
            evidence=eligible[key(record)]
            with self.db:
                written=self.db.execute("""INSERT OR IGNORE INTO orders
                    (id,engine,tf,side,signal,at,start,status,evidence) VALUES(?,?,?,?,?,?,?,?,?)""",
                    (record['id'],record['engine'],record['tf'],record['side'],record['s'],t,
                     (t//MINUTE+1)*MINUTE,'waiting',json.dumps(evidence))).rowcount
            if written:
                self.reason='성과 검증 후보 · 첫 완전한 1분봉 진입 대기'
                return
        self.reason='통과 전략의 새 신호 대기'

    def state(self,t):
        orders=[dict(row,label=STRATEGIES[row['engine']]) for row in self.db.execute(
            'SELECT * FROM orders ORDER BY at DESC LIMIT 12')]
        active=self.active()
        return dict(enabled=self.enabled,mode='PAPER',live=False,symbol='BTCUSDT',
                    at=self.at,rate=self.rates,minimum=MIN_TRADES,recent_count=RECENT_TRADES,
                    reason=self.reason,board=self.board,orders=orders,
                    active=dict(active,label=STRATEGIES[active['engine']]) if active else None)
