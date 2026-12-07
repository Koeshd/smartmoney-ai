"""Prospective paired SMC absorption comparison, isolated from signal dispatch."""

from collections import Counter
from contextlib import closing
from itertools import groupby
from pathlib import Path
from statistics import fmean
import json
import sqlite3
import zlib


MINUTE=60_000
DAY=1440*MINUTE
GRACE=5*MINUTE
BONUS=10
MAKER=.0002
TAKER=.0008
REBATE=.60
TF=(1,3,5)
ACTIVE=('waiting','open')


def flags(score,threshold,matched):
    return score>=threshold, score+(BONUS if matched else 0)>=threshold


def post_fee(side,entry,exit_price,kind):
    ratio=exit_price/entry
    gross=side*(ratio-1)
    fees=(MAKER+ratio*(MAKER if kind=='TP' else TAKER))*(1-REBATE)
    return gross-fees


class Trial:
    def __init__(self, path, started):
        self.path=Path(path).with_name('xgb_bonus.sqlite3')
        self.db=sqlite3.connect(self.path)
        self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS metadata(k TEXT PRIMARY KEY,v INTEGER);
            CREATE TABLE IF NOT EXISTS candidates(
                s INTEGER,tf INTEGER,side INTEGER,at INTEGER,baseline INTEGER,boosted INTEGER,
                detail TEXT,status TEXT,plan TEXT,net REAL,PRIMARY KEY(s,tf,side));
            CREATE INDEX IF NOT EXISTS bonus_pending ON candidates(status,at);
            CREATE INDEX IF NOT EXISTS bonus_at ON candidates(at);
        """)
        self.db.execute("INSERT OR IGNORE INTO metadata VALUES('started',?)",(started,))
        self.db.commit()

    def register(self,s,tf,side,t,candidate,threshold,matched,zones,*,xgb_ready=True):
        start=(t//MINUTE+1)*MINUTE
        base,boost=flags(candidate['score'],threshold,matched)
        detail=dict(score=candidate['score'],threshold=threshold,xgb=matched,zones=zones,xgb_ready=xgb_ready)
        plan=dict(status='waiting',side=side,last=start-MINUTE,start=start,expiry=start+3*tf*MINUTE,
                  deadline=start+60*MINUTE,lim=candidate['limit'],tp=candidate['tp'],sl=candidate['sl'])
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO candidates VALUES(?,?,?,?,?,?,?,?,?,NULL)',
                            (s,tf,side,t,int(base),int(boost),json.dumps(detail),plan['status'] if boost else 'below_threshold',
                             json.dumps(plan)))

    def settle(self,t,tape_db,move):
        pending=self.db.execute("SELECT * FROM candidates WHERE status IN ('waiting','open') ORDER BY at LIMIT 160").fetchall()
        if not pending:
            return
        cut=t//MINUTE*MINUTE
        cached={}
        with self.db:
            for row in pending:
                plan=json.loads(row['plan'])
                old=plan['last']
                for stamp in range(old+MINUTE,cut,MINUTE):
                    if stamp not in cached:
                        record=tape_db.execute("SELECT blob FROM tape1100 WHERE s=? AND status IN ('ok','anchored_open')",
                                               (stamp,)).fetchone()
                        try:
                            cached[stamp]=json.loads(zlib.decompress(record[0])) if record and record[0] else None
                        except (zlib.error,ValueError,TypeError):
                            cached[stamp]=None
                    events=cached[stamp]
                    if not events:
                        if t>=stamp+GRACE:
                            plan.update(status='gap',last=stamp)
                        break
                    for ts,group in groupby(events,key=lambda r:r[0]):
                        move(plan,ts,[r[1] for r in group])
                        if plan['status'] not in ACTIVE:
                            break
                    plan['last']=stamp
                    if plan['status'] not in ACTIVE:
                        break
                if plan['last']==old:
                    continue
                net=post_fee(plan['side'],plan['entry'],plan['exit'],plan['status']) if plan.get('exit') else None
                self.db.execute('UPDATE candidates SET status=?,plan=?,net=? WHERE s=? AND tf=? AND side=?',
                                (plan['status'],json.dumps(plan),net,row['s'],row['tf'],row['side']))


def _summary(rows,t):
    groups={'baseline':[], 'boosted':[], 'bonus_only':[]}
    for row in rows:
        if row['baseline']:
            groups['baseline'].append(row)
        if row['boosted']:
            groups['boosted'].append(row)
            if not row['baseline']:
                groups['bonus_only'].append(row)
    result={}
    for name,items in groups.items():
        net=[row['net'] for row in items if row['net'] is not None]
        outcomes=Counter(row['status'] for row in items)
        result[name]=dict(signals=len(items),last24h=sum(row['at']>=t-DAY for row in items),
                          trades=len(net),mean=fmean(net) if net else None,
                          pending=sum(outcomes[k] for k in ACTIVE),unfilled=outcomes['unfilled'],
                          excluded=outcomes['gap']+outcomes['ambiguous'])
    a,b=result['baseline'],result['boosted']
    return dict(groups=result,candidates=len(rows),available=sum(bool(row['xgb_ready']) for row in rows),
                extra=b['signals']-a['signals'],
                mean_delta=b['mean']-a['mean'] if a['mean'] is not None and b['mean'] is not None else None)


def report(path,t):
    source=Path(path).with_name('xgb_bonus.sqlite3')
    start=t
    data=[]
    if source.is_file():
        with closing(sqlite3.connect(source.resolve().as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
            db.row_factory=sqlite3.Row
            row=db.execute("SELECT v FROM metadata WHERE k='started'").fetchone()
            start=row[0] if row else t
            data=list(db.execute("""SELECT tf,side,at,baseline,boosted,status,net,
                                 json_extract(detail,'$.xgb_ready') AS xgb_ready FROM candidates WHERE at>=?""",
                                 (t-7*DAY,)))
    full=_summary(data,t)
    return dict(**full,started=start,bonus=BONUS,frames=[
        dict(tf=tf,side=side,**_summary([row for row in data if row['tf']==tf and row['side']==side],t))
        for tf in TF for side in (1,-1)])
