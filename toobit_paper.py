"""Paper orders triggered by SmartMoney and evaluated with Toobit contract candles."""

from math import isfinite
from pathlib import Path
import json
import sqlite3

from xgb_bonus import MINUTE, post_fee


BASE_URL='https://api.toobit.com'
SYMBOL='BTC-SWAP-USDT'
ACTIVE=('waiting','open')


def closed_candles(payload,t):
    end=(t-10000)//MINUTE*MINUTE
    if not isinstance(payload,list):
        raise ValueError('Toobit 분봉 응답 형식')
    rows={}
    for raw in payload:
        if not isinstance(raw,list) or len(raw)<6:
            raise ValueError('Toobit 분봉 행 형식')
        s=int(raw[0])
        if s>=end:
            continue
        o,h,l,c,v=map(float,raw[1:6])
        if s<=0 or s%MINUTE or s in rows or not all(isfinite(x) for x in (o,h,l,c,v)):
            raise ValueError('Toobit 분봉 시각 또는 값 오류')
        if not (0<l<=min(o,c)<=max(o,c)<=h and v>=0):
            raise ValueError('Toobit OHLC 범위 오류')
        rows[s]=dict(s=s,o=o,h=h,l=l,c=c,v=v)
    return rows


def advance(order,bar):
    """Keep uncertain intra-candle paths out of paper returns."""
    side=order['side']
    lim,tp,sl=order['lim'],order['tp'],order['sl']
    start,op=bar['s'],bar['o']
    adverse,favorable=(bar['l'],bar['h']) if side==1 else (bar['h'],bar['l'])
    stopped=side*(adverse-sl)<=0
    target=side*(favorable-tp)>0
    status=order['status']
    if status=='waiting':
        if start>=order['expiry']:
            return dict(status='unfilled')
        if not bar['v']:
            return {}
        if side*(adverse-lim)>=0:
            return {}
        fields=dict(status='open',entry=lim,filled=start)
        if side*(op-sl)<=0:
            return dict(fields,status='SL',exit=op)
        if target and (stopped or side*(op-lim)>=0):
            return dict(fields,status='ambiguous')
        if stopped:
            return dict(fields,status='SL',exit=sl)
        if target:
            return dict(fields,status='TP',exit=tp)
        return fields
    if not bar['v']:
        return {}
    if side*(op-sl)<=0:
        return dict(status='SL',exit=op)
    if start>=order['deadline']:
        return dict(status='timeout',exit=op)
    if side*(op-tp)>0:
        return dict(status='TP',exit=tp)
    if stopped and target:
        return dict(status='ambiguous')
    if stopped:
        return dict(status='SL',exit=sl)
    return dict(status='TP',exit=tp) if target else {}


class Paper:
    def __init__(self,path,started):
        self.path=Path(path).with_name('toobit_paper.sqlite3')
        self.started=started
        self.db=sqlite3.connect(self.path)
        self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY,v INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS orders(
                id TEXT PRIMARY KEY,s INTEGER,tf INTEGER,side INTEGER,created INTEGER,
                start INTEGER,expiry INTEGER,deadline INTEGER,status TEXT,lim REAL,tp REAL,sl REAL,
                entry REAL,exit REAL,filled INTEGER,closed INTEGER,last INTEGER,net REAL,basis REAL);
            CREATE UNIQUE INDEX IF NOT EXISTS single_active ON orders((1)) WHERE status IN ('waiting','open');
        """)
        row=self.db.execute("SELECT v FROM settings WHERE k='enabled'").fetchone()
        self.enabled=bool(row[0]) if row else True
        self.last_price=None
        self.last_candle=None
        self.error=''

    def active(self):
        row=self.db.execute("SELECT * FROM orders WHERE status IN ('waiting','open') LIMIT 1").fetchone()
        return dict(row) if row else None

    def configure(self,enabled,t):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO settings VALUES('enabled',?)",(int(enabled),))
            if not enabled:
                self.db.execute("UPDATE orders SET status='cancelled',closed=? WHERE status='waiting'",(t,))
        self.enabled=enabled

    def register(self,signal,plan,basis,t):
        if not self.enabled or self.active() or not isfinite(basis) or basis<=0:
            return False
        side=signal['side']
        limit,tp,sl=(plan[key]*basis for key in ('lim','tp','sl'))
        if not (side in (-1,1) and min(limit,tp,sl)>0 and side*(tp-limit)>0 and side*(limit-sl)>0):
            return False
        tf=signal['tf']
        ref=f"{signal['s']}-{tf}-{side}"
        start=(t//MINUTE+1)*MINUTE
        with self.db:
            return bool(self.db.execute("""INSERT OR IGNORE INTO orders
                (id,s,tf,side,created,start,expiry,deadline,status,lim,tp,sl,last,basis)
                VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (ref,signal['s'],tf,side,t,start,start+3*tf*MINUTE,start+60*MINUTE,'waiting',
                 limit,tp,sl,start-MINUTE,basis)).rowcount)

    def run(self,rows,t):
        if rows:
            self.last_candle=max(rows)
            self.last_price=rows[self.last_candle]['c']
        order=self.active()
        if not order or not rows:
            return
        before=order['last']
        for stamp in range(before+MINUTE,self.last_candle+1,MINUTE):
            bar=rows.get(stamp)
            if bar is None:
                if t>=stamp+5*MINUTE:
                    order.update(status='gap',closed=stamp)
                break
            order.update(advance(order,bar),last=stamp)
            if order['status'] not in ACTIVE:
                order['closed']=stamp
                if order['exit'] is not None:
                    order['net']=post_fee(order['side'],order['entry'],order['exit'],order['status'])
                break
        if before!=order['last'] or order['status'] not in ACTIVE:
            fields=('last','status','entry','exit','filled','closed','net')
            with self.db:
                self.db.execute('UPDATE orders SET '+','.join(f'{key}=?' for key in fields)+' WHERE id=?',
                                (*[order[k] for k in fields],order['id']))

    def choose(self,trial_db,market_db,rows,t):
        if not self.enabled or self.active() or not rows:
            return
        stamp=max(rows)
        if not 0<=t-(stamp+MINUTE)<90_000:
            return
        reference=market_db.execute('SELECT c FROM candles WHERE tf=1 AND s=?',(stamp,)).fetchone()
        if not reference or reference[0]<=0:
            return
        basis=rows[stamp]['c']/reference[0]
        for candidate in trial_db.execute("""SELECT s,tf,side,plan FROM candidates WHERE boosted=1
                    AND at>=? AND at<=? ORDER BY at,tf,side""",(max(self.started,t-MINUTE),t)):
            if self.register(candidate,json.loads(candidate['plan']),basis,t):
                break

    def state(self,t):
        stats=self.db.execute('''SELECT count(*) AS signals,count(net) AS trades,avg(net) AS mean,
                  sum(status IN ('gap','ambiguous')) AS excluded FROM orders WHERE created>=?''',
                              (t-7*86400000,)).fetchone()
        history=[dict(row) for row in self.db.execute('SELECT * FROM orders ORDER BY created DESC LIMIT 12')]
        return dict(symbol=SYMBOL,enabled=self.enabled,mode='PAPER',live=False,connected=self.last_candle is not None
                    and 0<=t-(self.last_candle+MINUTE)<90_000 and not self.error,
                    price=self.last_price,asof=self.last_candle+MINUTE if self.last_candle is not None else None,
                    error=self.error,active=self.active(),history=history,stats=dict(stats))
