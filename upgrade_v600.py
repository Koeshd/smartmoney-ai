#!/usr/bin/env python3
"""Apply V6.0.0 first-stage external-only research to V5.67.1 app.py.
Run beside app.py: python upgrade_v600.py
No DB migrations deleting data; creates app.py.v5671.bak before replacing source.
"""
from pathlib import Path
import argparse
import ast
import os

ENGINE = '''class External600:
    """Independent prospective paper research; no TV inputs or exchange orders."""
    def __init__(self,c):
        self.c=c;self.db=c.db;self.reason='확정봉 대기'
        self.db.execute("""CREATE TABLE IF NOT EXISTS external600(start INTEGER, strategy TEXT, side INTEGER, due INTEGER, entry REAL, last_bar INTEGER, status TEXT, net REAL, PRIMARY KEY(start,strategy,side))""")
        self.db.execute("CREATE INDEX IF NOT EXISTS external600_active ON external600(status,due)")
    def step(self,s,t):
        bar=price_bar(self.db,s)
        if not bar:return
        o,h,l,cl,ok=bar
        for a,k,side,due,e,last,status in self.db.execute("SELECT start,strategy,side,due,entry,last_bar,status FROM external600 WHERE status IN ('waiting','open') AND due<=?",(s,)).fetchall():
            if last is not None and s<=last:continue
            net=None
            if not ok or s!=(due if last is None else last+STEP):status='gap'
            else:
                if status=='waiting':e=o;status='open'
                tr,sr=ROI_POLICIES['roi15_sl25'];tp=e*(1+side*tr);sl=e*(1-side*sr)
                if (l<=sl if side==1 else h>=sl):status='SL';px=min(o,sl) if side==1 else max(o,sl)
                elif (h>=tp if side==1 else l<=tp):status='TP';px=tp
                elif s>=due+(ROI_H-1)*STEP:status='timeout';px=cl
                if status!='open':net=side*(px/e-1)-ROI_COST
            self.db.execute('UPDATE external600 SET entry=?,last_bar=?,status=?,net=? WHERE start=? AND strategy=? AND side=?',(e,s,status,net,a,k,side))
        if not(ok and self.c.connected and self.c.acks and 0<=t-self.c.last<30000 and s+STEP<=t<s+2*STEP):
            self.reason='실시간 확정 가격 대기';return
        rows=[price_bar(self.db,s-i*STEP) for i in range(32)]
        if any(not r or not r[4] for r in rows):
            self.reason='연속 가격 32봉 대기';return
        prev=rows[1];prior=rows[3:]
        candidates=[]
        if min(r[2] for r in rows[:3])<=min(r[2] for r in prior) and cl>o and cl>prev[1]:candidates.append(('reversal',1))
        if max(r[1] for r in rows[:3])>=max(r[1] for r in prior) and cl<o and cl<prev[2]:candidates.append(('reversal',-1))
        if cl>max(r[1] for r in rows[1:11]) and cl>sum(r[3] for r in rows[:21])/21:candidates.append(('trend',1))
        if cl<min(r[2] for r in rows[1:11]) and cl<sum(r[3] for r in rows[:21])/21:candidates.append(('trend',-1))
        self.reason='반전/추세 조건 대기' if not candidates else '중복/재진입 대기'
        for k,side in candidates:
            if self.db.execute("SELECT 1 FROM external600 WHERE strategy=? AND side=? AND (status IN ('waiting','open') OR start>?)",(k,side,s-5*STEP)).fetchone():continue
            if self.db.execute("INSERT OR IGNORE INTO external600(start,strategy,side,due,status) VALUES(?,?,?,?,'waiting')",(s,k,side,s+2*STEP)).rowcount:
                self.reason='독립 연구 후보 등록'
    def state(self):
        return dict(reason=self.reason,stats=self.db.execute("SELECT strategy,side,count(net),avg(net>0),avg(net) FROM external600 GROUP BY strategy,side").fetchall(),recent=self.db.execute("SELECT start,strategy,side,status,entry,net FROM external600 ORDER BY start DESC LIMIT 20").fetchall())

'''


def upgrade(s):
    def replace(a,b):
        nonlocal s
        if s.count(a)!=1:raise ValueError('Expected exactly one anchor: '+a[:100])
        s=s.replace(a,b,1)
    replace("VERSION='V5.67.1'","VERSION='V6.0.0'")
    replace('class Collector:',ENGINE+'class Collector:')
    replace('self.auto556=Auto556(self,Path(path).parent)','self.external600=External600(self); self.auto556=Auto556(self,Path(path).parent)')
    replace('self.independent567.step(s,t);','self.independent567.step(s,t); self.external600.step(s,t);')
    replace("return {'version':VERSION,","return {'version':VERSION,'external600':self.external600.state(),")
    replace('async def hook(req):\n        raw=',"async def hook(req):\n        if os.getenv('ENABLE_LEGACY_TV','0')!='1':return web.json_response({'ok':True,'ignored':'external only'})\n        raw=")
    js=r"""function renderAI(s){const e=s.external600||{};html(\'external600\',row(\'상태\',e.reason||\'대기\')+table([\'전략\',\'방향\',\'종료\',\'승률\',\'평균 순수익\'],(e.stats||[]).map(x=>[x[0],x[1]===1?\'LONG\':\'SHORT\',count(x[2]),pct(x[3]),pct(x[4],2)]))+table([\'시각\',\'전략\',\'방향\',\'상태\',\'진입가\'],(e.recent||[]).map(x=>[date(x[0]),x[1],x[2]===1?\'LONG\':\'SHORT\',x[3],num(x[4],2)])));"""
    replace('function renderAI(s){',js)
    replace('<section id="ai" role="tabpanel" hidden>','<section id="ai" role="tabpanel" hidden><article class="card"><h2>V6.0 독립 연구 신호</h2><div id="external600"></div><p class="note">가격 규칙 기반 연구용 모의매매 · AI 검증 및 기존 A/B와 별도 · 자동 주문 없음</p></article>')
    s=s.replace('SmartMoney · V5.67.1','SmartMoney · V6.0.0')
    compile(s,'app.py','exec')
    return s


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('path',nargs='?',default='app.py');p.add_argument('--output',help='write to alternate path instead of replacing source');a=p.parse_args()
    src=Path(a.path);result=upgrade(src.read_text(encoding='utf-8'));dest=Path(a.output) if a.output else src
    if dest==src:
        backup=src.with_name(src.name+'.v5671.bak')
        if backup.exists():raise SystemExit('Backup already exists; refusing overwrite: '+str(backup))
        backup.write_bytes(src.read_bytes())
    elif dest.exists():raise SystemExit('Output already exists: '+str(dest))
    tmp=dest.with_name(dest.name+'.v600.tmp');tmp.write_text(result,encoding='utf-8');os.replace(tmp,dest)
    print('V6.0.0 syntax check passed:',dest)

if __name__=='__main__':main()
