"""Opt-in execution adapter restricted to Bybit's demo trading service."""

import hashlib
import hmac
import json
import os
import sqlite3
import time
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from urllib.parse import urlencode


DEMO = 'https://api-demo.bybit.com'
SYMBOL = 'BTCUSDT'
RECV_WINDOW = '5000'
SETTLED = ('Filled','Cancelled','Rejected','Deactivated','PartiallyFilledCanceled')


def verified_recovery(root):
    path=Path(root)/'demo4700.sqlite3'
    if not path.is_file():
        return False
    db=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=2)
    try:
        try:
            return bool(db.execute('SELECT 1 FROM verification WHERE recovered=1 LIMIT 1').fetchone())
        except sqlite3.OperationalError:
            return False
    finally:
        db.close()


class DemoError(Exception):
    pass


def decimal(value):
    try:
        value = Decimal(str(value))
    except InvalidOperation as ex:
        raise DemoError('수량·가격 형식 오류') from ex
    if not value.is_finite() or value <= 0:
        raise DemoError('수량·가격은 유한한 양수여야 합니다')
    return value


def text(value):
    return format(value,'f')


def order_fields(signal,quantity,instrument,cap):
    side = signal['side']
    if side not in (-1,1):
        raise DemoError('시그널 방향 오류')
    entry,tp,sl = map(decimal,(signal['lim'],signal['tp'],signal['sl']))
    qty = decimal(quantity)
    lot,price = instrument['lotSizeFilter'],instrument['priceFilter']
    tick = decimal(price['tickSize'])
    def round_price(value, direction):
        rounding=ROUND_FLOOR if direction==1 else ROUND_CEILING
        return (value/tick).to_integral_value(rounding=rounding)*tick
    entry,tp,sl=round_price(entry,side),round_price(tp,side),round_price(sl,-side)
    if not ((sl<entry<tp) if side==1 else (tp<entry<sl)):
        raise DemoError('가격 단위 적용 후 보호 주문 가격 순서 오류')
    if qty % decimal(lot['qtyStep']):
        raise DemoError('거래소 수량 단위를 확인하세요')
    notional = entry*qty
    if not (decimal(lot['minOrderQty'])<=qty<=decimal(lot['maxOrderQty'])
            and decimal(lot['minNotionalValue'])<=notional<=cap):
        raise DemoError('거래소 최소 수량 또는 데모 주문 한도 초과')
    ref = 'smc-demo-'+hashlib.sha256(signal['id'].encode()).hexdigest()[:24]
    return dict(category='linear',symbol=SYMBOL,side='Buy' if side==1 else 'Sell',
                orderType='Limit',timeInForce='GTC',positionIdx=0,qty=text(qty),price=text(entry),
                orderLinkId=ref,takeProfit=text(tp),stopLoss=text(sl),
                tpslMode='Full',tpOrderType='Market',slOrderType='Market',
                tpTriggerBy='LastPrice',slTriggerBy='LastPrice',reduceOnly=False)


class DemoLedger:
    def __init__(self,root,started=None):
        self.path=Path(root)/'demo4700.sqlite3'
        self.started=int(time.time()*1000) if started is None else started
        self.key=os.getenv('BYBIT_DEMO_KEY','')
        self.secret=os.getenv('BYBIT_DEMO_SECRET','')
        self.cap=os.getenv('BYBIT_DEMO_MAX_NOTIONAL','')
        self.enabled=os.getenv('BYBIT_DEMO_ENABLED','')=='1' and bool(self.key and self.secret and self.cap)

    def connect(self):
        db=sqlite3.connect(self.path)
        db.row_factory=sqlite3.Row
        db.execute('''CREATE TABLE IF NOT EXISTS orders(
                    ref TEXT PRIMARY KEY,signal TEXT NOT NULL,status TEXT NOT NULL,
                    created INTEGER NOT NULL,request TEXT NOT NULL,observed TEXT)''')
        db.execute('CREATE TABLE IF NOT EXISTS verification(ref TEXT PRIMARY KEY, protected_at INTEGER NOT NULL, recovered INTEGER NOT NULL DEFAULT 0)')
        return db

    def sign(self,t,payload):
        raw=(str(t)+self.key+RECV_WINDOW+payload).encode()
        return hmac.new(self.secret.encode(),raw,hashlib.sha256).hexdigest()

    async def request(self,session,method,path,fields,t):
        payload = urlencode(fields) if method=='GET' else json.dumps(fields,separators=(',',':'))
        headers={'X-BAPI-API-KEY':self.key,'X-BAPI-SIGN':self.sign(t,payload),
                 'X-BAPI-TIMESTAMP':str(t),'X-BAPI-RECV-WINDOW':RECV_WINDOW,
                 'X-BAPI-SIGN-TYPE':'2','Content-Type':'application/json'}
        suffix = '?'+payload if method=='GET' else ''
        async with session.request(method,DEMO+path+suffix,headers=headers,
                                   data=payload if method=='POST' else None,allow_redirects=False) as response:
            if response.status!=200:
                raise DemoError(f'Bybit 데모 HTTP {response.status}')
            document=await response.json()
        code=document.get('retCode')
        if code!=0:
            raise DemoError('Bybit 데모 오류 '+str(code if type(code) is int else '응답 형식'))
        return document['result']

    async def create(self,db,session,signal,quantity,clock):
        cap=decimal(self.cap)
        context=dict(category='linear',symbol=SYMBOL)
        details=await self.request(session,'GET','/v5/market/instruments-info',context,clock())
        instrument=next((r for r in details['list'] if r.get('symbol')==SYMBOL and r.get('contractType')=='LinearPerpetual'),None)
        if instrument is None:
            raise DemoError('BTCUSDT 데모 상품 정보 확인 대기')
        order=order_fields(signal,quantity,instrument,cap)
        ref=order['orderLinkId']
        if db.execute('SELECT 1 FROM orders WHERE ref=?',(ref,)).fetchone():
            return await self.reconcile(db,session,ref,clock)
        if db.execute("SELECT 1 FROM orders WHERE status NOT IN (?,?,?,?,?) LIMIT 1",SETTLED).fetchone():
            raise DemoError('기존 데모 주문 대조 필요')
        positions=await self.request(session,'GET','/v5/position/list',context,clock())
        pending=await self.request(session,'GET','/v5/order/realtime',dict(context,openOnly=0),clock())
        if any(Decimal(r['size'])>0 or int(r.get('positionIdx',0))!=0 for r in positions['list']) or pending['list']:
            raise DemoError('BTCUSDT 단방향·무포지션·미체결 없음 확인 필요')
        if signal.get('expiry',0)<=clock():
            raise DemoError('최종 후보 진입 시간 만료')
        with db:
            db.execute('INSERT INTO orders VALUES(?,?,?,?,?,NULL)',
                       (ref,signal['id'],'접수 확인 대기',clock(),json.dumps(order)))
        result=await self.request(session,'POST','/v5/order/create',order,clock())
        if result.get('orderLinkId')!=ref:
            raise DemoError('제출 응답 대조 필요')
        return await self.reconcile(db,session,ref,clock)

    async def reconcile(self,db,session,ref,clock):
        local=db.execute('SELECT * FROM orders WHERE ref=?',(ref,)).fetchone()
        if local is None:
            raise DemoError('등록된 데모 주문이 없습니다')
        plan=json.loads(local['request'])
        fields=dict(category='linear',symbol=SYMBOL,orderLinkId=ref,openOnly=0)
        latest=await self.request(session,'GET','/v5/order/realtime',fields,clock())
        if not latest['list']:
            latest=await self.request(session,'GET','/v5/order/history',
                                      {k:v for k,v in fields.items() if k!='openOnly'},clock())
        matched=[r for r in latest['list'] if r.get('symbol')==SYMBOL and r.get('orderLinkId')==ref]
        if len(matched)!=1:
            return dict(ref=ref,status='거래소 확인 대기')
        row=matched[0]
        if row.get('side')!=plan['side'] or decimal(row['qty'])!=decimal(plan['qty']):
            raise DemoError('거래소 주문 방향 또는 수량 불일치')
        filled=Decimal(row.get('cumExecQty','0') or '0')
        if not filled.is_finite() or not 0<=filled<=decimal(plan['qty']):
            raise DemoError('거래소 누적 체결 수량 불일치')
        status=row['orderStatus']
        protected=None
        if filled>0:
            position=await self.request(session,'GET','/v5/position/list',
                                        dict(category='linear',symbol=SYMBOL),clock())
            opened=[p for p in position['list'] if Decimal(p['size'])>0]
            if opened:
                protected=(len(opened)==1 and opened[0]['side']==plan['side']
                           and Decimal(opened[0].get('takeProfit') or '0')==decimal(plan['takeProfit'])
                           and Decimal(opened[0].get('stopLoss') or '0')==decimal(plan['stopLoss']))
        output=dict(ref=ref,status=status,filled=text(filled),average=row.get('avgPrice') or None,
                    protection=protected)
        with db:
            db.execute('UPDATE orders SET status=?,observed=? WHERE ref=?',(status,json.dumps(output),ref))
            if local['created']<self.started and filled>0:
                db.execute('UPDATE verification SET recovered=1 WHERE ref=? AND protected_at<?',(ref,self.started))
            if protected is True:
                db.execute('INSERT OR IGNORE INTO verification(ref,protected_at) VALUES(?,?)',(ref,clock()))
        return output

    async def cancel(self,db,session,ref,clock):
        before=await self.reconcile(db,session,ref,clock)
        if before['status'] in SETTLED or before['status']=='거래소 확인 대기':
            return before
        await self.request(session,'POST','/v5/order/cancel',
                           dict(category='linear',symbol=SYMBOL,orderLinkId=ref),clock())
        return await self.reconcile(db,session,ref,clock)
