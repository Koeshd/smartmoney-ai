"""BTCUSDT mainnet execution for previously qualified SmartMoney candidates."""

import hashlib
import hmac
import json
import os
from pathlib import Path
import sqlite3
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR
from urllib.parse import urlencode, unquote
from yarl import URL


BASE='https://api.bybit.com'
CONTRACT=dict(category='linear',symbol='BTCUSDT')
WINDOW='5000'
MINUTE=60_000
DAY=24*60*MINUTE
ENTRY_TOLERANCE=Decimal('.0005')
DISTANCE=Decimal('.003')
TAKER=Decimal('.00055')
FINISHED=('closed','not_filled')
NO_FILL={'Cancelled','Rejected','Deactivated','PartiallyFilledCanceled'}


class LiveError(Exception):
    def __init__(self,message,code=None):
        super().__init__(message)
        self.code=code


def amount(value,*,zero=False):
    try:
        result=Decimal(str(value))
    except (InvalidOperation,ValueError) as error:
        raise LiveError('Bybit 수량·가격 형식 오류') from error
    if not result.is_finite() or result<0 or (result==0 and not zero):
        raise LiveError('Bybit 수량·가격 범위 오류')
    return result


def decimal_text(value):
    return format(value,'f')


def plan_order(signal,limits,instrument,ticker,remaining_loss=None,*,taker=TAKER):
    if instrument.get('symbol')!='BTCUSDT' or instrument.get('contractType')!='LinearPerpetual':
        raise LiveError('BTCUSDT 무기한 계약 대조 실패')
    side=signal['side']
    if side not in (1,-1):
        raise LiveError('주문 방향 대조 실패')
    leverage=amount(limits['leverage'])
    if leverage>amount(instrument['leverageFilter']['maxLeverage']):
        raise LiveError('승인 배율이 거래소 계약 한도를 초과합니다')
    bid,ask=(amount(ticker[key]) for key in ('bid1Price','ask1Price'))
    if bid>ask:
        raise LiveError('호가 스냅샷 대조 실패')
    tick=amount(instrument['priceFilter']['tickSize'])
    reference=(bid+ask)/2
    slip=ENTRY_TOLERANCE*reference
    if ask-bid>slip:
        raise LiveError('호가 차이가 허용 진입 범위를 초과했습니다')
    def rounded(price,direction):
        rounding=ROUND_FLOOR if direction>0 else ROUND_CEILING
        return (price/tick).to_integral_value(rounding=rounding)*tick
    limit=rounded((ask if side==1 else bid)+side*slip,side)
    tp=rounded(reference*(1+side*DISTANCE),side)
    sl=rounded(reference*(1-side*DISTANCE),-side)
    if not (side*(tp-limit)>0 and side*(limit-sl)>0):
        raise LiveError('거래소 호가 단위 적용 후 보호 주문 범위 오류')
    lot=instrument['lotSizeFilter']
    step=amount(lot['qtyStep'])
    high_reference=ask+slip
    # Reserve initial margin, entry fee and the worst-side estimated exit fee.
    initial_margin=high_reference/leverage
    order_cost=initial_margin+(2*high_reference+initial_margin)*taker
    upper=amount(limits['max_margin'])/order_cost
    if remaining_loss is not None:
        marginal=abs(limit-sl)+(limit+sl)*taker
        upper=min(upper,remaining_loss/marginal)
    qty=(min(upper,amount(lot['maxOrderQty']))/step).to_integral_value(rounding=ROUND_FLOOR)*step
    if qty<amount(lot['minOrderQty']) or qty*limit<amount(lot.get('minNotionalValue','0'),zero=True):
        raise LiveError('승인 금액으로 거래소 최소 주문 수량을 충족할 수 없습니다')
    ref='smc-live-'+hashlib.sha256(signal['id'].encode()).hexdigest()[:22]
    return dict(CONTRACT,side='Buy' if side==1 else 'Sell',positionIdx=0,orderType='Limit',
                timeInForce='FOK',price=decimal_text(limit),qty=decimal_text(qty),orderLinkId=ref,
                takeProfit=decimal_text(tp),stopLoss=decimal_text(sl),tpslMode='Full',
                tpTriggerBy='LastPrice',slTriggerBy='LastPrice',tpOrderType='Market',slOrderType='Market')


class Live:
    def __init__(self,path):
        self.api_key=os.getenv('BYBIT_LIVE_KEY','').strip()
        self.secret=os.getenv('BYBIT_LIVE_SECRET','').strip()
        self.db=sqlite3.connect(Path(path).with_name('bybit_live.sqlite3'))
        self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS controls(k TEXT PRIMARY KEY,v TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS orders(
                ref TEXT PRIMARY KEY,signal TEXT NOT NULL,created INTEGER,deadline INTEGER,
                status TEXT NOT NULL,plan TEXT NOT NULL,protect_at INTEGER,exit_ref TEXT,notice TEXT);
        """)
        saved=self.db.execute("SELECT v FROM controls WHERE k='limits'").fetchone()
        self.limits=json.loads(saved[0]) if saved else None
        self.ready=False
        self.taker=TAKER
        self.checked_at=0
        self.reason='실전 API 키 연결 대기'

    @property
    def credentials(self):
        return bool(self.api_key and self.secret)

    def configure(self,config,t):
        if type(config.get('enabled')) is not bool:
            raise LiveError('실전 신규 주문 상태가 필요합니다')
        enabled=config['enabled']
        if enabled:
            leverage=amount(config.get('leverage'))
            margin=amount(config.get('max_margin'))
            if leverage!=int(leverage):
                raise LiveError('레버리지는 정수로 지정하세요')
            daily=amount(config['daily_loss']) if config.get('daily_loss') is not None else None
            executor=config.get('executor','server')
            if executor not in ('server','local'):
                raise LiveError('지원하지 않는 실전 주문 실행 위치입니다')
            limits=dict(enabled=True,leverage=int(leverage),max_margin=decimal_text(margin),
                        daily_loss=decimal_text(daily) if daily is not None else None,approved=t,
                        executor=executor)
        else:
            limits=dict(self.limits or {},enabled=False)
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO controls VALUES('limits',?)",(json.dumps(limits),))
        self.limits=limits
        self.checked_at=0
        self.ready=False

    @property
    def local_executor(self):
        return bool(self.limits and self.limits.get('executor')=='local')

    def local(self):
        return self.db.execute('SELECT * FROM orders WHERE status NOT IN (?,?) ORDER BY created LIMIT 1',
                               FINISHED).fetchone()

    def state(self):
        active=self.local()
        return dict(symbol=CONTRACT['symbol'],credentials=self.credentials,armed=bool(self.limits and self.limits['enabled']),
                    account_ready=self.ready,limits=self.limits,reason=self.reason,last_check=self.checked_at or None,
                    order_attempts=self.db.execute('SELECT count(*) FROM orders').fetchone()[0],
                    active=dict(ref=active['ref'],status=active['status'],created=active['created'],
                                notice=active['notice']) if active else None)

    async def request(self,session,method,path,fields,t,*,signed=True,allow=()):
        payload=urlencode(fields) if method=='GET' else json.dumps(fields,separators=(',',':'))
        headers={'Content-Type':'application/json'}
        if signed:
            if not self.credentials:
                raise LiveError('실전 API 키 연결 대기')
            message=(str(t)+self.api_key+WINDOW+payload).encode()
            signature=hmac.new(self.secret.encode(),message,hashlib.sha256).hexdigest()
            headers.update({'X-BAPI-API-KEY':self.api_key,'X-BAPI-SIGN':signature,
                            'X-BAPI-TIMESTAMP':str(t),'X-BAPI-RECV-WINDOW':WINDOW,'X-BAPI-SIGN-TYPE':'2'})
        query='?'+payload if method=='GET' and payload else ''
        async with session.request(method,URL(BASE+path+query,encoded=True),headers=headers,
                                   data=payload if method=='POST' else None,allow_redirects=False) as response:
            if response.status!=200:
                raise LiveError(f'Bybit 실전 API HTTP {response.status}')
            document=await response.json()
        code=document.get('retCode')
        if code!=0 and code not in allow:
            raise LiveError('Bybit 실전 API 응답 '+str(code if type(code) is int else '형식 오류'),code)
        return document.get('result',{})

    async def preflight(self,client,clock):
        key=await self.request(client,'GET','/v5/user/query-api',{},clock())
        if str(key.get('readOnly'))!='0' or not {'Order','Position'}<=set(key.get('permissions',{}).get('ContractTrade',[])):
            raise LiveError('실전 키의 선물 주문·포지션 권한 확인 필요')
        info=await self.request(client,'GET','/v5/account/info',{},clock())
        if info.get('marginMode')!='ISOLATED_MARGIN':
            raise LiveError('증거금 한도 적용에 격리 마진 계정이 필요합니다')
        rates=await self.request(client,'GET','/v5/account/fee-rate',CONTRACT,clock())
        fee=next((row['takerFeeRate'] for row in rates['list'] if row.get('symbol')=='BTCUSDT'),None)
        self.taker=max(TAKER,amount(fee,zero=True))
        self.ready=True
        self.checked_at=clock()

    async def positions(self,client,clock):
        result=await self.request(client,'GET','/v5/position/list',CONTRACT,clock())
        rows=result['list']
        if len(rows)!=1 or rows[0].get('symbol')!='BTCUSDT' or rows[0].get('positionIdx')!=0:
            raise LiveError('BTCUSDT 단방향 포지션 모드 확인 필요')
        return rows[0]

    async def daily_remaining(self,client,clock,limit):
        if limit is None:
            return None
        t=clock()
        start=t-(t+9*60*MINUTE)%DAY
        fields=dict(CONTRACT,startTime=start,endTime=t,limit=100)
        total=Decimal('0')
        for _ in range(10):
            page=await self.request(client,'GET','/v5/position/closed-pnl',fields,clock())
            for row in page['list']:
                net=Decimal(row['closedPnl'])
                if not net.is_finite():
                    raise LiveError('일일 실현 손익 대조 실패')
                total+=net
            cursor=page.get('nextPageCursor')
            if not cursor:
                return max(Decimal('0'),amount(limit)+min(Decimal('0'),total))
            fields['cursor']=unquote(cursor)
        raise LiveError('일일 실현 손익 범위 대조 필요')

    async def open_position(self,client,signal,clock,permitted):
        limits=self.limits
        if self.local() is not None:
            return
        position=await self.positions(client,clock)
        if amount(position.get('size','0'),zero=True)!=0:
            raise LiveError('기존 BTCUSDT 포지션 대조 필요')
        if str(position.get('autoAddMargin'))!='0':
            raise LiveError('BTCUSDT 자동 증거금 추가를 끈 상태가 필요합니다')
        current=await self.request(client,'GET','/v5/order/realtime',dict(CONTRACT,openOnly=0),clock())
        if current['list']:
            raise LiveError('기존 BTCUSDT 주문 대조 필요')
        instruments=await self.request(client,'GET','/v5/market/instruments-info',CONTRACT,clock(),signed=False)
        ticker=await self.request(client,'GET','/v5/market/tickers',CONTRACT,clock(),signed=False)
        remaining=await self.daily_remaining(client,clock,limits.get('daily_loss'))
        order=plan_order(signal,limits,instruments['list'][0],ticker['list'][0],remaining,taker=self.taker)
        if self.limits is not limits or not permitted():
            raise LiveError('실전 진입 조건 또는 승인 변경')
        if amount(position.get('leverage','0'),zero=True)!=amount(limits['leverage']):
            value=str(limits['leverage'])
            await self.request(client,'POST','/v5/position/set-leverage',
                               dict(CONTRACT,buyLeverage=value,sellLeverage=value),clock(),allow=(110043,))
        t=clock()
        if self.limits is not limits or not permitted():
            raise LiveError('실전 진입 조건 또는 승인 변경')
        if not 0<=t-signal['start']<15000:
            raise LiveError('실전 진입 가능 시각 경과')
        ref=order['orderLinkId']
        with self.db:
            inserted=self.db.execute('INSERT OR IGNORE INTO orders VALUES(?,?,?,?,?,?,NULL,NULL,NULL)',
                                     (ref,signal['id'],t,signal['start']+15*MINUTE,'reserved',json.dumps(order))).rowcount
        if not inserted:
            return
        try:
            result=await self.request(client,'POST','/v5/order/create',order,clock())
        except LiveError as error:
            if error.code in (10001,110004,110007):
                self.update(ref,status='not_filled',notice='거래소 주문 거부')
            raise
        if result.get('orderLinkId')!=ref:
            raise LiveError('실전 접수 응답 대조 대기')
        self.update(ref,status='submitted')

    def update(self,ref,**changes):
        with self.db:
            self.db.execute('UPDATE orders SET '+','.join(f'{key}=?' for key in changes)+' WHERE ref=?',
                            (*changes.values(),ref))

    async def get_order(self,client,ref,clock):
        fields=dict(CONTRACT,orderLinkId=ref)
        current=await self.request(client,'GET','/v5/order/realtime',fields,clock())
        if not current['list']:
            current=await self.request(client,'GET','/v5/order/history',fields,clock())
        matches=[row for row in current['list'] if row.get('symbol')=='BTCUSDT' and row.get('orderLinkId')==ref]
        return matches[0] if len(matches)==1 else None

    async def exit_position(self,client,local,side,size,clock,reason):
        ref=local['ref']
        if local['exit_ref']:
            self.reason='축소 주문 거래소 대조 대기'
            return
        suffix=ref[:27]+'-exit'
        self.update(ref,exit_ref=suffix,notice=reason,status='exiting')
        fields=dict(CONTRACT,side='Sell' if side=='Buy' else 'Buy',positionIdx=0,
                    qty=decimal_text(size),orderType='Market',reduceOnly=True,orderLinkId=suffix)
        await self.request(client,'POST','/v5/order/create',fields,clock())

    async def reconcile(self,client,clock):
        local=self.local()
        if local is None:
            return
        ref=local['ref']
        order=await self.get_order(client,ref,clock)
        if order is None:
            self.reason='실전 주문 접수 대조 대기'
            return
        plan=json.loads(local['plan'])
        if order.get('side')!=plan['side'] or amount(order['qty'])!=amount(plan['qty']):
            raise LiveError('실전 주문 수량·방향 대조 실패')
        filled=amount(order.get('cumExecQty','0') or '0',zero=True)
        position=await self.positions(client,clock)
        size=amount(position.get('size','0'),zero=True)
        if not size:
            if order['orderStatus'] in NO_FILL and not filled:
                self.update(ref,status='not_filled')
            elif (filled and order['orderStatus'] in NO_FILL|{'Filled'}
                  and (clock()-local['created']>=10000 or local['status'] in ('protected','exiting'))):
                self.update(ref,status='closed')
            return
        if position.get('side')!=plan['side'] or size>filled:
            raise LiveError('실전 포지션 소유 및 수량 대조 필요')
        protected=all(amount(position.get(k) or '0',zero=True)==amount(plan[k])
                      for k in ('takeProfit','stopLoss'))
        if local['exit_ref']:
            self.reason='실전 축소 주문 이후 잔여 포지션 대조 대기'
            return
        if not protected:
            t=clock()
            if local['protect_at'] is None:
                self.update(ref,protect_at=t,notice='거래소 보호주문 대조 중',status='protecting')
                fields=dict(CONTRACT,positionIdx=0,tpslMode='Full',takeProfit=plan['takeProfit'],
                            stopLoss=plan['stopLoss'],tpTriggerBy='LastPrice',slTriggerBy='LastPrice')
                await self.request(client,'POST','/v5/position/trading-stop',fields,clock(),allow=(34040,))
            elif t-local['protect_at']>=8000:
                await self.exit_position(client,local,plan['side'],size,clock,'보호주문 미확인 축소')
        elif clock()>=local['deadline']:
            await self.exit_position(client,local,plan['side'],size,clock,'15분 평가 종료 축소')
        else:
            self.update(ref,status='protected',notice='거래소 TP·SL 대조 완료')
            self.reason='보호주문 확인 · 실전 포지션 관리 중'

    async def tick(self,client,paper,clock,*,permitted,demo_verified):
        if not self.credentials:
            self.reason='실전 API 키 연결 대기'
            return
        if self.local() is not None:
            await self.reconcile(client,clock)
            return
        if not (self.limits and self.limits['enabled']):
            self.reason='실전 신규 주문 OFF'
            return
        t=clock()
        if not self.ready or t-self.checked_at>=300000:
            await self.preflight(client,clock)
        if not demo_verified:
            self.reason='Bybit 데모 체결·보호주문·재시작 대조 대기'
            return
        if paper.rates<float(self.taker):
            self.reason='실전 수수료 반영 통합 성과 재계산 대기'
            return
        selected=paper.active()
        t=clock()
        if not (paper.enabled and self.ready and permitted() and selected
                and selected['at']>=self.limits['approved'] and 0<=t-selected['start']<15000):
            self.reason='통합 성과 통과 전략의 새 실전 진입 대기'
            return
        verdict=next((row for row in paper.board if row['eligible'] and
                      (row['engine'],row['tf'],row['side'])==(selected['engine'],selected['tf'],selected['side'])),None)
        if verdict is None:
            self.reason='최신 통합 성과 진입 조건 대기'
            return
        def still_permitted():
            return permitted() and any(row['eligible'] and
                (row['engine'],row['tf'],row['side'])==(selected['engine'],selected['tf'],selected['side'])
                for row in paper.board)
        await self.open_position(client,selected,clock,still_permitted)
