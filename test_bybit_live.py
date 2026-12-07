import asyncio
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

import bybit_live


INSTRUMENT=dict(symbol='BTCUSDT',contractType='LinearPerpetual',
                leverageFilter=dict(maxLeverage='100'),
                priceFilter=dict(tickSize='.1'),
                lotSizeFilter=dict(qtyStep='.001',maxOrderQty='100',minOrderQty='.001',minNotionalValue='5'))
TICKER=dict(bid1Price='47000.2',ask1Price='47000.3')
SIGNAL=dict(id='verified-1',engine='xgb_live',side=1,tf=3,start=100000,at=99000)
APPROVAL=dict(enabled=True,leverage=50,max_margin=10,daily_loss=None)


def account(size='0',**fields):
    return dict(list=[dict(dict(symbol='BTCUSDT',positionIdx=0,leverage='50',size=size,autoAddMargin=0),**fields)])


class LiveTests(unittest.IsolatedAsyncioTestCase):
    def test_bounded_fill_or_kill_with_exchange_protection(self):
        for side in (1,-1):
            fee=Decimal('.0007')
            order=bybit_live.plan_order(dict(SIGNAL,side=side),APPROVAL,INSTRUMENT,TICKER,taker=fee)
            price,tp,sl=map(Decimal,(order['price'],order['takeProfit'],order['stopLoss']))
            self.assertEqual((order['symbol'],order['timeInForce'],order['tpslMode']),('BTCUSDT','FOK','Full'))
            self.assertGreater(side*(tp-price),0)
            self.assertGreater(side*(price-sl),0)
            value=Decimal(order['qty'])*price
            self.assertLessEqual(value/50+(2*value+value/50)*fee,10)

    async def test_market_write_waits_for_demo_and_performance(self):
        with TemporaryDirectory() as root:
            live=bybit_live.Live(Path(root)/'smc.sqlite3')
            with closing(live.db):
                live.api_key=live.secret='test'
                live.configure(APPROVAL,98000)
                live.ready=True
                live.checked_at=100000
                live.request=AsyncMock()
                paper=SimpleNamespace(enabled=True,active=lambda:SIGNAL,board=[],rates=.00055)
                await live.tick(None,paper,lambda:101000,permitted=lambda:True,demo_verified=False)
                self.assertIn('데모',live.reason)
                await live.tick(None,paper,lambda:101000,permitted=lambda:True,demo_verified=True)
                self.assertIn('성과',live.reason)
                live.taker=Decimal('.0007')
                await live.tick(None,paper,lambda:101000,permitted=lambda:True,demo_verified=True)
                self.assertIn('수수료',live.reason)
                live.request.assert_not_called()

    async def test_unknown_submission_retains_original_reference_and_cannot_duplicate(self):
        with TemporaryDirectory() as root:
            live=bybit_live.Live(Path(root)/'smc.sqlite3')
            with closing(live.db):
                live.configure(APPROVAL,98000)
                live.request=AsyncMock(side_effect=[account(),{'list':[]},{'list':[INSTRUMENT]},
                                                   {'list':[TICKER]},asyncio.TimeoutError()])
                with self.assertRaises(asyncio.TimeoutError):
                    await live.open_position(None,SIGNAL,lambda:101000,lambda:True)
                self.assertEqual(live.local()['status'],'reserved')
                await live.open_position(None,SIGNAL,lambda:102000,lambda:True)
                self.assertEqual(sum(call.args[1]=='POST' for call in live.request.call_args_list),1)

    async def test_order_reconciliation_confirms_exchange_protection_before_holding(self):
        with TemporaryDirectory() as root:
            live=bybit_live.Live(Path(root)/'smc.sqlite3')
            with closing(live.db):
                live.configure(APPROVAL,98000)
                plan=bybit_live.plan_order(SIGNAL,APPROVAL,INSTRUMENT,TICKER)
                ref=plan['orderLinkId']
                fill=dict(symbol='BTCUSDT',orderLinkId=ref,side='Buy',qty=plan['qty'],
                          cumExecQty=plan['qty'],orderStatus='Filled')
                live.request=AsyncMock(side_effect=[account(),{'list':[]},{'list':[INSTRUMENT]},
                    {'list':[TICKER]},{'orderLinkId':ref},{'list':[fill]},
                    account(plan['qty'],side='Buy',takeProfit=plan['takeProfit'],stopLoss=plan['stopLoss'])])
                await live.open_position(None,SIGNAL,lambda:101000,lambda:True)
                await live.reconcile(None,lambda:104000)
                self.assertEqual(live.local()['status'],'protected')
