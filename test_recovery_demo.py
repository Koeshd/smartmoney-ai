import asyncio
from contextlib import closing
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock

import bybit_demo
import recovery_audit


INSTRUMENT = dict(symbol='BTCUSDT',contractType='LinearPerpetual',
                  priceFilter=dict(tickSize='0.1'),
                  lotSizeFilter=dict(qtyStep='0.001',minOrderQty='0.001',
                                     maxOrderQty='10',minNotionalValue='5'))
SIGNAL = dict(id='BTC-123',side=1,lim=50000.03,tp=50150.08,sl=49850.02,expiry=5000)


class DemoTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_readback_shape_can_record_demo_restart_verification(self):
        with tempfile.TemporaryDirectory() as root:
            ledger=bybit_demo.DemoLedger(root,500)
            ledger.cap='100'
            fields=bybit_demo.order_fields(SIGNAL,'0.001',INSTRUMENT,Decimal('100'))
            ref=fields['orderLinkId']
            order=dict(symbol='BTCUSDT',orderLinkId=ref,side='Buy',qty='0.001',
                       cumExecQty='0.001',avgPrice='50000',orderStatus='Filled')
            position=dict(size='0.001',side='Buy',takeProfit=fields['takeProfit'],stopLoss=fields['stopLoss'])
            ledger.request=AsyncMock(side_effect=[
                {'list':[INSTRUMENT]},{'list':[]},{'list':[]},{'orderLinkId':ref},
                {'list':[dict(order,cumFeeDetail={'USDT':'0.0275'})]},{'list':[position]},
            ])
            with closing(ledger.connect()) as db:
                result=await ledger.create(db,None,SIGNAL,'0.001',lambda:1000)
                self.assertTrue(result['protection'])
                self.assertEqual(result['fees'],{'USDT':'0.0275'})
            self.assertFalse(bybit_demo.verified_recovery(root))
            reopened=bybit_demo.DemoLedger(root,1500)
            reopened.request=AsyncMock(side_effect=[{'list':[order]},{'list':[position]}])
            with closing(reopened.connect()) as db:
                await reopened.reconcile(db,None,ref,lambda:1600)
            self.assertTrue(bybit_demo.verified_recovery(root))

    async def test_unprotected_readback_does_not_verify_restart(self):
        with tempfile.TemporaryDirectory() as root:
            ledger=bybit_demo.DemoLedger(root,1500)
            fields=bybit_demo.order_fields(SIGNAL,'0.001',INSTRUMENT,Decimal('100'))
            ref=fields['orderLinkId']
            order=dict(symbol='BTCUSDT',orderLinkId=ref,side='Buy',qty='0.001',
                       cumExecQty='0.001',avgPrice='50000',orderStatus='Filled')
            ledger.request=AsyncMock(side_effect=[{'list':[order]},{'list':[]}])
            with closing(ledger.connect()) as db:
                with db:
                    db.execute("INSERT INTO orders VALUES(?,?,?,?,?,NULL)",
                               (ref,SIGNAL['id'],'Filled',900,json.dumps(fields)))
                    db.execute("INSERT INTO verification VALUES(?,?,0)",(ref,1000))
                await ledger.reconcile(db,None,ref,lambda:1600)
            self.assertFalse(bybit_demo.verified_recovery(root))

    def test_only_unique_full_closure_is_accounted(self):
        row=dict(symbol='BTCUSDT',side='Sell',execType='Trade',closedSize='0.001',
                 avgEntryPrice='50000',avgExitPrice='50150',openFee='0.0275',closeFee='0.0275825',
                 closedPnl='0.0949175',createdTime='1200',updatedTime='1210')
        def match(rows):
            return bybit_demo.matched_closure(rows,{'side':'Buy'},Decimal('.001'),'50000','0.0275',1000,1500)
        self.assertEqual(match([row])['net'],'0.0949175')
        self.assertIsNone(match([row,dict(row)]))
        self.assertIsNone(match([dict(row,closedSize='0.0005')]))

    def test_bracket_prices_align_to_ticks_without_widening_stop(self):
        fields=bybit_demo.order_fields(SIGNAL,'0.001',INSTRUMENT,Decimal('100'))
        self.assertEqual((fields['price'],fields['takeProfit'],fields['stopLoss']),
                         ('50000.0','50150.0','49850.1'))
        self.assertEqual(fields['tpslMode'],'Full')
        self.assertTrue(fields['orderLinkId'].startswith('smc-demo-'))
        with self.assertRaises(bybit_demo.DemoError):
            bybit_demo.order_fields(SIGNAL,'0.01',INSTRUMENT,Decimal('100'))

    async def test_submit_timeout_reserves_order_and_retry_only_reconciles(self):
        with tempfile.TemporaryDirectory() as root:
            ledger=bybit_demo.DemoLedger(root)
            ledger.cap='100'
            request=AsyncMock(side_effect=[{'list':[INSTRUMENT]},{'list':[]},{'list':[]},
                                           asyncio.TimeoutError(),{'list':[INSTRUMENT]},
                                           {'list':[]},{'list':[]}])
            ledger.request=request
            with closing(ledger.connect()) as db:
                with self.assertRaises(asyncio.TimeoutError):
                    await ledger.create(db,None,SIGNAL,'0.001',lambda:1000)
                ref=db.execute('SELECT ref FROM orders').fetchone()[0]
                result=await ledger.create(db,None,SIGNAL,'0.001',lambda:1001)
            self.assertEqual(result,dict(ref=ref,status='거래소 확인 대기'))
            self.assertEqual(sum(call.args[1]=='POST' for call in request.call_args_list),1)

    async def test_reconcile_checks_partial_fill_and_protection(self):
        with tempfile.TemporaryDirectory() as root:
            ledger=bybit_demo.DemoLedger(root)
            ledger.cap='100'
            fields=bybit_demo.order_fields(SIGNAL,'0.001',INSTRUMENT,Decimal('100'))
            ref=fields['orderLinkId']
            ledger.request=AsyncMock(side_effect=[
                {'list':[INSTRUMENT]},{'list':[]},{'list':[]},{'orderLinkId':ref},
                {'list':[dict(symbol='BTCUSDT',orderLinkId=ref,side='Buy',qty='0.001',
                              cumExecQty='0.0005',avgPrice='50000',orderStatus='PartiallyFilled')]},
                {'list':[dict(size='0.0005',side='Buy',takeProfit='50150.0',stopLoss='0')]}
            ])
            with closing(ledger.connect()) as db:
                result=await ledger.create(db,None,SIGNAL,'0.001',lambda:1000)
            self.assertEqual((result['status'],result['filled'],result['protection']),
                             ('PartiallyFilled','0.0005',False))


class RecoveryAuditTests(unittest.TestCase):
    def test_backup_contains_committed_wal_and_position_validation(self):
        with tempfile.TemporaryDirectory() as root:
            source=Path(root)/'paper.sqlite3'
            destination=Path(root)/'backup.sqlite3'
            with closing(sqlite3.connect(source)) as db:
                db.row_factory=sqlite3.Row
                db.execute('PRAGMA journal_mode=WAL')
                db.executescript('CREATE TABLE orders(id,status,qty,remain,realized,entry); CREATE TABLE pnl(oid,net);')
                db.execute("INSERT INTO orders VALUES('pos','open',2,1,-1,100)")
                db.commit()
                self.assertIn('대조 필요', recovery_audit.paper_ledger(db))
                db.execute("INSERT INTO pnl VALUES('pos',-1)")
                db.commit()
                recovery_audit.backup(source,destination)
                self.assertEqual(recovery_audit.paper_ledger(db),'')
            with closing(sqlite3.connect(destination)) as restored:
                self.assertEqual(restored.execute('SELECT net FROM pnl').fetchone()[0],-1)
