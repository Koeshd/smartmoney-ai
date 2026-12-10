import math
import os
import shutil
import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import rf_alerts
import app
import operations


class RandomForestAlertTests(unittest.IsolatedAsyncioTestCase):
    def test_timeframe_filter_preserves_evaluation(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT)')
        e=SimpleNamespace(db=db,telegram=True,research_alerts={'rf':True},queue_research=Mock(return_value=1))
        minute=rf_alerts.MINUTE
        alert=rf_alerts.Alerts(0)
        alert.set_notification_frames((1,5),at=minute)
        for tf in (1,3,5):
            stamp=(30-tf)*minute
            alert._observe(e,tf,dict(s=stamp,c=100),
                           dict(s=stamp,side=1,entry=100,tp=102,sl=98,probability=.7),30*minute+1000,lambda *_:'')
        self.assertEqual([call.args[1].splitlines()[0].split(' · ')[-1]
                          for call in e.queue_research.call_args_list],['1분','5분'])
        observed=db.execute("SELECT count(*) FROM meta922 WHERE k LIKE 'ops_rf:%'").fetchone()[0]
        self.assertEqual(observed,3)

    def test_cloud_filter_alert_is_marked(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT)')
        e=SimpleNamespace(db=db,telegram=True,research_alerts={'rf':True},queue_research=Mock(return_value=1))
        minute=rf_alerts.MINUTE
        alert=rf_alerts.Alerts(0)
        for stamp,agree in ((29*minute,True),(30*minute,False)):
            alert._observe(e,1,dict(s=stamp,c=100),dict(s=stamp,side=-1,entry=100,tp=98,sl=102,probability=.7),
                           stamp+minute+1000,lambda *_:'',cloud_filter=agree)
        first,second=(call.args[1] for call in e.queue_research.call_args_list)
        self.assertTrue(first.startswith('🔴 SHORT (숏) · BTCUSDT · 1분\n⭐⭐⭐ 구름 필터 일치 ⭐⭐⭐\n'))
        self.assertNotIn('구름 필터',second)
        self.assertIn('\n신호 ID ',first)
        shown=app.telegram_payload('fixture',app.RESEARCH_ALERT_PREFIX['rf']+first)['text']
        self.assertTrue(shown.startswith('<b>⭐ 구름 필터 · 🔴 SHORT (숏) · BTCUSDT · 1분</b>\n⚡ 랜덤 포레스트 · 모의 연구\n\n☁️ 선행 구름도 같은 방향'))
        self.assertNotIn('⭐⭐⭐',shown)
        self.assertIn('손절가  <code>102.00</code>',shown)
        plain=app.telegram_payload('fixture',app.RESEARCH_ALERT_PREFIX['rf']+second)['text']
        self.assertTrue(plain.startswith('<b>🔴 SHORT (숏) · BTCUSDT · 1분</b>\n⚡ 랜덤 포레스트 · 모의 연구'))
        self.assertIsNotNone(rf_alerts.ALERT_HEADING.fullmatch(first.splitlines()[0]))

    async def test_direct_confirmation_skips_grace_but_recovery_does_not(self):
        close=200*rf_alerts.MINUTE
        stamp=close-rf_alerts.MINUTE
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        rows=[dict(s=s,o=100,h=101,l=99,c=100,v=2,source='aggregate')
              for s in range(close-90*rf_alerts.MINUTE,close,rf_alerts.MINUTE)]
        engine=SimpleNamespace(telegram=True,research_alerts={'rf':True},connected=True,ack=True,
                               last=close,db=db,contiguous=lambda tf,cut,n:rows if (tf,cut)==(1,close) else [])
        alert=rf_alerts.Alerts(close-rf_alerts.MINUTE)
        with patch.object(rf_alerts,'calculate',return_value={'1':None}) as model:
            await alert.tick(engine,lambda:close+1000,lambda *_:'')
            model.assert_not_called()
            rows[-1]['source']='ws'
            await alert.tick(engine,lambda:close+1000,lambda *_:'')
            self.assertEqual(alert.checked,{1:stamp})
            self.assertEqual(alert.checked_after_ms,{1:1000})
            model.assert_called_once()

            repaired=rf_alerts.Alerts(close-rf_alerts.MINUTE)
            rows[-1]['source']='aggregate'
            await repaired.tick(engine,lambda:close+rf_alerts.RECOVERY_GRACE_MS,lambda *_:'')
            self.assertEqual(repaired.checked,{1:stamp})
            self.assertEqual(model.call_count,2)

    async def test_only_new_confirmed_signal_is_queued_once(self):
        step = 3 * rf_alerts.MINUTE
        close = 200 * step
        stamp = close - step
        now = close + 20000
        rows = [dict(s=s,o=100,h=101,l=99,c=100,v=2) for s in range(close-90*step,close,step)]
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT)')
        enqueue = Mock(return_value=1)
        engine = SimpleNamespace(telegram=True, research_alerts={'rf': True}, connected=True, ack=True,
                                 last=now, db=db, queue_research=enqueue,
                                 contiguous=lambda tf,cut,n: rows if tf==3 and cut==close else [])
        candidate = dict(s=stamp,side=1,entry=100,tp=104,sl=96,probability=.72)
        with patch.object(rf_alerts,'calculate',return_value={'3':candidate}) as model:
            starting = rf_alerts.Alerts(close)
            await starting.tick(engine,lambda:now,lambda s,tf:'16:00 KST')
            model.assert_not_called()

            live = rf_alerts.Alerts(close-step)
            await live.tick(engine,lambda:now,lambda s,tf:'16:00 KST')
            await live.tick(engine,lambda:now,lambda s,tf:'16:00 KST')
            model.assert_called_once()
            await rf_alerts.Alerts(close-step).tick(engine,lambda:now,lambda s,tf:'16:00 KST')
        enqueue.assert_called_once()
        kind, message = enqueue.call_args.args
        self.assertEqual(kind,'rf')
        self.assertTrue(message.startswith('🟢 LONG (롱) · BTCUSDT · 3분\n'))
        self.assertIn('📍 진입가 100.00',message)
        self.assertIn('🎯 목표가 104.00',message)
        self.assertIn('🛑 손절가 96.00',message)
        payload=app.telegram_payload('fixture',app.RESEARCH_ALERT_PREFIX[kind]+message)
        self.assertTrue(payload['text'].startswith('<b>🟢 LONG (롱) · BTCUSDT · 3분</b>\n⚡ 랜덤 포레스트 · 모의 연구'))
        self.assertEqual(payload['parse_mode'],'HTML')
        self.assertIn('목표가  <code>104.00</code> · +200.00%',payload['text'])
        self.assertIn('손절가  <code>96.00</code> · -200.00%',payload['text'])
        self.assertIn('50배 예상 ROE · 수수료·펀딩 제외',payload['text'])
        self.assertEqual([button['copy_text']['text'] for button in payload['reply_markup']['inline_keyboard'][0]],
                         ['100.00','104.00','96.00'])

    def test_telegram_short_shows_signed_roe_on_each_target(self):
        message=(app.RESEARCH_ALERT_PREFIX['xgb']+'▼ 고점 반전(숏)\n📍 진입가 2,000.00\n'
                 '🛑 손절가 2,010.00\n1차 목표가 1,990.00\n2차 목표가 1,980.00\n'
                 '3차 목표\n🎯 목표가 1,970.00')
        payload=app.telegram_payload('fixture',message)
        for line in ('손절가  <code>2010.00</code> · -25.00%', '1차 목표가 1,990.00 · +25.00%',
                     '2차 목표가 1,980.00 · +50.00%', '목표가  <code>1970.00</code> · +75.00%'):
            self.assertIn(line,payload['text'])
        self.assertEqual([b['copy_text']['text'] for b in payload['reply_markup']['inline_keyboard'][0]],
                         ['2000.00','1970.00','2010.00'])

    async def test_disabling_during_computation_keeps_evaluation_without_alert(self):
        step = 3 * rf_alerts.MINUTE
        close, now = 200*step, 200*step+20000
        rows = [dict(s=s,o=100,h=101,l=99,c=100,v=2) for s in range(close-90*step,close,step)]
        alert = rf_alerts.Alerts(close-step)
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT)')
        engine = SimpleNamespace(telegram=True, research_alerts={'rf':True}, connected=True, ack=True,
                                 last=now, db=db, queue_research=Mock(), contiguous=lambda tf,cut,n: rows if tf==3 else [])

        def calculate(frames, anchors, *, cloud_trial=False):
            engine.research_alerts['rf'] = False
            alert.notify_since = now
            return {'3': dict(s=close-step,side=-1,entry=100,tp=99,sl=102,probability=.71)}

        with patch.object(rf_alerts,'calculate',side_effect=calculate):
            await alert.tick(engine,lambda:now,lambda s,tf:'')
        engine.queue_research.assert_not_called()
        self.assertEqual(db.execute("SELECT count(*) FROM meta922 WHERE k LIKE 'ops_rf:%'").fetchone()[0],1)

    async def test_auto_anchor_waits_for_evidence_switches_and_notifies_once(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT)')
        review_at=800*rf_alerts.MINUTE
        rows=[dict(s=s,o=100,h=101,l=99,c=100,v=2)
              for s in range(review_at-750*60000,review_at-60000,60000)]
        e=SimpleNamespace(db=db,telegram=True,research_alerts={'rf':True},
                          rows=lambda tf,cut,n:rows if tf==1 else [],queue_research=Mock(return_value=1))
        alert=rf_alerts.Alerts(0)
        alert.set_auto_anchor(e,True,1)
        base=[dict(n=20,wins=10,pnl=1),dict(n=20,wins=11,pnl=1)]
        mfi=[dict(n=20,wins=12,pnl=2),dict(n=20,wins=13,pnl=2)]
        unstable=[dict(n=20,wins=11,pnl=2),dict(n=20,wins=10,pnl=2)]
        scarce=[dict(n=3,wins=3,pnl=2),dict(n=3,wins=3,pnl=2)]
        window=dict(fit_start=1,holdout_start=review_at//2,end=review_at-60000,
                    candidates={'RSI':base,'MFI':mfi,'스토캐스틱':unstable,'표준점수':scarce})
        with patch.object(rf_alerts,'compare_anchors',return_value={'1':window}):
            await alert.review_anchors(e,lambda:review_at)
            review=alert.anchor_review[1]
            self.assertEqual((review['status'],review['fit_pick'],review['selected']),('promoted','MFI','MFI'))
            self.assertEqual(review['candidates']['MFI']['holdout'],dict(n=20,wins=13,win=.65,mean=.001))
            self.assertIsNone(review['candidates']['표준점수']['holdout']['win'])
            await alert.review_anchors(e,lambda:review_at+1000)
        self.assertEqual(alert.anchor_for(1,review_at),'RSI')
        self.assertEqual(alert.anchor_for(1,review_at+60000),'MFI')
        e.queue_research.assert_called_once()
        self.assertIn('RSI → MFI',e.queue_research.call_args.args[1])
        self.assertIn('독립 검증 모의 승률 65.0% · 20건',e.queue_research.call_args.args[1])
        restored=rf_alerts.Alerts(review_at)
        restored.load_anchors(db)
        self.assertTrue(restored.auto_anchor)
        self.assertEqual(restored.anchor_for(1),'MFI')
        self.assertEqual(restored.anchor_validated_end,{1:window['end']})
        restored.set_auto_anchor(e,False,review_at+1000)
        self.assertIn('MFI → RSI',e.queue_research.call_args.args[1])
        self.assertEqual(restored.anchor_for(1),'RSI')

    def test_anchor_holdout_can_reject_fit_leader_without_selecting_runner_up(self):
        window=dict(fit_start=1,holdout_start=200,end=400,candidates={
            'RSI':[dict(n=20,wins=10,pnl=1),dict(n=20,wins=10,pnl=1)],
            'MFI':[dict(n=20,wins=16,pnl=2),dict(n=20,wins=9,pnl=2)],
            '표준점수':[dict(n=20,wins=14,pnl=2),dict(n=20,wins=18,pnl=3)],
        })
        result=rf_alerts.anchor_review(window,'RSI',450,0)
        self.assertEqual((result['fit_pick'],result['selected'],result['status']),('MFI','RSI','holdout_failed'))
        self.assertEqual(result['validated_end'],400)
        window['candidates']['MFI'][1]['wins']=18
        later=rf_alerts.anchor_review(window,'RSI',460,result['validated_end'])
        self.assertEqual((later['status'],later['selected']),('holdout_reused','RSI'))
        window.update(fit_start=201,holdout_start=400,end=600)
        fresh=rf_alerts.anchor_review(window,'RSI',610,result['validated_end'])
        self.assertEqual((fresh['status'],fresh['selected']),('promoted','MFI'))

    @unittest.skipUnless(shutil.which(os.environ.get('RF_NODE','node')), 'Node.js is unavailable')
    def test_later_candles_do_not_change_anchor_fit_outcomes_in_js(self):
        step=rf_alerts.MINUTE
        bars=[]
        for i in range(1400):
            close=100+6*math.sin(i/9)+2*math.sin(i/2.21)
            opening=bars[-1]['c'] if bars else close
            bars.append(dict(s=i*step,o=opening,h=max(opening,close)+.2,
                             l=min(opening,close)-.2,c=close,v=20+i%7))
        changed=[dict(row) for row in bars]
        boundary=840
        for i in range(boundary,len(changed)):
            close=100+8*math.cos(i/3.13)+3*math.sin(i/7.31)
            opening=changed[i-1]['c']
            changed[i].update(o=opening,h=max(opening,close)+.2,l=min(opening,close)-.2,c=close)
        original=rf_alerts.compare_anchors({1:bars})['1']
        modified=rf_alerts.compare_anchors({1:changed})['1']
        self.assertEqual(original['holdout_start'],boundary*step)
        original_fit={anchor:periods[0] for anchor,periods in original['candidates'].items()}
        modified_fit={anchor:periods[0] for anchor,periods in modified['candidates'].items()}
        self.assertEqual(original_fit,modified_fit)
        self.assertGreater(original_fit['RSI']['n'],0)
        self.assertNotEqual(original['candidates']['RSI'][1],modified['candidates']['RSI'][1])

    def test_old_alerts_use_verified_observation_times(self):
        db=sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript("CREATE TABLE meta922(k TEXT PRIMARY KEY,v TEXT);"
                         "CREATE TABLE outbox(id INTEGER PRIMARY KEY,at INTEGER,msg TEXT,status TEXT)")
        close=1200*rf_alerts.MINUTE
        at=close+2000
        stamp=close-rf_alerts.MINUTE
        prefix=app.RESEARCH_ALERT_PREFIX['rf']
        body=prefix+'🟢 LONG (롱) · BTCUSDT · 1분\n'+app.alert_time(stamp,1)+' · 확정봉'
        db.executemany('INSERT INTO outbox(at,msg,status) VALUES(?,?,?)',
                       [(at,body,'sent'),(at+60000,body,'sent')])
        records, alerts=rf_alerts.evaluation_records(db,close-60000,close+120000,prefix,app.alert_time)
        self.assertEqual(records,[rf_alerts.observation(stamp,1,1,at)])
        self.assertEqual(alerts,{f'rf-{stamp}-1-1':'sent'})
        first=close+60000
        prices={s:dict(s=s,o=100,h=100.4,l=100,c=100.2) for s in range(first,first+900000,60000)}
        board,trace=operations.report(records,prices,first+900000)
        self.assertEqual((board[0]['engine'],board[0]['tp'],trace[0]['outcome']['start']),('rf_1',1,first))
