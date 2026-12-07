import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import rf_alerts
import app


class RandomForestAlertTests(unittest.IsolatedAsyncioTestCase):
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
        self.assertEqual([button['copy_text']['text'] for button in payload['reply_markup']['inline_keyboard'][0]],
                         ['100.00','104.00','96.00'])

    async def test_disabling_during_computation_drops_signal(self):
        step = 3 * rf_alerts.MINUTE
        close, now = 200*step, 200*step+20000
        rows = [dict(s=s,o=100,h=101,l=99,c=100,v=2) for s in range(close-90*step,close,step)]
        alert = rf_alerts.Alerts(close-step)
        engine = SimpleNamespace(telegram=True, research_alerts={'rf':True}, connected=True, ack=True,
                                 last=now, queue_research=Mock(), contiguous=lambda tf,cut,n: rows if tf==3 else [])

        def calculate(frames):
            engine.research_alerts['rf'] = False
            alert.since = now
            return {'3': {'s':close-step}}

        with patch.object(rf_alerts,'calculate',side_effect=calculate):
            await alert.tick(engine,lambda:now,lambda s,tf:'')
        engine.queue_research.assert_not_called()
