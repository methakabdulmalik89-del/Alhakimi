import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch
import scanner as s


class ZoneTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        p = patch.object(s, 'STATE', Path(folder.name) / 'state.json')
        p.start()
        self.addCleanup(p.stop)
        self.key = s.zone_key('token', 'chat', 'BTC-USDT')

    def sequence(self, readings):
        return [s.observe_zone(s.load_state(), self.key, s.signal(x)) for x in readings]

    def test_long_exit_and_reentry(self):
        self.assertEqual(self.sequence([10, 5, 4, 0, 5, 5.0001, 5]),
                         [False, True, False, False, False, False, True])

    def test_short_exit_and_reentry(self):
        self.assertEqual(self.sequence([95, 98, 99, 100, 98, 97.9999, 98]),
                         [False, True, False, False, False, False, True])

    def test_same_hour_reentry_and_multiday_restart(self):
        with patch.object(s, 'now_ms', return_value=s.HOUR):
            self.assertEqual(self.sequence([4, 6, 4]), [True, False, True])
        with patch.object(s, 'now_ms', return_value=100*s.HOUR):
            self.assertEqual(self.sequence([4, 5, 6, 4]), [False, False, False, True])

    def test_direct_zone_switch(self):
        self.assertEqual(self.sequence([4, 99, 98, 5]), [True, True, False, True])

    def test_symbols_independent(self):
        other = s.zone_key('token', 'chat', 'ETH-USDT')
        self.assertTrue(s.observe_zone(s.load_state(), self.key, 'LONG'))
        self.assertTrue(s.observe_zone(s.load_state(), other, 'LONG'))
        self.assertFalse(s.observe_zone(s.load_state(), self.key, 'LONG'))
        s.observe_zone(s.load_state(), other, None)
        self.assertFalse(s.observe_zone(s.load_state(), self.key, 'LONG'))

    def test_legacy_state_rejected(self):
        s.STATE.write_text(json.dumps({'old-hmac': s.HOUR}))
        with self.assertRaises(ValueError):
            s.load_state()

    def test_failed_save_never_queues(self):
        state = {}
        with patch.object(s, 'save_state', side_effect=OSError('disk')):
            with self.assertRaises(OSError):
                s.observe_zone(state, self.key, 'LONG')
        self.assertEqual(state, {})

    def test_live_scans_persist_and_audit_does_not_rearm(self):
        def market(path, **params):
            if path.endswith('/contracts'):
                return [dict(symbol='BTC-USDT', status=1, currency='USDT')]
            if path.endswith('/tradingSchedule'):
                return []
            if path.endswith('/ticker'):
                return [dict(symbol='BTC-USDT', quoteVolume='1000')]
            raise AssertionError(path)
        with patch.dict(os.environ, TELEGRAM_BOT_TOKEN='token', TELEGRAM_CHAT_ID='chat'), \
             patch.object(s, 'bingx', side_effect=market), patch.object(s, 'load_history', return_value={}), \
             patch.object(s, 'scan_one') as scan, patch.object(s, 'deliver', return_value='sent') as send, \
             redirect_stdout(io.StringIO()):
            for i, (mode, value, expected) in enumerate([
                ('live',4,1), ('live',3,1), ('audit',50,1), ('live',4,1),
                ('live',6,1), ('live',4,2), ('live',99,3), ('live',98,3),
                ('live',97,3), ('live',99,4)]):
                with patch.dict(os.environ, MODE=mode):
                    scan.return_value = (i*s.HOUR,'100',value,200,3601,10)
                    self.assertEqual(s.main(),0)
                    self.assertEqual(send.call_count,expected)

    def test_invalid_scan_does_not_rearm(self):
        self.assertTrue(s.observe_zone(s.load_state(), self.key, 'SHORT'))
        # Failed scan has no valid observation and must leave the stored zone unchanged.
        def market(path, **params):
            if path.endswith('/contracts'):
                return [dict(symbol='BTC-USDT',status=1,currency='USDT')]
            if path.endswith('/tradingSchedule'): return []
            if path.endswith('/ticker'): return [dict(symbol='BTC-USDT',quoteVolume='1000')]
            raise AssertionError(path)
        with patch.dict(os.environ, MODE='live', TELEGRAM_BOT_TOKEN='token', TELEGRAM_CHAT_ID='chat'), \
             patch.object(s,'bingx',side_effect=market), patch.object(s,'load_history',return_value={}), \
             patch.object(s,'scan_one',side_effect=ValueError('bad data')), patch.object(s,'deliver') as send, redirect_stdout(io.StringIO()):
            self.assertEqual(s.main(),1)
            send.assert_not_called()
        self.assertFalse(s.observe_zone(s.load_state(), self.key, 'SHORT'))
