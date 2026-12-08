import unittest
import os
import threading
import io
from contextlib import redirect_stdout
import tempfile
from pathlib import Path
from unittest.mock import patch
import scanner
from scanner import rsi6, signal, validate_candles, zone_key, HOUR


class ScannerTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        patcher = patch.object(scanner, 'STATE', Path(folder.name) / 'state.json')
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_rising(self):
        self.assertEqual(rsi6(list(range(1, 201))), 100)

    def test_falling(self):
        self.assertEqual(rsi6(list(range(200, 0, -1))), 0)

    def test_flat(self):
        self.assertEqual(rsi6([10] * 200), 50)

    def test_wilder(self):
        self.assertAlmostEqual(rsi6([10, 11, 10, 11, 10, 11, 10, 11]), 58.3333333333333)

    def test_thresholds(self):
        self.assertEqual([signal(x) for x in (0, 5, 5.0001, 97.9999, 98, 100)], ['LONG', 'LONG', None, None, 'SHORT', 'SHORT'])

    def test_history(self):
        rows = [{'time': i * HOUR, 'close': str(i + 1)} for i in range(200)]
        current = 199 * HOUR + 1
        self.assertEqual(validate_candles(rows[::-1], 0, current)[2:], (100, 200))
        for bad in (rows[:-1], rows[:50] + rows[51:], rows[-7:]):
            with self.assertRaises(ValueError):
                validate_candles(bad, 0, current)

    def test_new_listing(self):
        rows = [{'time': i * HOUR, 'close': str(i + 1)} for i in range(10, 18)]
        self.assertEqual(validate_candles(rows, 10 * HOUR, 17 * HOUR + 1)[3], 8)

    def test_delivery_and_duplicate(self):
        state = {}
        with patch.object(scanner, 'now_ms', return_value=HOUR + 1), patch.object(scanner, 'telegram', side_effect=[({'date': 3601, 'message_id': 1}, 10.1, 10.2), ({}, 11, 11.1)]) as tg:
            key = zone_key('token', 'chat', 'BTC-USDT')
            self.assertTrue(scanner.observe_zone(state, key, 'LONG'))
            args = ('token', 'chat', state, 'BTC-USDT', 'LONG', '100', 5, '1,000 USDT', HOUR, 3601, 10)
            self.assertEqual(scanner.deliver(*args), 'sent')
            self.assertEqual(scanner.load_state(), state)
            self.assertFalse(scanner.observe_zone(state, key, 'LONG'))
            self.assertEqual(tg.call_count, 2)
            self.assertIn('Delay: 0.00333 minutes', tg.call_args.args[2]['text'])

    def test_zone_key(self):
        a = zone_key('test', 'chat', 'BTC-USDT')
        self.assertEqual(a, zone_key('test', 'chat', 'BTC-USDT'))
        self.assertNotEqual(a, zone_key('test', 'chat', 'ETH-USDT'))
        self.assertNotEqual(a, zone_key('test', 'other-chat', 'BTC-USDT'))

    def _mock_market(self, path, **params):
        symbols = ('FIRST-USDT', 'SECOND-USDT')
        if path.endswith('/contracts'):
            return [dict(symbol=s, status=1, currency='USDT') for s in symbols]
        if path.endswith('/tradingSchedule'):
            return []
        if path.endswith('/ticker'):
            return [dict(symbol=s, quoteVolume='1000') for s in symbols]
        raise AssertionError(path)

    def test_independent_delivery_while_scan_continues(self):
        started = threading.Event()
        second_processed = threading.Event()
        scan_complete = threading.Event()
        original_signal = scanner.signal
        order = []

        def fake_scan(symbol, launch):
            if symbol == 'SECOND-USDT':
                if not started.wait(2):
                    raise RuntimeError('first signal did not start before scan finished')
                return HOUR, '100', 99, 200, 3601, 10
            return HOUR, '100', 4, 200, 3601, 10

        def fake_signal(value):
            if value == 99:
                second_processed.set()
            return original_signal(value)

        def fake_deliver(token, chat, state, symbol, *args):
            order.append(symbol)
            if symbol == 'FIRST-USDT':
                started.set()
                if not second_processed.wait(2):
                    raise RuntimeError('Telegram blocked market result processing')
                if not scan_complete.wait(2):
                    raise RuntimeError('scan could not finish while delivery pending')
            return 'sent'

        def fake_print(*args, **kwargs):
            if args and str(args[0]).startswith('MARKET SCAN COMPLETE:'):
                scan_complete.set()

        with patch.dict(os.environ, MODE='live', TELEGRAM_BOT_TOKEN='mock', TELEGRAM_CHAT_ID='mock'), patch.object(scanner, 'bingx', side_effect=self._mock_market), patch.object(scanner, 'scan_one', side_effect=fake_scan), patch.object(scanner, 'signal', side_effect=fake_signal), patch.object(scanner, 'deliver', side_effect=fake_deliver), patch.object(scanner, 'load_state', return_value={}), patch('builtins.print', side_effect=fake_print):
            self.assertEqual(scanner.main(), 0)
        self.assertTrue(scan_complete.is_set())
        self.assertEqual(order, ['FIRST-USDT', 'SECOND-USDT'])

    def test_delivery_failure_does_not_stop_other_alerts(self):
        def fake_scan(symbol, launch):
            return HOUR, '100', 4, 200, 3601, 10

        output = io.StringIO()
        with patch.dict(os.environ, MODE='live', TELEGRAM_BOT_TOKEN='mock', TELEGRAM_CHAT_ID='mock'), patch.object(scanner, 'bingx', side_effect=self._mock_market), patch.object(scanner, 'scan_one', side_effect=fake_scan), patch.object(scanner, 'deliver', side_effect=[RuntimeError('mock failure'), 'sent']) as deliver_mock, patch.object(scanner, 'load_state', return_value={}), redirect_stdout(output):
            self.assertEqual(scanner.main(), 1)
        self.assertEqual(deliver_mock.call_count, 2)
        self.assertIn('Coverage: 100.00%', output.getvalue())
        self.assertIn('"delivery_failed": 1', output.getvalue())
        self.assertIn('"sent": 1', output.getvalue())

    def test_audit_never_sends_alerts(self):
        with patch.dict(os.environ, MODE='audit'), patch.object(scanner, 'bingx', side_effect=self._mock_market), patch.object(scanner, 'scan_one', return_value=(HOUR, '100', 4, 200, 3601, 10)), patch.object(scanner, 'deliver') as deliver_mock, redirect_stdout(io.StringIO()):
            self.assertEqual(scanner.main(), 0)
        deliver_mock.assert_not_called()


if __name__ == '__main__':
    unittest.main()
