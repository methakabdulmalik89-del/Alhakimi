"""Offline regression tests for Alhakimi V1.5.1 WebSocket diagnostics."""
import gzip
import json
import unittest
from unittest.mock import Mock, patch

import scanner as s
import ws_probe as w


class WebSocketDiagnosticTests(unittest.TestCase):
    def setUp(self):
        self.hour = 200 * s.HOUR
        self.now = self.hour + 20_000
        self.report = w.fresh_report(60)
        self.ws = Mock()
        self.requested = {'req-btc': 'BTC-USDT@kline_1h'}
        self.latest = {}
        self.rows = [{'time': i * s.HOUR, 'close': str(100 + i % 7)}
                     for i in range(1, 201)]
        silence = patch.object(w, 'log')
        silence.start()
        self.addCleanup(silence.stop)

    def frame(self, symbol='BTC-USDT', stamp=None, close='109'):
        return json.dumps({'code': 0, 'dataType': symbol + '@kline_1h',
                           'data': {'s': symbol, 'K': {
                               't': self.hour if stamp is None else stamp,
                               'c': close}}})

    def handle(self, raw):
        w.handle_frame(self.ws, raw, self.report, self.requested,
                       self.latest, self.now)

    def test_decode_gzip_and_plain_text(self):
        text = self.frame()
        self.assertEqual(w.decode(text), text)
        self.assertEqual(w.decode(text.encode()), text)
        self.assertEqual(w.decode(gzip.compress(text.encode())), text)
        self.handle(gzip.compress(text.encode()))
        self.assertEqual(self.report['gzip_frames'], 1)
        self.assertEqual(self.report['candle_frames']['BTC-USDT'], 1)
        self.assertEqual(self.latest['BTC-USDT'][0]['close'], '109')

    def test_subscription_ack_and_rejection(self):
        self.handle(json.dumps({'id': 'req-btc', 'code': 0}))
        self.assertTrue(self.report['acknowledgements']['BTC-USDT@kline_1h'])
        self.handle(json.dumps({'id': 'req-eth', 'code': 100410}))
        self.assertEqual(self.report['subscription_errors'], 1)
        self.assertEqual(self.report['frames'], 2)
        self.assertFalse(self.latest)

    def test_ping_pong(self):
        self.handle(gzip.compress(b'Ping'))
        self.ws.send.assert_called_once_with('Pong')
        self.assertEqual(self.report['ping'], 1)
        self.assertEqual(self.report['pong'], 1)
        self.handle('Pong')
        self.assertEqual(self.report['pong'], 1)
        self.assertEqual(self.report['invalid_updates'], 0)

    def test_trade_control_is_not_candle(self):
        self.handle(json.dumps({'dataType': w.TRADE, 'data': [{'p': '100'}]}))
        self.assertEqual(self.report['trade_frames'], 1)
        self.assertFalse(self.latest)
        self.assertEqual(sum(self.report['candle_frames'].values()), 0)
        self.assertEqual(sum(self.report['valid_updates'].values()), 0)

    def test_invalid_stale_and_unknown_frames(self):
        for raw in (b'\xff', '{bad json', self.frame(stamp=self.hour-s.HOUR),
                    self.frame(close='NaN'), self.frame(close='0')):
            self.handle(raw)
        self.handle(json.dumps({'dataType': 'BTC-USDT@kline_1m', 'data': {}}))
        self.assertEqual(self.report['invalid_updates'], 5)
        self.assertEqual(self.report['unknown_frames'], 1)
        self.assertEqual(self.report['frames'], 6)
        self.assertFalse(self.latest)

    def test_rest_only_does_not_pass_ws(self):
        with patch.object(s, 'bingx', return_value=self.rows) as api, \
             patch.object(s, 'now_ms', return_value=self.now):
            w.validate_rest({}, self.report)
        self.assertEqual(api.call_count, 2)
        for symbol in w.SYMBOLS:
            self.assertEqual(self.report['rest'][symbol]['status'], 'ok')
            self.assertEqual(self.report['rest'][symbol]['rsi_validation'], 'no_ws_candle')
            self.assertEqual(self.report['valid_updates'][symbol], 0)

    def test_received_candles_validated_with_rest_history(self):
        for symbol in w.SYMBOLS:
            self.handle(self.frame(symbol))
        # A REST candle newer than the WS observation must not affect RSI.
        future = {'time': self.hour+s.HOUR, 'close': '999'}
        with patch.object(s, 'bingx', return_value=self.rows+[future]):
            w.validate_rest(self.latest, self.report)
        expected = s.validate_candles(self.rows[:-1]+[
            {'time': self.hour, 'close': '109'}], 0, self.now)[2]
        for symbol in w.SYMBOLS:
            self.assertEqual(self.report['valid_updates'][symbol], 1)
            self.assertEqual(self.report['rest'][symbol]['history_count'], 200)
            self.assertAlmostEqual(self.report['rsi6'][symbol], expected, places=12)

    def test_run_pass_gate_and_report(self):
        for counts, errors, expected in [({'BTC-USDT': 1, 'ETH-USDT': 1}, {}, 0),
                                         ({'BTC-USDT': 1, 'ETH-USDT': 0}, {}, 1),
                                         ({'BTC-USDT': 1, 'ETH-USDT': 1}, {'disconnects': 1}, 1),
                                         ({'BTC-USDT': 1, 'ETH-USDT': 1}, {'subscription_errors': 1}, 1)]:
            with self.subTest(counts=counts, errors=errors):
                def validate(latest, report):
                    report['valid_updates'].update(counts)
                    report.update(errors)
                with patch.object(w, 'collect', return_value={}), \
                     patch.object(w, 'validate_rest', side_effect=validate), \
                     patch.object(s, 'summarize_metrics', return_value={}), \
                     patch.object(w.Path, 'write_text') as write, \
                     patch('builtins.print'):
                    self.assertEqual(w.run(1), expected)
                data = json.loads(write.call_args.args[0])
                self.assertEqual(data['passed'], expected == 0)
                self.assertFalse(data['production_alerts'])


if __name__ == '__main__':
    unittest.main()
