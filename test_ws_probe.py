"""Offline regression tests for Alhakimi V1.5.7.6 WebSocket diagnostics."""
import gzip
import json
import unittest
from types import SimpleNamespace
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

    def observed_frame(self, symbol='BTC-USDT', stamp=1796698800000):
        # Transcribed from actual run #7, not a live network request.
        rows = {
            'BTC-USDT': {'c':'46589.5','o':'46811.4','h':'46874.5',
                         'l':'46545.6','v':'166.8871'},
            'ETH-USDT': {'c':'1425.52','o':'1428.75','h':'1431.37',
                         'l':'1423.28','v':'3960.07'},
        }
        return {'code':0,'dataType':symbol+'@kline_1h','s':symbol,
                'data':[dict(rows[symbol], T=stamp)]}

    def test_observed_btc_gzip_frame(self):
        now = 1796699272176
        raw = gzip.compress(json.dumps(self.observed_frame()).encode())
        self.assertEqual(w.candle_event(raw, now),
                         ('BTC-USDT', {'time':1796698800000,'close':'46589.5'}))
        w.handle_frame(self.ws, raw, self.report, self.requested, self.latest, now)
        self.assertEqual(self.report['candle_frames']['BTC-USDT'], 1)
        self.assertEqual(self.report['invalid_updates'], 0)

    def test_observed_eth_frame(self):
        raw = json.dumps(self.observed_frame('ETH-USDT'))
        self.assertEqual(w.candle_event(raw, 1796699272176),
                         ('ETH-USDT', {'time':1796698800000,'close':'1425.52'}))

    def test_observed_timestamp_rejection(self):
        for stamp in (self.hour-s.HOUR, self.hour+s.HOUR, self.hour+1,
                      self.hour/1000, float(self.hour)+0.5, True):
            with self.subTest(stamp=stamp), self.assertRaises(ValueError):
                w.candle_event(json.dumps(self.observed_frame(stamp=stamp)), self.now)

    def test_observed_symbol_mismatch(self):
        for field in ('outer', 'inner'):
            frame = self.observed_frame(stamp=self.hour)
            if field == 'outer':
                frame['s'] = 'ETH-USDT'
            else:
                frame['data'][0]['s'] = 'ETH-USDT'
            with self.subTest(field=field), self.assertRaises(ValueError):
                w.candle_event(json.dumps(frame), self.now)

    def test_observed_invalid_prices(self):
        for price in ('NaN', 'inf', '0', '-1', None, True):
            frame = self.observed_frame(stamp=self.hour)
            frame['data'][0]['c'] = price
            with self.subTest(price=price), self.assertRaises(ValueError):
                w.candle_event(json.dumps(frame), self.now)

    def test_observed_empty_ambiguous_and_missing_time(self):
        frame = self.observed_frame(stamp=self.hour)
        row = frame['data'][0]
        for data in ([], [row, row], [None]):
            frame['data'] = data
            self.handle(json.dumps(frame))
        frame['data'] = [{'c':'109','t':self.hour}]
        self.handle(json.dumps(frame))
        self.assertEqual(self.report['invalid_updates'], 4)
        self.assertFalse(self.latest)

    def test_observed_frames_rest_rsi_integration(self):
        for symbol in w.SYMBOLS:
            frame = self.observed_frame(symbol, self.hour)
            frame['data'][0]['c'] = '109'
            self.handle(gzip.compress(json.dumps(frame).encode()))
        self.assertEqual(self.report['candle_frames'], dict.fromkeys(w.SYMBOLS, 1))
        self.assertEqual(self.report['invalid_updates'], 0)
        with patch.object(s, 'bingx', return_value=self.rows):
            w.validate_rest(self.latest, self.report)
        expected = s.validate_candles(self.rows[:-1]+[
            {'time':self.hour,'close':'109'}], 0, self.now)[2]
        for symbol in w.SYMBOLS:
            self.assertEqual(self.report['valid_updates'][symbol], 1)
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


class MultiSymbolTests(unittest.TestCase):
    def setUp(self):
        self.hour = 200*s.HOUR
        self.now = self.hour+20_000
        self.report = w.fresh_report(120, w.SYMBOLS_10)
        self.latest = {}
        self.ws = Mock()
        self.topics = [x+'@kline_1h' for x in w.SYMBOLS_10]+[w.TRADE]
        self.requested = {str(i): t for i,t in enumerate(self.topics)}
        self.rows = [{'time': i*s.HOUR, 'close': str(100+i%7)} for i in range(1,201)]
        silence = patch.object(w, 'log')
        silence.start()
        self.addCleanup(silence.stop)

    def fill_gate(self):
        self.report.update(acknowledgements=dict.fromkeys(self.topics, True),
                           candle_frames=dict.fromkeys(w.SYMBOLS_10, 2),
                           valid_updates=dict.fromkeys(w.SYMBOLS_10, 1),
                           rsi6=dict.fromkeys(w.SYMBOLS_10, 50.0),
                           last_update_age_seconds=dict.fromkeys(w.SYMBOLS_10, 1),
                           connections=1, ping=2, pong=2, trade_frames=10,
                           same_hour=True, collection_seconds=120.1)

    def test_default_pilot_preserved(self):
        self.assertEqual(tuple(w.fresh_report(60)['candle_frames']), w.SYMBOLS)
        self.assertEqual(len(w.SYMBOLS_10), 10)
        self.assertEqual(len(set(w.SYMBOLS_10)), 10)

    def test_all_ten_frames_and_acknowledgements(self):
        for req in self.requested:
            w.handle_frame(self.ws, json.dumps({'code':0,'id':req}), self.report,
                           self.requested,self.latest,self.now)
        for symbol in w.SYMBOLS_10:
            raw = json.dumps({'code':0,'dataType':symbol+'@kline_1h','s':symbol,
                              'data':[{'T':self.hour,'c':'109'}]})
            for _ in range(2):
                w.handle_frame(self.ws,gzip.compress(raw.encode()),self.report,
                               self.requested,self.latest,self.now)
        self.assertEqual(self.report['candle_frames'],dict.fromkeys(w.SYMBOLS_10,2))
        self.assertEqual(set(self.latest),set(w.SYMBOLS_10))
        self.assertEqual(len(self.report['acknowledgements']),11)
        self.assertEqual(self.report['invalid_updates'],0)

    def test_rest_validates_all_ten(self):
        self.latest.update({x:({'time':self.hour,'close':'109'},self.now) for x in w.SYMBOLS_10})
        with patch.object(s,'bingx',return_value=self.rows) as api:
            w.validate_rest(self.latest,self.report)
        self.assertEqual(api.call_count,10)
        self.assertEqual({c.kwargs['symbol'] for c in api.call_args_list},set(w.SYMBOLS_10))
        self.assertEqual(self.report['valid_updates'],dict.fromkeys(w.SYMBOLS_10,1))
        self.assertTrue(all(0<=x<=100 for x in self.report['rsi6'].values()))

    def test_complete_gate(self):
        self.fill_gate()
        self.assertTrue(w.scale_gate(self.report))
        self.assertTrue(all(self.report['scale_checks'].values()))

    def test_gate_rejects_missing_ack(self):
        self.fill_gate()
        self.report['acknowledgements'].pop(self.topics[-1])
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['all_acknowledged'])

    def test_gate_rejects_missing_or_stale_symbol(self):
        self.fill_gate()
        self.report['candle_frames']['SOL-USDT']=0
        self.report['last_update_age_seconds']['DOT-USDT']=31
        self.report['valid_updates']['ETH-USDT']=0
        self.assertFalse(w.scale_gate(self.report))
        for key in ('all_symbols_streaming','all_symbols_fresh','all_rsi_validated'):
            self.assertFalse(self.report['scale_checks'][key])

    def test_gate_rejects_errors_and_short_or_cross_hour_session(self):
        self.fill_gate()
        self.report.update(disconnects=1,pong=1,same_hour=False,collection_seconds=119)
        self.assertFalse(w.scale_gate(self.report))
        for key in ('no_errors','heartbeat_ok','same_hour','duration_ok'):
            self.assertFalse(self.report['scale_checks'][key])

    def test_run_reports_coverage_and_fails_closed(self):
        with patch.object(w,'collect',return_value={}), \
             patch.object(w,'validate_rest'), \
             patch.object(s,'summarize_metrics',return_value={}), \
             patch.object(w.Path,'write_text') as write, patch('builtins.print'):
            self.assertEqual(w.run(120,w.SYMBOLS_10),1)
        data=json.loads(write.call_args.args[0])
        self.assertEqual(data['ws_coverage_pct'],0)
        self.assertEqual(data['rsi_coverage_pct'],0)
        self.assertFalse(data['passed'])
        self.assertFalse(data['production_alerts'])



class FiftySymbolTests(unittest.TestCase):
    def setUp(self):
        self.extra = tuple(f'EX{i:02d}-USDT' for i in range(45))
        self.symbols = w.SYMBOLS_10 + self.extra[:40]
        self.contracts = [dict(symbol=x, status=1, currency='USDT')
                          for x in w.SYMBOLS_10+self.extra]
        self.tickers = [dict(symbol=x, quoteVolume=100-i) for i,x in enumerate(self.extra)]
        self.report = w.fresh_report(180, self.symbols)
        self.report.update(pilot='50-symbol',
                           acknowledgements=dict.fromkeys([x+'@kline_1h' for x in self.symbols]+[w.TRADE], True),
                           candle_frames=dict.fromkeys(self.symbols, 2),
                           valid_updates=dict.fromkeys(self.symbols, 1),
                           rsi6=dict.fromkeys(self.symbols, 50.0),
                           rest={x:{'history_count':200, 'reference_hour':300*s.HOUR} for x in self.symbols},
                           collection_start_ms=300*s.HOUR+10_000,
                           collection_end_ms=300*s.HOUR+190_100,
                           candle_frames_by_hour={str(300*s.HOUR):dict.fromkeys(self.symbols,2)},
                           latest_candle_hours=dict.fromkeys(self.symbols,300*s.HOUR),
                           last_update_age_seconds=dict.fromkeys(self.symbols, 1),
                           connections=1, ping=2, pong=2, trade_frames=1,
                           same_hour=True, collection_seconds=180.1)

    def test_selection_keeps_ten_and_ranks_active_contracts(self):
        with patch.object(s,'bingx',side_effect=[self.contracts,[{'symbol':self.extra[0]}],self.tickers]):
            self.assertEqual(w.select_symbols_50(), w.SYMBOLS_10+self.extra[1:41])

    def test_selection_refuses_missing_previous_contract(self):
        with patch.object(s,'bingx',side_effect=[self.contracts[1:],[],self.tickers]):
            with self.assertRaises(ValueError):
                w.select_symbols_50()

    def test_selection_refuses_insufficient_candidates(self):
        with patch.object(s,'bingx',side_effect=[self.contracts,[],self.tickers[:39]]):
            with self.assertRaises(ValueError):
                w.select_symbols_50()

    def test_complete_fifty_gate(self):
        self.assertTrue(w.scale_gate(self.report))

    def test_fifty_gate_rejects_incomplete_history(self):
        self.report['rest'][self.symbols[-1]]['history_count']=199
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['full_history'])

    def test_fifty_gate_rejects_stale_or_missing_ack(self):
        self.report['last_update_age_seconds'][self.symbols[-1]]=31
        self.report['acknowledgements'].pop(self.symbols[-1]+'@kline_1h')
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['all_symbols_fresh'])
        self.assertFalse(self.report['scale_checks']['all_acknowledged'])

    def test_fifty_gate_rejects_truncated_symbol_set(self):
        self.report['candle_frames'].pop(self.symbols[-1])
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['expected_symbol_set'])

    def test_run_accepts_fifty_and_reports_missing_stream(self):
        with patch.object(w,'collect',return_value={}), patch.object(w,'validate_rest'), \
             patch.object(s,'summarize_metrics',return_value={}), \
             patch.object(w.Path,'write_text') as write, patch('builtins.print'):
            self.assertEqual(w.run(180,self.symbols),1)
        data=json.loads(write.call_args.args[0])
        self.assertEqual(data['pilot'],'50-symbol')
        self.assertEqual(data['ws_coverage_pct'],0)
        self.assertFalse(data['passed'])
        self.assertFalse(data['production_alerts'])

class HourBoundaryRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.anchor = 300*s.HOUR
        self.observed = self.anchor + s.HOUR - 100
        self.closed = [{'time': self.anchor-i*s.HOUR, 'close': str(100+i%9)}
                       for i in range(199,0,-1)]
        self.row = {'time': self.anchor, 'close': '105'}
        self.report = w.fresh_report(180, ('BTC-USDT',))
        self.report['pilot'] = '50-symbol'
        self.latest = {'BTC-USDT': (self.row,self.observed)}
        quiet = patch.object(w, 'log'); quiet.start(); self.addCleanup(quiet.stop)

    def test_anchored_request_after_rollover(self):
        with patch.object(s,'bingx',return_value=self.closed) as api, patch.object(s,'now_ms',return_value=self.anchor+s.HOUR+100):
            w.validate_rest(self.latest,self.report)
        api.assert_called_once_with('/openApi/swap/v3/quote/klines',symbol='BTC-USDT',interval='1h',limit=200,endTime=self.anchor-1)
        self.assertEqual(self.report['rest']['BTC-USDT']['history_count'],200)
        self.assertEqual(self.report['valid_updates']['BTC-USDT'],1)
        self.assertAlmostEqual(self.report['rsi6']['BTC-USDT'],s.validate_candles(self.closed+[self.row],0,self.observed)[2])

    def test_recover_moving_window_after_rollover(self):
        newer = [dict(self.row,close='999'),{'time':self.anchor+s.HOUR,'close':'999'}]
        with patch.object(s,'bingx',side_effect=[self.closed[1:]+newer,self.closed+newer]) as api, patch.object(s,'now_ms',return_value=self.anchor+s.HOUR+100):
            w.validate_rest(self.latest,self.report)
        self.assertEqual(api.call_count,2)
        self.assertEqual(api.call_args.kwargs['limit'],202)
        self.assertTrue(self.report['rest']['BTC-USDT']['history_recovery'])
        self.assertEqual(self.report['rest']['BTC-USDT']['history_count'],200)
        self.assertAlmostEqual(self.report['rsi6']['BTC-USDT'],s.validate_candles(self.closed+[self.row],0,self.observed)[2])

    def test_true_short_history_fails(self):
        with patch.object(s,'bingx',return_value=self.closed[1:]) as api:
            w.validate_rest(self.latest,self.report)
        self.assertEqual(api.call_count,2)
        self.assertIn('got 199',self.report['rest']['BTC-USDT']['error'])
        self.assertEqual(self.report['valid_updates']['BTC-USDT'],0)

    def test_gap_not_fabricated(self):
        with patch.object(s,'bingx',return_value=self.closed[:50]+self.closed[51:]):
            w.validate_rest(self.latest,self.report)
        self.assertIn('candle gaps',self.report['rest']['BTC-USDT']['error'])
        self.assertEqual(self.report['valid_updates']['BTC-USDT'],0)

    def test_conflicting_duplicate_fails(self):
        with patch.object(s,'bingx',return_value=self.closed+[dict(self.closed[0],close='999')]):
            w.validate_rest(self.latest,self.report)
        self.assertIn('conflicting candle',self.report['rest']['BTC-USDT']['error'])

    def test_reference_mismatch_fails_before_request(self):
        with patch.object(s,'bingx') as api:
            self.latest['BTC-USDT']=(self.row,self.observed+s.HOUR)
            w.validate_rest(self.latest,self.report)
        api.assert_not_called()
        self.assertEqual(self.report['valid_updates']['BTC-USDT'],0)

    def test_all_fifty_validate_across_boundary(self):
        symbols=w.SYMBOLS_10+tuple(f'EX{i:02d}-USDT' for i in range(40))
        report=w.fresh_report(180,symbols); report['pilot']='50-symbol'
        latest=dict.fromkeys(symbols,(self.row,self.observed))
        with patch.object(s,'bingx',return_value=self.closed) as api, patch.object(s,'now_ms',return_value=self.anchor+s.HOUR+100):
            w.validate_rest(latest,report)
        self.assertEqual(api.call_count,50)
        self.assertTrue(all(c.kwargs['endTime']==self.anchor-1 for c in api.call_args_list))
        self.assertEqual(report['valid_updates'],dict.fromkeys(symbols,1))
        self.assertTrue(all(x['history_count']==200 for x in report['rest'].values()))


class HourRolloverTests(unittest.TestCase):
    def setUp(self):
        self.symbols = w.SYMBOLS_10 + ('AAVE-USDT',) + tuple(f'EX{i:02d}-USDT' for i in range(39))
        self.anchor = 300*s.HOUR
        self.boundary = self.anchor+s.HOUR
        self.report = w.fresh_report(180,self.symbols)
        self.report['pilot'] = '50-symbol'
        self.latest = {}
        self.ws = Mock()
        quiet = patch.object(w,'log'); quiet.start(); self.addCleanup(quiet.stop)

    def frame(self, symbol, stamp, close='105', received=None, nested=False):
        raw = {'code':0,'dataType':symbol+'@kline_1h','s':symbol,
               'data':{'s':symbol,'K':{'t':stamp,'c':close}} if nested else [{'T':stamp,'c':close}]}
        w.handle_frame(self.ws,gzip.compress(json.dumps(raw).encode()),self.report,{},self.latest,
                       self.boundary+100 if received is None else received)

    def complete_crossing(self):
        for symbol in self.symbols:
            for offset in (150_000, 100_000):
                self.frame(symbol,self.anchor,received=self.boundary-offset)
            for offset in (170_000, 180_000):
                self.frame(symbol,self.boundary,received=self.boundary+offset)
        self.report.update(collection_start_ms=self.boundary-150_000,
                           collection_end_ms=self.boundary+180_100,
                           same_hour=False,collection_seconds=330.1,
                           connections=1,ping=3,pong=3,trade_frames=1,
                           acknowledgements=dict.fromkeys([x+'@kline_1h' for x in self.symbols]+[w.TRADE],True),
                           last_update_age_seconds=dict.fromkeys(self.symbols,.1))
        closed=[{'time':self.boundary-i*s.HOUR,'close':str(100+i%9)} for i in range(199,0,-1)]
        with patch.object(s,'bingx',return_value=closed) as api:
            w.validate_rest(self.latest,self.report)
        self.assertEqual(api.call_count,50)
        self.assertTrue(all(c.kwargs['endTime']==self.boundary-1 for c in api.call_args_list))
        self.assertEqual(self.report['valid_updates'],dict.fromkeys(self.symbols,1))
        expected=s.validate_candles(closed+[{'time':self.boundary,'close':'105'}],0,self.boundary+180_000)[2]
        self.assertTrue(all(abs(v-expected)<1e-12 for v in self.report['rsi6'].values()))

    def test_observed_late_frames_are_diagnostics_only(self):
        for symbol,delay in [('LINK-USDT',61),('AAVE-USDT',61),('BNB-USDT',88)]:
            self.frame(symbol,self.anchor,received=self.boundary+delay)
        self.assertEqual(self.report['late_previous_updates'],3)
        self.assertEqual(self.report['invalid_updates'],0)
        self.assertFalse(self.latest)
        self.assertEqual(sum(self.report['candle_frames'].values()),0)

    def test_late_old_frame_never_replaces_new_candle(self):
        self.frame('BTC-USDT',self.boundary,'105',self.boundary+50)
        self.frame('BTC-USDT',self.anchor,'999',self.boundary+61,nested=True)
        self.assertEqual(self.latest['BTC-USDT'],({'time':self.boundary,'close':'105'},self.boundary+50))
        self.assertEqual(self.report['late_previous_updates'],1)
        self.assertEqual(self.report['candle_frames']['BTC-USDT'],1)

    def test_grace_boundary_and_stale_future_malformed_rejected(self):
        self.frame('BTC-USDT',self.anchor,received=self.boundary+w.ROLLOVER_GRACE_MS)
        self.frame('BTC-USDT',self.anchor,received=self.boundary+w.ROLLOVER_GRACE_MS+1)
        self.frame('BTC-USDT',self.anchor-s.HOUR)
        self.frame('BTC-USDT',self.boundary+s.HOUR)
        self.frame('BTC-USDT',self.anchor,close='NaN')
        self.frame('BTC-USDT',self.anchor+1)
        self.assertEqual(self.report['late_previous_updates'],1)
        self.assertEqual(self.report['invalid_updates'],5)
        self.assertFalse(self.latest)

    def test_rollback_rejected(self):
        self.frame('BTC-USDT',self.boundary,received=self.boundary+100)
        self.frame('BTC-USDT',self.anchor,received=self.boundary-1)
        self.assertEqual(self.report['invalid_updates'],1)
        self.assertEqual(self.latest['BTC-USDT'][0]['time'],self.boundary)

    def test_full_fifty_transition_and_rest_reference(self):
        self.complete_crossing()
        self.assertTrue(w.scale_gate(self.report))
        self.assertTrue(self.report['rollover_observed'])
        self.assertEqual(self.report['rollover_symbols'],50)

    def test_missing_current_hour_stream_fails_even_with_full_rsi(self):
        self.complete_crossing()
        self.report['candle_frames_by_hour'][str(self.boundary)].pop(self.symbols[-1])
        self.assertFalse(w.scale_gate(self.report))
        self.assertEqual(self.report['rollover_symbols'],49)

    def test_old_reference_cannot_pass(self):
        self.complete_crossing()
        self.report['rest'][self.symbols[-1]]['reference_hour']=self.anchor
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['all_rsi_current_hour'])

    def test_actual_invalid_frame_still_fails_gate(self):
        self.complete_crossing()
        self.report['invalid_updates']=1
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['no_errors'])

    def test_same_hour_pass_is_not_rollover_evidence(self):
        self.complete_crossing()
        self.report['collection_start_ms']=self.boundary
        self.report['same_hour']=True
        self.report['candle_frames_by_hour'].pop(str(self.anchor))
        self.assertTrue(w.scale_gate(self.report))
        self.assertFalse(self.report['rollover_observed'])
        self.assertEqual(self.report['rollover_symbols'],0)

    def test_crossing_gate_rejects_missing_or_inconsistent_times(self):
        self.complete_crossing()
        self.report['same_hour']=True
        self.assertFalse(w.scale_gate(self.report))
        self.report.pop('collection_start_ms')
        self.assertFalse(w.scale_gate(self.report))


    def test_short_post_window_rejected_even_with_all_symbols(self):
        self.complete_crossing()
        self.report['collection_end_ms'] = self.boundary + 29_900
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['rollover_post_window_ok'])

    def test_short_pre_window_rejected(self):
        self.complete_crossing()
        self.report['collection_start_ms'] = self.boundary - 90_000
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['rollover_pre_window_ok'])

    def test_missing_symbols_named_even_with_rsi(self):
        self.complete_crossing()
        self.report['candle_frames_by_hour'][str(self.boundary)][self.symbols[-1]] = 1
        self.report['last_update_age_seconds'][self.symbols[-2]] = 31
        self.assertFalse(w.scale_gate(self.report))
        self.assertEqual(self.report['rollover_missing']['current_hour_missing'], [self.symbols[-1]])
        self.assertEqual(self.report['rollover_missing']['current_hour_stale'], [self.symbols[-2]])


class DynamicRolloverWindowTests(unittest.TestCase):
    def setUp(self):
        self.symbols = w.SYMBOLS_10 + tuple(f'EX{i:02d}-USDT' for i in range(40))
        self.boundary = 301*s.HOUR
        self.start = self.boundary-150_000
        self.report = w.fresh_report(180, self.symbols)
        self.report['pilot'] = '50-symbol'
        self.report['candle_frames_by_hour'][str(self.boundary-s.HOUR)] = dict.fromkeys(self.symbols, 2)
        self.window = w.CollectionWindow(180,self.report,self.start,0)
        self.latest = {}
        quiet = patch.object(w,'log'); quiet.start(); self.addCleanup(quiet.stop)

    def tick(self, offset):
        return self.window.remaining(self.boundary+offset*1000,150+offset,self.latest)

    def mark(self, symbols, offset):
        counts = self.report['candle_frames_by_hour'].setdefault(str(self.boundary), {})
        for x in symbols:
            counts[x] = 2
            self.latest[x] = ({'time':self.boundary,'close':'100'},self.boundary+offset*1000)

    def test_same_hour_keeps_original_deadline(self):
        window=w.CollectionWindow(180,self.report,self.boundary-900_000,0)
        self.assertEqual(window.remaining(self.boundary-720_000,180,{}),0)
        self.assertFalse(window.extended)

    def test_four_delayed_symbols_extend_past_nominal_deadline(self):
        self.mark(self.symbols[:46],30)
        self.assertGreater(self.tick(30),0)
        self.assertEqual(self.report['rollover_missing']['current_hour_missing'],list(self.symbols[46:]))
        self.mark(self.symbols[:46],180)
        self.assertGreater(self.tick(180),0)
        self.mark(self.symbols,190)
        self.assertEqual(self.tick(190),0)
        self.assertEqual(self.report['rollover_stop_reason'],'coverage_complete')

    def test_full_coverage_cannot_stop_before_minimum(self):
        self.mark(self.symbols,170)
        self.assertGreater(self.tick(170),0)
        self.assertEqual(self.tick(180),0)

    def test_stale_symbol_cannot_stop_early(self):
        self.mark(self.symbols,130)
        self.mark(self.symbols[:-1],180)
        self.assertGreater(self.tick(180),0)
        self.assertEqual(self.report['rollover_missing']['current_hour_stale'],[self.symbols[-1]])
        self.mark(self.symbols[-1:],181)
        self.assertEqual(self.tick(181),0)

    def test_missing_symbol_at_cap_stops_without_fabrication(self):
        self.mark(self.symbols[:-1],299)
        self.assertGreater(self.tick(299),0)
        self.assertEqual(self.tick(300),0)
        self.assertEqual(self.report['rollover_stop_reason'],'post_window_cap')
        self.assertEqual(self.report['rollover_missing']['current_hour_missing'],[self.symbols[-1]])
        self.assertNotIn(self.symbols[-1],self.latest)

    def test_real_collect_loop_keeps_connection_open_after_nominal_deadline(self):
        # Fake socket and clock: no network, package installation or real sleep.
        report=w.fresh_report(180,self.symbols)
        report.update(pilot='50-symbol',collection_start_ms=self.start)
        clock=[0.0]
        timeout=[5.0]
        class Timeout(Exception): pass
        class SocketError(Exception): pass
        ws=Mock()
        ws.settimeout.side_effect=lambda x: timeout.__setitem__(0,x)
        events=[]
        def add(at, symbols, hour):
            for i,x in enumerate(symbols):
                raw=json.dumps({'code':0,'dataType':x+'@kline_1h','s':x,'data':[{'T':hour,'c':'100'}]})
                events.append((at+i*.001,raw))
        add(10,self.symbols,self.boundary-s.HOUR)
        add(20,self.symbols,self.boundary-s.HOUR)
        add(160,self.symbols[:46],self.boundary)
        add(170,self.symbols[:46],self.boundary)
        add(320,self.symbols[:46],self.boundary)
        add(335,self.symbols[46:],self.boundary)
        add(340,self.symbols[46:],self.boundary)
        def recv():
            limit=clock[0]+timeout[0]
            if events and events[0][0]<=limit:
                clock[0],raw=events.pop(0)
                return raw
            clock[0]=limit
            raise Timeout()
        ws.recv.side_effect=recv
        fake=SimpleNamespace(create_connection=Mock(return_value=ws),
                             WebSocketTimeoutException=Timeout,WebSocketException=SocketError)
        with patch.dict('sys.modules',{'websocket':fake}), \
             patch.object(w.time,'monotonic',side_effect=lambda:clock[0]), \
             patch.object(w.time,'sleep',side_effect=lambda x:clock.__setitem__(0,clock[0]+x)), \
             patch.object(s,'now_ms',side_effect=lambda:self.start+int(clock[0]*1000)):
            latest=w.collect(180,report)
        self.assertEqual(set(latest),set(self.symbols))
        self.assertEqual(report['rollover_stop_reason'],'coverage_complete')
        self.assertGreaterEqual(report['collection_seconds'],340)
        self.assertLess(report['collection_seconds'],341)
        self.assertEqual(report['connections'],1)
        fake.create_connection.assert_called_once()
        ws.close.assert_called_once()
        self.assertEqual(report['invalid_updates'],0)


class HundredSymbolTests(unittest.TestCase):
    def setUp(self):
        self.extra = tuple(f'EX{i:03d}-USDT' for i in range(95))
        self.symbols = w.SYMBOLS_10 + self.extra[:90]
        self.boundary = 300 * s.HOUR
        self.report = w.fresh_report(180, self.symbols)
        self.report.update(
            pilot='100-symbol',
            acknowledgements=dict.fromkeys(
                [x+'@kline_1h' for x in self.symbols]+[w.TRADE], True),
            candle_frames=dict.fromkeys(self.symbols, 4),
            valid_updates=dict.fromkeys(self.symbols, 1),
            rsi6=dict.fromkeys(self.symbols, 50.0),
            rest={x: {'history_count': 200, 'reference_hour': self.boundary}
                  for x in self.symbols},
            collection_start_ms=self.boundary-150_000,
            collection_end_ms=self.boundary+180_100,
            candle_frames_by_hour={
                str(self.boundary-s.HOUR): dict.fromkeys(self.symbols, 2),
                str(self.boundary): dict.fromkeys(self.symbols, 2)},
            latest_candle_hours=dict.fromkeys(self.symbols, self.boundary),
            last_update_age_seconds=dict.fromkeys(self.symbols, 1),
            connections=1, ping=3, pong=3, trade_frames=1,
            same_hour=False, collection_seconds=330.1)
        quiet = patch.object(w, 'log')
        quiet.start()
        self.addCleanup(quiet.stop)

    def test_selection_100(self):
        contracts = [dict(symbol=x, status=1, currency='USDT')
                     for x in w.SYMBOLS_10+self.extra]
        tickers = [dict(symbol=x, quoteVolume=1000-i)
                   for i, x in enumerate(self.extra)]
        with patch.object(s, 'bingx', side_effect=[
                contracts, [{'symbol': self.extra[0]}], tickers]):
            result = w.select_symbols_100()
        self.assertEqual(result, w.SYMBOLS_10+self.extra[1:91])
        self.assertEqual(len(set(result)), 100)
        with patch.object(s, 'bingx', side_effect=[contracts, [], tickers[:89]]):
            with self.assertRaises(ValueError):
                w.select_symbols_100()

    def test_complete_100_rollover(self):
        self.assertTrue(w.scale_gate(self.report))
        self.assertTrue(self.report['rollover_observed'])
        self.assertEqual(self.report['rollover_symbols'], 100)
        self.assertEqual(len(self.report['acknowledgements']), 101)
        self.assertTrue(all(self.report['scale_checks'].values()))

    def test_missing_100_symbol(self):
        self.report['candle_frames'].pop(self.symbols[-1])
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['expected_symbol_set'])

    def test_missing_new_hour_stream(self):
        self.report['candle_frames_by_hour'][str(self.boundary)].pop(self.symbols[-1])
        self.assertFalse(w.scale_gate(self.report))
        self.assertEqual(self.report['rollover_symbols'], 99)

    def test_incomplete_history_and_old_reference(self):
        self.report['rest'][self.symbols[-1]].update(
            history_count=199, reference_hour=self.boundary-s.HOUR)
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['full_history'])
        self.assertFalse(self.report['scale_checks']['all_rsi_current_hour'])

    def test_stale_missing_ack_and_invalid_rsi(self):
        x = self.symbols[-1]
        self.report['last_update_age_seconds'][x] = 31
        self.report['acknowledgements'].pop(x+'@kline_1h')
        self.report['rsi6'][x] = float('nan')
        self.assertFalse(w.scale_gate(self.report))
        for key in ('all_symbols_fresh', 'all_acknowledged', 'all_rsi_validated'):
            self.assertFalse(self.report['scale_checks'][key])

    def test_100_anchored_rest(self):
        history = [{'time': self.boundary-i*s.HOUR, 'close': str(100+i%9)}
                   for i in range(199, 0, -1)]
        row = {'time': self.boundary, 'close': '105'}
        observed = self.boundary+180_000
        report = w.fresh_report(180, self.symbols)
        report['pilot'] = '100-symbol'
        latest = dict.fromkeys(self.symbols, (row, observed))
        with patch.object(s, 'bingx', return_value=history) as api:
            w.validate_rest(latest, report)
        self.assertEqual(api.call_count, 100)
        self.assertTrue(all(c.kwargs['endTime'] == self.boundary-1
                            for c in api.call_args_list))
        self.assertEqual(report['valid_updates'], dict.fromkeys(self.symbols, 1))
        self.assertTrue(all(r['history_count'] == 200
                            for r in report['rest'].values()))
        expected = s.validate_candles(history+[row], 0, observed)[2]
        self.assertTrue(all(abs(v-expected) < 1e-12
                            for v in report['rsi6'].values()))

    def test_dynamic_window_100(self):
        start = self.boundary-150_000
        window = w.CollectionWindow(180, self.report, start, 0)
        x = self.symbols[-1]
        counts = self.report['candle_frames_by_hour'][str(self.boundary)]
        counts.pop(x)
        now = self.boundary+180_000
        latest = dict.fromkeys(self.symbols[:-1], ({'time': self.boundary}, now))
        self.assertGreater(window.remaining(now, 330, latest), 0)
        counts[x] = 2
        latest[x] = ({'time': self.boundary}, now+1000)
        self.assertEqual(window.remaining(now+1000, 331, latest), 0)
        self.assertEqual(self.report['rollover_stop_reason'], 'coverage_complete')

    def test_run_100_fails_closed(self):
        with patch.object(w, 'collect', return_value={}), \
             patch.object(w, 'validate_rest'), \
             patch.object(s, 'summarize_metrics', return_value={}), \
             patch.object(w.Path, 'write_text') as write, patch('builtins.print'):
            self.assertEqual(w.run(180, self.symbols), 1)
        data = json.loads(write.call_args.args[0])
        self.assertEqual(data['pilot'], '100-symbol')
        self.assertEqual(data['ws_coverage_pct'], 0)
        self.assertEqual(data['rsi_coverage_pct'], 0)
        self.assertFalse(data['passed'])
        self.assertFalse(data['production_alerts'])



class Preflight100Tests(unittest.TestCase):
    def setUp(self):
        self.hour = 300 * s.HOUR
        self.now = self.hour + 20_000
        self.rows = [{'time': self.hour - i*s.HOUR, 'close': str(100+i%7)}
                     for i in range(200)]
        self.extra = ('ICEBERG-USDT', 'NAIWA-USDT') + tuple(
            f'PF{i:03d}-USDT' for i in range(95))
        self.ok = dict(status='ok', history_count=200,
                       reference_hour=self.hour, observed_ms=self.now)
        self.bad = dict(status='ineligible', history_count=199,
                        reason='insufficient history')
        quiet = patch.object(w, 'log')
        quiet.start()
        self.addCleanup(quiet.stop)

    def history(self, rows):
        with patch.object(s, 'bingx', return_value=rows) as api, \
             patch.object(s, 'now_ms', return_value=self.now):
            result = w.preflight_history('BTC-USDT')
        api.assert_called_once_with('/openApi/swap/v3/quote/klines',
                                    symbol='BTC-USDT', interval='1h', limit=200)
        return result

    def test_preflight_accepts_exact_200_unsorted_candles(self):
        result = self.history(self.rows)
        self.assertEqual(result['status'], 'ok')
        self.assertEqual(result['history_count'], 200)
        self.assertEqual(result['reference_hour'], self.hour)

    def test_preflight_rejects_short_history(self):
        result = self.history(self.rows[:-1])
        self.assertEqual(result['status'], 'ineligible')
        self.assertEqual(result['history_count'], 199)

    def test_preflight_rejects_gap_with_200_unique_rows(self):
        rows = self.rows[:80] + self.rows[81:] + [
            {'time': self.hour-200*s.HOUR, 'close': '100'}]
        self.assertEqual(self.history(rows)['status'], 'ineligible')

    def test_preflight_rejects_conflicting_duplicate(self):
        rows = self.rows + [dict(self.rows[0], close='999')]
        self.assertEqual(self.history(rows)['status'], 'ineligible')

    def test_preflight_rejects_nonfinite_and_nonpositive_prices(self):
        for price in ('NaN', 'inf', '0', '-1'):
            with self.subTest(price=price):
                rows = [dict(self.rows[0], close=price)] + self.rows[1:]
                self.assertEqual(self.history(rows)['status'], 'ineligible')

    def test_preflight_rejects_missing_current_hour(self):
        rows = [dict(r, time=r['time']-s.HOUR) for r in self.rows]
        self.assertEqual(self.history(rows)['status'], 'ineligible')

    def test_preflight_rejects_missing_field(self):
        rows = [dict(time=self.hour)] + self.rows[1:]
        self.assertEqual(self.history(rows)['status'], 'ineligible')

    def test_preflight_transport_error_propagates(self):
        with patch.object(s, 'bingx', side_effect=RuntimeError('API 100410')), \
             patch.object(s, 'now_ms', return_value=self.now):
            with self.assertRaises(RuntimeError):
                w.preflight_history('BTC-USDT')

    def test_preflight_malformed_api_response_is_fatal(self):
        with patch.object(s, 'bingx', return_value={'bad': 'response'}), \
             patch.object(s, 'now_ms', return_value=self.now):
            with self.assertRaises(RuntimeError):
                w.preflight_history('BTC-USDT')

    def test_preflight_retries_if_hour_changes(self):
        boundary = self.hour + s.HOUR
        new_rows = [dict(r, time=r['time']+s.HOUR) for r in self.rows]
        with patch.object(s, 'bingx', side_effect=[self.rows, new_rows]) as api, \
             patch.object(s, 'now_ms', side_effect=[boundary-1, boundary+1,
                                                      boundary+2, boundary+3]):
            result = w.preflight_history('BTC-USDT')
        self.assertEqual(api.call_count, 2)
        self.assertEqual(result['status'], 'ok')
        self.assertEqual(result['reference_hour'], boundary)

    def test_preflight_double_hour_change_fails(self):
        b = self.hour+s.HOUR
        with patch.object(s, 'bingx', return_value=self.rows) as api, \
             patch.object(s, 'now_ms', side_effect=[b-1,b+1,b+s.HOUR-1,b+s.HOUR+1]):
            with self.assertRaises(RuntimeError):
                w.preflight_history('BTC-USDT')
        self.assertEqual(api.call_count, 2)

    def test_qualified_selection_replaces_two_short_histories(self):
        audit = {}
        def check(symbol):
            return dict(self.bad if symbol in self.extra[:2] else self.ok)
        with patch.object(w, 'rank_scale_candidates', return_value=self.extra) as rank, \
             patch.object(w, 'preflight_history', side_effect=check) as pre:
            result = w.select_qualified_symbols_100(audit)
        rank.assert_called_once_with(100)
        self.assertEqual(result, w.SYMBOLS_10+self.extra[2:92])
        self.assertEqual(len(set(result)), 100)
        self.assertEqual(pre.call_count, 102)
        self.assertEqual(audit['checked'], 102)
        self.assertEqual(audit['accepted_count'], 100)
        self.assertEqual(audit['rejected_count'], 2)
        self.assertEqual(set(audit['rejected']), set(self.extra[:2]))
        self.assertEqual(tuple(audit['selected']), result)
        self.assertTrue(audit['passed'])

    def test_previously_rejected_symbols_can_qualify_later(self):
        audit = {}
        with patch.object(w, 'rank_scale_candidates', return_value=self.extra), \
             patch.object(w, 'preflight_history', return_value=self.ok):
            result = w.select_qualified_symbols_100(audit)
        self.assertEqual(result, w.SYMBOLS_10+self.extra[:90])
        self.assertTrue(set(self.extra[:2]) <= set(result))
        self.assertEqual(audit['rejected_count'], 0)

    def test_mandatory_symbol_cannot_be_replaced(self):
        audit = {}
        with patch.object(w, 'rank_scale_candidates', return_value=self.extra), \
             patch.object(w, 'preflight_history', return_value=self.bad) as pre:
            with self.assertRaises(ValueError):
                w.select_qualified_symbols_100(audit)
        pre.assert_called_once_with(w.SYMBOLS_10[0])
        self.assertFalse(audit['passed'])
        self.assertIn(w.SYMBOLS_10[0], audit['rejected'])
        self.assertEqual(audit['accepted_count'], 0)

    def test_insufficient_qualified_candidates_fail_closed(self):
        audit = {}
        with patch.object(w, 'rank_scale_candidates', return_value=self.extra[:90]), \
             patch.object(w, 'preflight_history', side_effect=lambda x:
                          self.bad if x == self.extra[0] else self.ok):
            with self.assertRaises(ValueError):
                w.select_qualified_symbols_100(audit)
        self.assertEqual(audit['accepted_count'], 99)
        self.assertFalse(audit['passed'])
        self.assertIn('99/100', audit['error'])

    def test_candidate_cap_is_fail_closed(self):
        audit = {}
        with patch.object(w, 'rank_scale_candidates', return_value=self.extra), \
             patch.object(w, 'preflight_history', return_value=self.ok) as pre, \
             patch.object(w, 'PREFLIGHT_MAX_CANDIDATES', 10):
            with self.assertRaises(RuntimeError):
                w.select_qualified_symbols_100(audit)
        self.assertEqual(pre.call_count, 10)
        self.assertFalse(audit['passed'])

    def test_preflight_time_budget_stops_new_requests(self):
        audit = {}
        with patch.object(w, 'rank_scale_candidates', return_value=self.extra), \
             patch.object(w, 'preflight_history') as pre, \
             patch.object(w.time, 'monotonic', side_effect=[0, 601, 602]):
            with self.assertRaises(RuntimeError):
                w.select_qualified_symbols_100(audit)
        pre.assert_not_called()
        self.assertFalse(audit['passed'])

    def test_selection_does_not_hide_transport_failure(self):
        audit = {}
        with patch.object(w, 'rank_scale_candidates', return_value=self.extra), \
             patch.object(w, 'preflight_history', side_effect=OSError('network')) as pre:
            with self.assertRaises(OSError):
                w.select_qualified_symbols_100(audit)
        self.assertEqual(pre.call_count, 1)
        self.assertEqual(audit['rejected_count'], 0)
        self.assertFalse(audit['passed'])
        self.assertIn('network', audit['error'])


class RolloverAlignmentTests(unittest.TestCase):
    def setUp(self):
        self.boundary = 301*s.HOUR
        quiet = patch.object(w, 'log')
        quiet.start()
        self.addCleanup(quiet.stop)

    def align(self, seconds_before):
        clock = [0.0]
        initial = self.boundary - int(seconds_before*1000)
        def sleep(seconds):
            self.assertGreaterEqual(seconds, 0)
            clock[0] += seconds
        with patch.object(s, 'now_ms', side_effect=lambda: initial+int(clock[0]*1000)), \
             patch.object(w.time, 'monotonic', side_effect=lambda: clock[0]), \
             patch.object(w.time, 'sleep', side_effect=sleep):
            return w.wait_for_rollover_start()

    def test_align_waits_until_target(self):
        result = self.align(300)
        self.assertTrue(result['passed'])
        self.assertEqual(result['boundary_ms'], self.boundary)
        self.assertEqual(result['seconds_before_boundary'], 155)
        self.assertAlmostEqual(result['wait_seconds'], 145)

    def test_align_immediate_inside_window(self):
        result = self.align(140)
        self.assertEqual(result['seconds_before_boundary'], 140)
        self.assertEqual(result['wait_seconds'], 0)

    def test_align_rejects_too_close(self):
        with self.assertRaises(RuntimeError):
            self.align(129)

    def test_align_rejects_excessive_wait(self):
        with self.assertRaises(RuntimeError):
            self.align(1056)

    def test_align_accepts_maximum_wait(self):
        result = self.align(1055)
        self.assertAlmostEqual(result['wait_seconds'], 900)
        self.assertEqual(result['seconds_before_boundary'], 155)

    def test_align_rejects_missed_boundary(self):
        with patch.object(s, 'now_ms', side_effect=[self.boundary-300_000,
                                                    self.boundary+1]), \
             patch.object(w.time, 'monotonic', return_value=0):
            with self.assertRaises(RuntimeError):
                w.wait_for_rollover_start()


class StrictQualifiedRolloverTests(unittest.TestCase):
    def setUp(self):
        self.symbols = w.SYMBOLS_10 + tuple(f'QR{i:03d}-USDT' for i in range(90))
        self.boundary = 300*s.HOUR
        self.report = w.fresh_report(180, self.symbols)
        self.report.update(
            pilot='100-symbol', require_rollover=True,
            acknowledgements=dict.fromkeys([x+'@kline_1h' for x in self.symbols]+[w.TRADE], True),
            candle_frames=dict.fromkeys(self.symbols, 4),
            valid_updates=dict.fromkeys(self.symbols, 1),
            rsi6=dict.fromkeys(self.symbols, 50.0),
            rest={x: {'status':'ok', 'history_count':200, 'reference_hour':self.boundary}
                  for x in self.symbols},
            collection_start_ms=self.boundary-150_000,
            collection_end_ms=self.boundary+180_100,
            candle_frames_by_hour={str(self.boundary-s.HOUR):dict.fromkeys(self.symbols,2),
                                  str(self.boundary):dict.fromkeys(self.symbols,2)},
            latest_candle_hours=dict.fromkeys(self.symbols,self.boundary),
            last_update_age_seconds=dict.fromkeys(self.symbols,1),
            connections=1, ping=3, pong=3, trade_frames=1,
            same_hour=False, collection_seconds=330.1,
            rollover_alignment={'passed':True, 'boundary_ms':self.boundary},
            preflight={'passed':True, 'accepted_count':100, 'selected':list(self.symbols),
                       'results':{x:{'status':'ok','history_count':200} for x in self.symbols}})
        quiet = patch.object(w, 'log')
        quiet.start()
        self.addCleanup(quiet.stop)

    def test_strict_100_passes_all_checks(self):
        self.assertTrue(w.scale_gate(self.report))
        self.assertEqual(self.report['rollover_symbols'], 100)
        self.assertTrue(all(self.report['scale_checks'].values()))

    def test_preflight_cannot_replace_missing_ws_evidence(self):
        x = self.symbols[-1]
        self.report['candle_frames_by_hour'][str(self.boundary)].pop(x)
        self.assertFalse(w.scale_gate(self.report))
        self.assertEqual(self.report['rollover_symbols'], 99)
        self.assertFalse(self.report['scale_checks']['full_rollover_coverage'])
        self.assertIn(x, self.report['rollover_missing']['current_hour_missing'])

    def test_preflight_cannot_replace_final_rsi_validation(self):
        x = self.symbols[-1]
        self.report['valid_updates'][x] = 0
        self.report['rest'][x]['history_count'] = 199
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['all_rsi_validated'])
        self.assertFalse(self.report['scale_checks']['full_history'])

    def test_preflight_missing_result_fails(self):
        self.report['preflight']['results'].pop(self.symbols[-1])
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['preflight_passed'])

    def test_preflight_wrong_history_count_fails(self):
        self.report['preflight']['results'][self.symbols[-1]]['history_count'] = 199
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['preflight_passed'])

    def test_preflight_wrong_selected_set_fails(self):
        self.report['preflight']['selected'][-1] = 'OTHER-USDT'
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['preflight_passed'])

    def test_preflight_failed_flag_rejects_complete_stream(self):
        self.report['preflight']['passed'] = False
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['preflight_passed'])

    def test_wrong_alignment_boundary_fails(self):
        self.report['rollover_alignment']['boundary_ms'] += s.HOUR
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['aligned_boundary_matched'])

    def test_same_hour_not_strict_rollover(self):
        self.report.update(collection_start_ms=self.boundary+1000,
                           collection_end_ms=self.boundary+181_100,
                           same_hour=True, collection_seconds=180.1)
        self.report['candle_frames_by_hour'].pop(str(self.boundary-s.HOUR))
        self.assertFalse(w.scale_gate(self.report))
        self.assertFalse(self.report['scale_checks']['actual_rollover_required'])

    def test_run_rejects_bad_alignment_before_collecting(self):
        with patch.object(s, 'now_ms', return_value=self.boundary-100_000), \
             patch.object(w, 'collect') as collect, \
             patch.object(w, 'validate_rest') as rest, \
             patch.object(s, 'summarize_metrics', return_value={}), \
             patch.object(w.Path, 'write_text') as write, patch('builtins.print'):
            code = w.run(180, self.symbols, preflight=self.report['preflight'],
                         alignment=self.report['rollover_alignment'], require_rollover=True)
        self.assertEqual(code, 1)
        collect.assert_not_called()
        rest.assert_not_called()
        data = json.loads(write.call_args.args[0])
        self.assertFalse(data['passed'])
        self.assertFalse(data['rollover_passed'])
        self.assertFalse(data['production_alerts'])
        self.assertIn('alignment invalid', data['fatal'])

    def test_selection_failure_writes_read_only_report(self):
        with patch.object(s, 'summarize_metrics', return_value={}), \
             patch.object(w.Path, 'write_text') as write, patch('builtins.print'):
            w.write_selection_failure(100, RuntimeError('preflight failed'),
                                      preflight={'passed':False})
        data = json.loads(write.call_args.args[0])
        self.assertEqual(data['pilot'], '100-symbol')
        self.assertFalse(data['passed'])
        self.assertFalse(data['rollover_passed'])
        self.assertFalse(data['production_alerts'])
        self.assertFalse(data['preflight']['passed'])
        self.assertIn('preflight failed', data['selection_error'])


if __name__ == '__main__':
    unittest.main()
