"""V1.5.8.5.3: offline regression tests for full-market qualification/rollover.
No real network, Telegram, production state, or waiting for a real hour.
"""
import copy
import json
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import scanner as s
import ws_probe as w
import ws_universe as u
import ws_market_probe as m

HOUR = 500 * s.HOUR
NOW = HOUR + 1000


def symbols(n):
    return tuple(f'TEST{i:04d}-USDT' for i in range(n))


def candles(count=200, anchor=HOUR):
    return [{'time': anchor - i * s.HOUR, 'close': str(100 + i % 11)}
            for i in range(count - 1, -1, -1)]


def eligible():
    return {'status': 'eligible', 'history_count': 200,
            'reference_hour': HOUR}


def short_history():
    return {'status': 'short_history', 'history_count': 131,
            'reference_hour': HOUR}


def universe(count=103, short=1):
    good = list(symbols(count))
    bad = [f'NEW{i:03d}-USDT' for i in range(short)]
    active = sorted(good + bad)
    return {'active': active, 'active_at_end': active.copy(),
            'eligible': good, 'short_history': bad, 'unresolved': [],
            'unchecked': [], 'passed': True,
            'results': {**{x: eligible() for x in good},
                        **{x: short_history() for x in bad}},
            'groups': [list(g) for g in u.partition(good)]}


class OfflineTest(unittest.TestCase):
    def setUp(self):
        for module, name in ((m, 'log'), (w, 'log')):
            p = patch.object(module, name)
            p.start()
            self.addCleanup(p.stop)
        p = patch.object(s, 'bingx', side_effect=AssertionError('unexpected REST call'))
        p.start()
        self.addCleanup(p.stop)


class UniverseTests(OfflineTest):
    def test_discover_active_filters_contracts(self):
        rows = [dict(symbol=x, currency='USDT', status=1)
                for x in ('A-USDT', 'B-USDT', 'C-USDT')]
        rows += [dict(symbol='OLD-USDT', currency='USDT', status=0),
                 dict(symbol='X-USDC', currency='USDC', status=1),
                 dict(symbol='X-USDT', currency='USDC', status=1)]
        with patch.object(s, 'bingx', side_effect=[rows, [{'symbol': 'B-USDT'}]]) as api:
            self.assertEqual(u.discover_active(), ('A-USDT', 'C-USDT'))
        self.assertEqual([c.args[0] for c in api.call_args_list], [u.CONTRACTS, u.TRADFI])

    def test_discovery_rejects_empty_or_invalid_response(self):
        for rows in ([], None, {}):
            with self.subTest(rows=rows), patch.object(s, 'bingx', side_effect=[rows, []]):
                with self.assertRaises(ValueError):
                    u.discover_active()

    def test_exact_200_unsorted(self):
        rows = list(reversed(candles()))
        self.assertEqual(u.inspect_history(rows, NOW), eligible())

    def test_history_counts_131_175_199(self):
        for count in (131, 175, 199):
            with self.subTest(count=count):
                r = u.inspect_history(candles(count), NOW)
                self.assertEqual(r['status'], 'short_history')
                self.assertEqual(r['history_count'], count)

    def test_identical_duplicate_does_not_inflate_count(self):
        rows = candles(199)
        self.assertEqual(u.inspect_history(rows + [rows[0].copy()], NOW)['history_count'], 199)

    def test_gap_rejected(self):
        rows = candles()
        del rows[50]
        with self.assertRaises(ValueError):
            u.inspect_history(rows, NOW)

    def test_conflicting_duplicate_rejected(self):
        rows = candles()
        with self.assertRaises(ValueError):
            u.inspect_history(rows + [dict(rows[0], close='999')], NOW)

    def test_old_and_future_reference_rejected(self):
        for anchor in (HOUR - s.HOUR, HOUR + s.HOUR):
            with self.subTest(anchor=anchor), self.assertRaises(ValueError):
                u.inspect_history(candles(anchor=anchor), NOW)

    def test_invalid_timestamp_or_price_rejected(self):
        for changes in ({'time': True}, {'time': HOUR + 1},
                        {'close': 'NaN'}, {'close': 'inf'}, {'close': '0'}):
            rows = candles()
            rows[-1].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                u.inspect_history(rows, NOW)

    def test_short_history_requires_two_observations(self):
        with patch.object(s, 'now_ms', return_value=NOW), \
             patch.object(s, 'bingx', side_effect=[candles(175), candles(175)]) as api:
            r = u.qualify_symbol('A-USDT')
        self.assertEqual(r['status'], 'short_history')
        self.assertEqual(r['history_count'], 175)
        self.assertEqual(api.call_count, 2)

    def test_recovery_to_eligible(self):
        with patch.object(s, 'now_ms', return_value=NOW), \
             patch.object(s, 'bingx', side_effect=[RuntimeError('API'), candles()]):
            r = u.qualify_symbol('A-USDT')
        self.assertEqual(r['status'], 'eligible')
        self.assertEqual(r['attempts'][0]['status'], 'unresolved')

    def test_api_failure_not_silent_exclusion(self):
        with patch.object(s, 'now_ms', return_value=NOW), \
             patch.object(s, 'bingx', side_effect=[candles(131), RuntimeError('API')]):
            self.assertEqual(u.qualify_symbol('A-USDT')['status'], 'unresolved')

    def test_request_crossing_hour_retried(self):
        later = HOUR + s.HOUR
        with patch.object(s, 'now_ms', side_effect=[NOW, later, later, later + 1]), \
             patch.object(s, 'bingx', side_effect=[candles(), candles(anchor=later)]):
            r = u.qualify_symbol('A-USDT')
        self.assertEqual(r['status'], 'eligible')
        self.assertEqual(r['reference_hour'], later)
        self.assertEqual(r['attempts'][0]['status'], 'unresolved')

    def test_partition_all_545(self):
        groups = u.partition(symbols(545))
        self.assertEqual(list(map(len, groups)), [100] * 5 + [45])
        self.assertEqual(tuple(x for g in groups for x in g), symbols(545))

    def test_partition_rejects_empty_or_duplicate(self):
        for seq in ((), ('A-USDT', 'A-USDT')):
            with self.subTest(seq=seq), self.assertRaises(ValueError):
                u.partition(seq)

    def test_universe_complete_accounting(self):
        active = ('A-USDT', 'B-USDT')
        with patch.object(u, 'discover_active', return_value=active), \
             patch.object(u, 'qualify_symbol', side_effect=[eligible(), short_history()]), \
             patch('builtins.print'):
            r = u.qualify_universe()
        self.assertTrue(r['passed'])
        self.assertTrue(r['accounting_ok'])
        self.assertEqual(r['eligible'], ['A-USDT'])
        self.assertEqual(r['short_history'], ['B-USDT'])
        self.assertEqual(r['unchecked_count'], 0)

    def test_universe_unresolved_fails(self):
        with patch.object(u, 'discover_active', return_value=('A-USDT', 'B-USDT')), \
             patch.object(u, 'qualify_symbol', side_effect=[eligible()] + [{'status': 'unresolved'}] * 3) as qualify, \
             patch.object(u.time, 'sleep') as sleep, patch('builtins.print'):
            r = u.qualify_universe()
        self.assertFalse(r['passed'])
        self.assertEqual(r['unresolved'], ['B-USDT'])
        self.assertEqual(r['deferred_rounds'], 2)
        self.assertEqual(qualify.call_count, 4)
        self.assertEqual(sleep.call_count, 2)
        self.assertTrue(r['accounting_ok'])
        self.assertNotIn('fatal', r)

    def test_universe_changes_fail(self):
        with patch.object(u, 'discover_active', side_effect=[('A-USDT',), ('A-USDT', 'B-USDT')]), \
             patch.object(u, 'qualify_symbol', return_value=eligible()), patch('builtins.print'):
            r = u.qualify_universe()
        self.assertFalse(r['passed'])
        self.assertEqual(r['added'], ['B-USDT'])

    def test_qualification_budget_fails_with_unchecked(self):
        with patch.object(u, 'discover_active', return_value=('A-USDT',)), \
             patch.object(u, 'MAX_QUALIFICATION_SECONDS', 0), patch('builtins.print'):
            r = u.qualify_universe()
        self.assertFalse(r['passed'])
        self.assertEqual(r['unchecked'], ['A-USDT'])


class AcceptanceTests(OfflineTest):
    def test_all_groups_required(self):
        r = universe(545)
        groups = m.require_universe(r)
        self.assertEqual(sum(map(len, groups)), 545)
        self.assertEqual(len(groups), 6)

    def test_reject_inconsistent_universe(self):
        original = universe()
        for change in ('unchecked', 'unresolved', 'omitted', 'duplicate',
                       'history', 'changed', 'groups', 'failed'):
            r = copy.deepcopy(original)
            x = r['eligible'][0]
            if change in ('unchecked', 'unresolved'):
                r[change].append(x)
            elif change == 'omitted':
                r['results'].pop(x)
            elif change == 'duplicate':
                r['eligible'].append(x)
            elif change == 'history':
                r['results'][x]['history_count'] = 199
            elif change == 'changed':
                r['active_at_end'].append('NEW-USDT')
            elif change == 'groups':
                r['groups'].pop()
            else:
                r['passed'] = False
            with self.subTest(change=change), self.assertRaises(ValueError):
                m.require_universe(r)

    def test_alignment_waits_for_one_common_boundary(self):
        clock = [HOUR - 200_000]
        start = clock[0]
        def sleep(seconds):
            clock[0] += round(seconds * 1000)
        with patch.object(s, 'now_ms', side_effect=lambda: clock[0]), \
             patch.object(m.time, 'monotonic', side_effect=lambda: (clock[0]-start)/1000), \
             patch.object(m.time, 'sleep', side_effect=sleep):
            self.assertEqual(m.align_start(), HOUR)
        self.assertEqual(clock[0], HOUR - m.START_BEFORE * 1000)

    def test_alignment_late_uses_next_hour(self):
        clock = [HOUR - 60_000]
        start = clock[0]
        def sleep(seconds):
            clock[0] += round(seconds * 1000)
        with patch.object(s, 'now_ms', side_effect=lambda: clock[0]), \
             patch.object(m.time, 'monotonic', side_effect=lambda: (clock[0]-start)/1000), \
             patch.object(m.time, 'sleep', side_effect=sleep):
            self.assertEqual(m.align_start(), HOUR + s.HOUR)
        self.assertEqual(clock[0], HOUR + s.HOUR - m.START_BEFORE * 1000)

    def test_alignment_budget_rejects(self):
        with patch.object(s, 'now_ms', return_value=HOUR-500_000), \
             patch.object(m, 'MAX_ALIGN_WAIT', 1):
            with self.assertRaises(RuntimeError):
                m.align_start()


def fill_group(g, boundary, cutoff):
    r = g.report
    r.update(connections=1, ping=2, pong=2, trade_frames=1,
             subscribed_ms=boundary-140_000,
             acknowledgements=dict.fromkeys(g.topics, True),
             subscriptions=dict.fromkeys(g.topics, 1),
             candle_frames=dict.fromkeys(g.symbols, 4),
             candle_frames_by_hour={str(boundary-s.HOUR): dict.fromkeys(g.symbols, 2),
                                    str(boundary): dict.fromkeys(g.symbols, 2)},
             latest_candle_hours=dict.fromkeys(g.symbols, boundary))
    g.latest = {x: ({'time': boundary, 'close': '100'}, cutoff-1000) for x in g.symbols}


class GroupTests(OfflineTest):
    def setUp(self):
        super().setUp()
        self.g = m.Group(1, symbols(3))
        self.cutoff = HOUR + 180_000
        fill_group(self.g, HOUR, self.cutoff)

    def test_partial_group_valid(self):
        c, missing = self.g.checks(HOUR, self.cutoff)
        self.assertTrue(all(c.values()), c)
        self.assertFalse(any(missing.values()))

    def test_gate_rejects_missing_previous_and_current(self):
        x = self.g.symbols[-1]
        for hour, key, missing_key in ((HOUR-s.HOUR, 'previous_hour_complete', 'previous_hour_missing'),
                                       (HOUR, 'current_hour_complete', 'current_hour_missing')):
            self.g.report['candle_frames_by_hour'][str(hour)][x] = 1
            c, missing = self.g.checks(HOUR, self.cutoff)
            self.assertFalse(c[key])
            self.assertIn(x, missing[missing_key])

    def test_stale_wrong_hour_and_future_receive(self):
        x = self.g.symbols[-1]
        for row_hour, stamp in ((HOUR, self.cutoff-31_000),
                                (HOUR-s.HOUR, self.cutoff-1000),
                                (HOUR, self.cutoff+1)):
            self.g.latest[x] = ({'time': row_hour, 'close': '100'}, stamp)
            c, missing = self.g.checks(HOUR, self.cutoff)
            self.assertFalse(c['all_symbols_fresh'])
            self.assertIn(x, missing['current_hour_stale'])

    def test_transport_errors_and_late_subscriptions(self):
        r = self.g.report
        r['subscribed_ms'] = HOUR-119_000
        r['acknowledgements'].pop(self.g.topics[0])
        r['subscriptions'][self.g.topics[-1]] = 2
        r['connections'] = 2
        r['pong'] = 1
        r['trade_frames'] = 0
        r['disconnects'] = 1
        c, _ = self.g.checks(HOUR, self.cutoff)
        for key in ('subscribed_before_boundary', 'all_acknowledged', 'all_subscribed_once',
                    'single_connection', 'heartbeat_ok', 'trade_control_ok', 'no_errors'):
            self.assertFalse(c[key], key)

    def test_late_previous_not_overwrite_live(self):
        x = self.g.symbols[0]
        self.g.latest[x] = ({'time': HOUR, 'close': '101'}, HOUR+1)
        raw = json.dumps({'code': 0, 'dataType': x+'@kline_1h', 's': x,
                          'data': [{'T': HOUR-s.HOUR, 'c': '999'}]})
        w.handle_frame(Mock(), raw, self.g.report, {}, self.g.latest, HOUR+2)
        self.assertEqual(self.g.latest[x][0]['close'], '101')
        self.assertEqual(self.g.report['late_previous_updates'], 1)

    def test_worker_connection_failure_recorded(self):
        g = m.Group(1, symbols(1))
        fake = SimpleNamespace(create_connection=Mock(side_effect=OSError('offline')))
        with patch.dict('sys.modules', {'websocket': fake}):
            g.worker(threading.Event(), HOUR)
        self.assertEqual(g.report['connection_errors'], 1)
        self.assertIn('offline', g.report['fatal'])

    def test_worker_subscribes_and_detects_closed_stream(self):
        g = m.Group(1, symbols(2))
        class Timeout(Exception):
            pass
        ws = Mock()
        ws.recv.return_value = ''
        fake = SimpleNamespace(create_connection=Mock(return_value=ws),
                               WebSocketTimeoutException=Timeout)
        stop = Mock()
        stop.is_set.return_value = False
        stop.wait.return_value = False
        with patch.dict('sys.modules', {'websocket': fake}), \
             patch.object(s, 'now_ms', return_value=HOUR-145_000):
            g.worker(stop, HOUR)
        topics = [json.loads(c.args[0])['dataType'] for c in ws.send.call_args_list]
        self.assertEqual(topics, list(g.topics))
        self.assertEqual(g.report['disconnects'], 1)
        self.assertEqual(g.report['connections'], 1)
        ws.close.assert_called_once()


class CoordinatorTests(OfflineTest):
    def simulate(self, defect=None):
        groups = u.partition(symbols(203))
        start = HOUR-155_000
        end = HOUR + (300_000 if defect else 180_000)
        clock = [start]
        class FakeThread:
            def __init__(self, target, args, **kwargs):
                self.g = target.__self__
                self.ident = None
            def start(self):
                self.ident = 1
                fill_group(self.g, HOUR, end)
                if defect and self.g.number == 3:
                    x = self.g.symbols[-1]
                    self.g.latest.pop(x)
                    self.g.report['candle_frames_by_hour'][str(HOUR)].pop(x)
            def join(self, timeout):
                pass
            def is_alive(self):
                return False
        class FakeEvent:
            def __init__(self):
                self.flag = False
            def set(self):
                self.flag = True
            def is_set(self):
                return self.flag
            def wait(self, seconds):
                clock[0] = end
                return self.flag
        report = {}
        with patch.object(m.threading, 'Thread', FakeThread), \
             patch.object(m.threading, 'Event', FakeEvent), \
             patch.object(s, 'now_ms', side_effect=lambda: clock[0]), \
             patch.object(m.time, 'monotonic', side_effect=lambda: (clock[0]-start)/1000):
            latest = m.collect_all(groups, HOUR, report)
        return latest, report

    def test_common_rollover_all_groups(self):
        latest, r = self.simulate()
        self.assertEqual(set(latest), set(symbols(203)))
        self.assertTrue(r['ws_passed'])
        self.assertEqual(r['rollover_symbols'], 203)
        self.assertEqual(r['ws_coverage_pct'], 100)
        self.assertEqual(r['rollover_post_seconds'], 180)
        self.assertEqual(r['rollover_stop_reason'], 'coverage_complete')
        self.assertEqual(len(r['groups']), 3)

    def test_one_missing_symbol_fails_entire_market(self):
        latest, r = self.simulate(defect=True)
        self.assertEqual(len(latest), 202)
        self.assertFalse(r['ws_passed'])
        self.assertEqual(r['rollover_stop_reason'], 'post_window_cap')
        self.assertEqual(r['rollover_symbols'], 202)

    def test_invalid_start_rejected(self):
        with patch.object(s, 'now_ms', return_value=HOUR-100_000):
            with self.assertRaises(RuntimeError):
                m.collect_all((symbols(2),), HOUR, {})


class RestAndRecheckTests(OfflineTest):
    def setUp(self):
        super().setUp()
        self.x = symbols(3)
        self.row = candles()[-1]
        self.latest = dict.fromkeys(self.x, (self.row, NOW))
        self.history = candles()[:-1]

    def test_rest_validates_exact_200_and_same_hour(self):
        report = {}
        with patch.object(s, 'bingx', return_value=self.history) as api:
            self.assertTrue(m.validate_market(self.latest, self.x, HOUR, report))
        self.assertEqual(api.call_count, len(self.x))
        self.assertTrue(all(c.kwargs['endTime'] == HOUR-1 for c in api.call_args_list))
        expected = s.validate_candles(self.history+[self.row], 0, NOW)[2]
        for r in report['rest'].values():
            self.assertEqual(r['history_count'], 200)
            self.assertAlmostEqual(r['rsi6'], expected, places=12)

    def test_missing_history_and_wrong_hour_fail(self):
        latest = dict(self.latest)
        latest[self.x[0]] = ({'time': HOUR-s.HOUR, 'close': '100'}, NOW)
        latest.pop(self.x[1])
        report = {}
        with patch.object(w, 'anchored_history', return_value=(self.history[1:], False)):
            self.assertFalse(m.validate_market(latest, self.x, HOUR, report))
        self.assertTrue(all(r['status'] == 'failed' for r in report['rest'].values()))

    def test_gap_fails_even_with_200_rows(self):
        history = self.history.copy()
        history[10] = dict(history[10], time=history[10]['time']+1)
        with patch.object(w, 'anchored_history', return_value=(history, False)):
            self.assertFalse(m.validate_market(self.latest, self.x, HOUR, {}))

    def test_recheck_preserves_short_contracts(self):
        r = universe(3)
        with patch.object(s, 'now_ms', return_value=NOW), \
             patch.object(u, 'qualify_symbol', return_value=short_history()), \
             patch.object(u, 'discover_active', return_value=tuple(r['active'])):
            self.assertTrue(m.recheck_universe(r, HOUR, {}))

    def test_newly_eligible_contract_fails_recheck(self):
        r = universe(3)
        with patch.object(s, 'now_ms', return_value=NOW), \
             patch.object(u, 'qualify_symbol', return_value=eligible()), \
             patch.object(u, 'discover_active', return_value=tuple(r['active'])):
            self.assertFalse(m.recheck_universe(r, HOUR, {}))

    def test_listing_change_fails_recheck(self):
        r = universe(3, short=0)
        with patch.object(u, 'discover_active', return_value=tuple(r['active']+['ADDED-USDT'])):
            self.assertFalse(m.recheck_universe(r, HOUR, {}))

    def test_recheck_wrong_hour_rejected(self):
        with patch.object(s, 'now_ms', return_value=HOUR+s.HOUR):
            with self.assertRaises(RuntimeError):
                m.recheck_universe(universe(3), HOUR, {})


class RunTests(OfflineTest):
    def test_run_fails_closed_on_unqualified_universe(self):
        r = universe(3)
        r['passed'] = False
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'ws_report.json'
            with patch.object(m, 'REPORT', path), patch.object(u, 'qualify_universe', return_value=r), \
                 patch.object(m, 'align_start') as align, patch.object(s, 'summarize_metrics', return_value={}):
                self.assertEqual(m.run(), 1)
            data = json.loads(path.read_text())
        align.assert_not_called()
        self.assertFalse(data['passed'])
        self.assertFalse(data['production_alerts'])

    def test_run_does_not_accept_partial_websocket(self):
        def collect(groups, boundary, report):
            report['ws_passed'] = False
            return {}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'ws_report.json'
            with patch.object(m, 'REPORT', path), \
                 patch.object(u, 'qualify_universe', return_value=universe(3)), \
                 patch.object(m, 'align_start', return_value=HOUR), \
                 patch.object(m, 'collect_all', side_effect=collect), \
                 patch.object(m, 'validate_market') as validate, \
                 patch.object(s, 'summarize_metrics', return_value={}):
                self.assertEqual(m.run(), 1)
            data = json.loads(path.read_text())
        validate.assert_not_called()
        self.assertFalse(data['rollover_passed'])

    def test_run_success_and_recheck_failure(self):
        r = universe(103)
        def collect(groups, boundary, report):
            report.update(ws_passed=True, rollover_observed=True,
                          rollover_symbols=103, ws_coverage_pct=100.0)
            return {}
        def validate(latest, eligible_symbols, boundary, report):
            report['rest'] = {x: {'status': 'ok'} for x in eligible_symbols}
            return True
        for recheck in (True, False):
            with self.subTest(recheck=recheck), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp)/'ws_report.json'
                with patch.object(m, 'REPORT', path), \
                     patch.object(u, 'qualify_universe', return_value=r), \
                     patch.object(m, 'align_start', return_value=HOUR), \
                     patch.object(m, 'collect_all', side_effect=collect), \
                     patch.object(m, 'validate_market', side_effect=validate), \
                     patch.object(m, 'recheck_universe', return_value=recheck), \
                     patch.object(s, 'summarize_metrics', return_value={}):
                    self.assertEqual(m.run(), int(not recheck))
                data = json.loads(path.read_text())
                self.assertEqual(data['passed'], recheck)
                self.assertEqual(data['rollover_passed'], recheck)
                self.assertEqual(data['rsi_coverage_pct'], 100.0)
                self.assertFalse(data['production_alerts'])



class DeferredQualificationTests(OfflineTest):
    def run_sweep(self, active, outcomes):
        with patch.object(u, 'discover_active', return_value=tuple(active)), \
             patch.object(u, 'qualify_symbol', side_effect=outcomes) as qualify, \
             patch.object(u.time, 'sleep') as sleep, patch('builtins.print'):
            report = u.qualify_universe()
        return report, [c.args[0] for c in qualify.call_args_list], sleep

    def test_recover_first_round_only_unresolved(self):
        old = {'status': 'unresolved', 'attempts': [
            {'status': 'unresolved', 'reason': 'hour changed during request'},
            {'status': 'unresolved', 'reason': 'current candle unavailable'}]}
        r, calls, sleep = self.run_sweep(('A-USDT', 'BTR-USDT', 'C-USDT'),
                                        [eligible(), old, eligible(), eligible()])
        self.assertTrue(r['passed'])
        self.assertEqual(calls, ['A-USDT', 'BTR-USDT', 'C-USDT', 'BTR-USDT'])
        self.assertEqual(r['eligible'], ['A-USDT', 'BTR-USDT', 'C-USDT'])
        self.assertEqual(r['unresolved_count'], 0)
        self.assertEqual(r['deferred_rounds'], 1)
        self.assertEqual(r['deferred_retries']['BTR-USDT'][0]['previous'], old)
        self.assertEqual(r['results']['BTR-USDT'], eligible())
        sleep.assert_called_once_with(u.DEFERRED_RETRY_DELAY_SECONDS)
        self.assertEqual(m.require_universe(r), (tuple(r['eligible']),))

    def test_second_round_retries_only_remaining_contracts(self):
        bad = {'status': 'unresolved', 'attempts': []}
        r, calls, sleep = self.run_sweep(('A-USDT', 'B-USDT', 'C-USDT'),
            [eligible(), bad, bad, eligible(), bad, eligible()])
        self.assertTrue(r['passed'])
        self.assertEqual(calls, ['A-USDT', 'B-USDT', 'C-USDT', 'B-USDT', 'C-USDT', 'C-USDT'])
        self.assertEqual(r['deferred_rounds'], 2)
        self.assertEqual(len(r['deferred_retries']['B-USDT']), 1)
        self.assertEqual([a['round'] for a in r['deferred_retries']['C-USDT']], [1, 2])
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(r['eligible_count'], 3)
        self.assertEqual(r['unresolved_count'], 0)

    def test_deferred_short_history_is_not_eligible(self):
        bad = {'status': 'unresolved'}
        short = dict(short_history(), attempts=[short_history(), short_history()])
        r, calls, sleep = self.run_sweep(('A-USDT', 'B-USDT'), [eligible(), bad, short])
        self.assertTrue(r['passed'])
        self.assertEqual(r['short_history'], ['B-USDT'])
        self.assertEqual(r['eligible'], ['A-USDT'])
        self.assertEqual(r['results']['B-USDT'], short)
        self.assertEqual(calls, ['A-USDT', 'B-USDT', 'B-USDT'])
        sleep.assert_called_once()

    def test_no_deferred_calls_for_resolved_inventory(self):
        r, calls, sleep = self.run_sweep(('A-USDT', 'B-USDT'), [eligible(), short_history()])
        self.assertTrue(r['passed'])
        self.assertEqual(calls, ['A-USDT', 'B-USDT'])
        self.assertEqual(r['deferred_rounds'], 0)
        self.assertEqual(r['deferred_retries'], {})
        sleep.assert_not_called()

    def test_budget_prevents_deferred_wait(self):
        with patch.object(u, 'discover_active', return_value=('A-USDT',)), \
             patch.object(u, 'qualify_symbol', return_value={'status': 'unresolved'}) as qualify, \
             patch.object(u.time, 'monotonic', side_effect=[0, 0, 1790, 1790]), \
             patch.object(u.time, 'sleep') as sleep, patch('builtins.print'):
            r = u.qualify_universe()
        self.assertFalse(r['passed'])
        self.assertIn('budget exhausted before deferred retry', r['fatal'])
        self.assertEqual(r['unresolved'], ['A-USDT'])
        self.assertEqual(r['unchecked_count'], 0)
        self.assertEqual(r['deferred_rounds'], 0)
        qualify.assert_called_once()
        sleep.assert_not_called()

    def test_budget_expires_during_deferred_wait(self):
        clock = [0]
        def sleep(seconds):
            clock[0] = u.MAX_QUALIFICATION_SECONDS
        with patch.object(u, 'discover_active', return_value=('A-USDT',)), \
             patch.object(u, 'qualify_symbol', return_value={'status': 'unresolved'}) as qualify, \
             patch.object(u.time, 'monotonic', side_effect=lambda: clock[0]), \
             patch.object(u.time, 'sleep', side_effect=sleep), patch('builtins.print'):
            r = u.qualify_universe()
        self.assertFalse(r['passed'])
        self.assertIn('budget exceeded during deferred retry', r['fatal'])
        self.assertEqual(r['unresolved'], ['A-USDT'])
        qualify.assert_called_once()

    def test_rollover_failure_recovered_with_real_qualification(self):
        later = HOUR + s.HOUR
        # BTR starts before the boundary, then receives the old candle.
        # The deferred pass receives 200 real consecutive new-hour candles.
        clock = [NOW, later-1, later, later+1, later+2,
                 later+20_000, later+20_001, later+20_002]
        with patch.object(u, 'discover_active', return_value=('BTR-USDT',)), \
             patch.object(s, 'now_ms', side_effect=clock), \
             patch.object(s, 'bingx', side_effect=[candles(), candles(), candles(anchor=later)]) as api, \
             patch.object(u.time, 'sleep'), patch('builtins.print'):
            r = u.qualify_universe()
        self.assertTrue(r['passed'])
        self.assertEqual(api.call_count, 3)
        history = r['deferred_retries']['BTR-USDT'][0]['previous']['attempts']
        self.assertIn('hour changed during request', history[0]['reason'])
        self.assertIn('current candle unavailable', history[1]['reason'])
        self.assertEqual(r['results']['BTR-USDT']['reference_hour'], later)
        self.assertEqual(r['results']['BTR-USDT']['history_count'], 200)

    def test_inventory_change_after_recovery_still_fails(self):
        with patch.object(u, 'discover_active', side_effect=[('A-USDT',), ('A-USDT', 'B-USDT')]), \
             patch.object(u, 'qualify_symbol', side_effect=[{'status': 'unresolved'}, eligible()]), \
             patch.object(u.time, 'sleep'), patch('builtins.print'):
            r = u.qualify_universe()
        self.assertFalse(r['passed'])
        self.assertTrue(r['universe_changed'])
        self.assertEqual(r['added'], ['B-USDT'])
        self.assertEqual(r['eligible_count'], 1)
        self.assertEqual(r['unresolved_count'], 0)


class FailureReportTests(OfflineTest):
    def execute(self, r, **overrides):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'ws_report.json'
            defaults = dict(align_start=Mock(return_value=HOUR),
                            collect_all=Mock(side_effect=AssertionError('unexpected collection')),
                            validate_market=Mock(side_effect=AssertionError('unexpected REST validation')),
                            recheck_universe=Mock(side_effect=AssertionError('unexpected recheck')))
            defaults.update(overrides)
            with patch.object(m, 'REPORT', path), \
                 patch.object(u, 'qualify_universe', return_value=r), \
                 patch.multiple(m, **defaults), \
                 patch.object(s, 'summarize_metrics', return_value={}):
                code = m.run()
                data = json.loads(path.read_text())
        return code, data, defaults

    def test_run22_counts_preserved_without_websocket(self):
        r = universe(542, short=2)
        r['active'] = sorted(r['active'] + ['BTR-USDT'])
        r['active_at_end'] = r['active'].copy()
        r['unresolved'] = ['BTR-USDT']
        r['results']['BTR-USDT'] = {'status': 'unresolved'}
        r['passed'] = False
        code, data, mocks = self.execute(r)
        self.assertEqual(code, 1)
        self.assertEqual((data['active_count'], data['eligible_count'],
                          data['short_history_count'], data['unresolved_count'],
                          data['unchecked_count']), (545, 542, 2, 1, 0))
        self.assertEqual(data['stage'], 'qualification')
        self.assertFalse(data['universe_qualified'])
        self.assertFalse(data['ws_started'])
        self.assertFalse(data['rest_validation_started'])
        self.assertFalse(data['rollover_passed'])
        self.assertFalse(data['production_alerts'])
        self.assertEqual(data['ws_coverage_pct'], 0.0)
        self.assertEqual(data['rsi_coverage_pct'], 0.0)
        self.assertEqual(data['rollover_symbols'], 0)
        for fn in mocks.values():
            fn.assert_not_called()

    def test_alignment_failure_preserves_qualification(self):
        code, data, mocks = self.execute(universe(103),
            align_start=Mock(side_effect=RuntimeError('alignment failed')))
        self.assertEqual(code, 1)
        self.assertEqual(data['stage'], 'alignment')
        self.assertEqual(data['eligible_count'], 103)
        self.assertEqual(data['group_count'], 2)
        self.assertTrue(data['universe_qualified'])
        self.assertFalse(data['ws_started'])
        mocks['collect_all'].assert_not_called()

    def test_websocket_failure_reports_stage(self):
        def collect(groups, boundary, report):
            report.update(ws_passed=False, ws_coverage_pct=50.0, rollover_symbols=1)
            return {}
        code, data, mocks = self.execute(universe(2), collect_all=Mock(side_effect=collect))
        self.assertEqual(code, 1)
        self.assertEqual(data['stage'], 'websocket')
        self.assertTrue(data['ws_started'])
        self.assertFalse(data['rest_validation_started'])
        self.assertEqual(data['ws_coverage_pct'], 50.0)
        self.assertEqual(data['rollover_symbols'], 1)
        mocks['validate_market'].assert_not_called()

    def test_rest_failure_preserves_partial_validation(self):
        def collect(groups, boundary, report):
            report.update(ws_passed=True, ws_coverage_pct=100.0, rollover_symbols=2)
            return {}
        def validate(latest, eligible_symbols, boundary, report):
            report['rest'] = {eligible_symbols[0]: {'status': 'ok'}}
            raise RuntimeError('REST validation budget exceeded')
        code, data, mocks = self.execute(universe(2), collect_all=Mock(side_effect=collect),
                                         validate_market=Mock(side_effect=validate))
        self.assertEqual(code, 1)
        self.assertEqual(data['stage'], 'rest_validation')
        self.assertTrue(data['ws_started'])
        self.assertTrue(data['rest_validation_started'])
        self.assertEqual(data['rsi_validated_count'], 1)
        self.assertEqual(data['rsi_coverage_pct'], 50.0)
        self.assertFalse(data['passed'])
        mocks['recheck_universe'].assert_not_called()

    def test_success_reports_complete_and_no_production(self):
        def collect(groups, boundary, report):
            report.update(ws_passed=True, ws_coverage_pct=100.0, rollover_symbols=2,
                          rollover_observed=True)
            return {}
        def validate(latest, eligible_symbols, boundary, report):
            report['rest'] = {x: {'status': 'ok'} for x in eligible_symbols}
            return True
        code, data, _ = self.execute(universe(2), collect_all=Mock(side_effect=collect),
            validate_market=Mock(side_effect=validate), recheck_universe=Mock(return_value=True))
        self.assertEqual(code, 0)
        self.assertEqual(data['stage'], 'complete')
        self.assertTrue(data['passed'])
        self.assertTrue(data['rollover_passed'])
        self.assertTrue(data['rest_validation_started'])
        self.assertFalse(data['production_alerts'])
        self.assertEqual(data['rsi_coverage_pct'], 100.0)


if __name__ == '__main__':
    unittest.main()
