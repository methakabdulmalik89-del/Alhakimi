"""V1.6.6.3: offline regressions for the full-market hybrid field audit.

Real store, recovery workers, RSI6, signal detector and reader logic; injected
REST replies, WebSocket frames and wall clock. No external API or Telegram.
The controlled rollover pauses all readers at recv() before advancing time,
so a test cannot accidentally cross the boundary inside an observation.
"""
import json
import tempfile
import threading
import time
import unittest
from collections import Counter, deque
from pathlib import Path
from unittest.mock import patch

import websocket
import candle_history as h
import hybrid_market_probe as m

A = 500_000 * h.HOUR
SYMBOLS = ('BTC-USDT', 'ETH-USDT')


def rows(anchor=A, count=200):
    return [{'time': t, 'close': str(100 + t // h.HOUR % 2)}
            for t in range(anchor - (count-1)*h.HOUR, anchor+h.HOUR, h.HOUR)]


class ControlledClock:
    """Change the wall clock only after every reader is between frames."""
    def __init__(self, expected_readers=2):
        self.value = A + 20_000
        self.expected = expected_readers
        self.condition = threading.Condition()
        self.pausing = False
        self.paused = set()

    def __call__(self):
        with self.condition:
            return self.value

    def before_receive(self):
        with self.condition:
            if self.pausing:
                self.paused.add(threading.get_ident())
                self.condition.notify_all()
                if not self.condition.wait_for(lambda: not self.pausing, timeout=5):
                    raise TimeoutError('simulated rollover barrier timed out')

    def rollover(self):
        with self.condition:
            self.pausing = True
            self.paused.clear()
            try:
                if not self.condition.wait_for(
                        lambda: len(self.paused) == self.expected, timeout=5):
                    raise TimeoutError('readers did not reach rollover barrier')
                self.value = A + h.HOUR + 20_000
            finally:
                self.pausing = False
                self.condition.notify_all()


class FakeSocket:
    def __init__(self, clock, *, bad_subscription=False, omit_ack=False):
        self.clock = clock
        self.bad_subscription = bad_subscription
        self.omit_ack = omit_ack
        self.queue = deque()
        self.topics = []
        self.index = 0
        self.prices = Counter()
        self.closed = False
        self.pongs = 0

    def settimeout(self, value):
        pass

    def send(self, raw):
        if raw == 'Pong':
            self.pongs += 1
            return
        obj = json.loads(raw)
        self.topics.append(obj['dataType'])
        if not self.omit_ack:
            self.queue.append(json.dumps({'id': obj['id'],
                                          'code': 100410 if self.bad_subscription else 0,
                                          'data': None}))
        self.queue.append('Ping')

    def recv(self):
        time.sleep(.003)
        self.clock.before_receive()
        if self.queue:
            return self.queue.popleft()
        self.index += 1
        if self.index % 10 == 0:
            return 'Ping'
        topic = self.topics[(self.index-1) % len(self.topics)]
        symbol = topic.split('@')[0]
        self.prices[symbol] += 1
        # Alternating extreme closes on real Wilder RSI; synthetic prices only.
        close = '1' if self.prices[symbol] % 2 else '1000000'
        return json.dumps({'code': 0, 'dataType': topic, 's': symbol,
                           'data': [{'T': h.hour(self.clock()), 'c': close}]})

    def close(self, timeout=1):
        self.closed = True


class MarketProbeTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.store = h.HistoryStore(Path(folder.name) / 'history.sqlite3')
        self.clock = ControlledClock()
        self.calls = Counter()
        self.sockets = []
        # Any accidental transport or delivery must fail the test immediately.
        for target in ('scanner.urlopen', 'scanner.deliver', 'websocket.create_connection'):
            p = patch(target, side_effect=AssertionError('external I/O prohibited'))
            p.start()
            self.addCleanup(p.stop)

    def qualify(self, fetch, discover=lambda: SYMBOLS):
        report = {}
        eligible = m.qualify(self.store, report, clock=self.clock, fetch=fetch,
                             discover=discover, sleep=lambda _: None)
        return eligible, report

    def fetch(self, symbol, limit):
        self.calls[(symbol, limit)] += 1
        return rows(h.hour(self.clock()), limit)

    def seed(self):
        for symbol in SYMBOLS:
            self.store.save_rest(symbol, rows(), A+15_000, A+16_000)

    def connect(self, *args, **kwargs):
        sock = FakeSocket(self.clock)
        self.sockets.append(sock)
        return sock

    def test_qualification_and_confirmed_short_history(self):
        def fetch(symbol, limit):
            self.calls[symbol] += 1
            return rows(count=200 if symbol == SYMBOLS[0] else 10)
        eligible, report = self.qualify(fetch)
        self.assertEqual(eligible, (SYMBOLS[0],))
        self.assertTrue(report['passed'])
        self.assertEqual(report['short_history'], [SYMBOLS[1]])
        self.assertEqual(self.calls, Counter({SYMBOLS[0]: 1, SYMBOLS[1]: 2}))
        self.assertEqual(len(self.store.ready_rows(SYMBOLS[0], self.clock())), 199)
        self.assertIsNone(self.store.load(SYMBOLS[1], self.clock()))

    def test_transient_rate_limit_is_retried_not_excluded(self):
        def fetch(symbol, limit):
            self.calls[symbol] += 1
            if symbol == SYMBOLS[1] and self.calls[symbol] == 1:
                raise RuntimeError('API 100410')
            return rows()
        eligible, report = self.qualify(fetch)
        self.assertTrue(report['passed'])
        self.assertEqual(eligible, SYMBOLS)
        self.assertEqual(report['short_history'], [])
        self.assertEqual(report['unresolved'], [])
        self.assertEqual(self.calls[SYMBOLS[1]], 2)

    def test_persistent_api_error_remains_unresolved(self):
        def fetch(symbol, limit):
            self.calls[symbol] += 1
            raise RuntimeError('API 100410')
        eligible, report = self.qualify(fetch)
        self.assertFalse(report['passed'])
        self.assertEqual(eligible, ())
        self.assertEqual(report['unresolved'], list(SYMBOLS))
        self.assertEqual(report['short_history'], [])
        self.assertEqual(self.calls, Counter(dict.fromkeys(SYMBOLS, 3)))

    def test_malformed_short_history_not_excluded(self):
        def fetch(symbol, limit):
            if symbol == SYMBOLS[0]:
                return rows()
            result = rows(count=10)
            return result + [dict(result[-1])]
        _, report = self.qualify(fetch)
        self.assertFalse(report['passed'])
        self.assertEqual(report['short_history'], [])
        self.assertEqual(report['unresolved'], [SYMBOLS[1]])
        self.assertIsNone(self.store.load(SYMBOLS[1], self.clock()))

    def test_universe_change_prevents_acceptance(self):
        inventories = iter((SYMBOLS, SYMBOLS + ('SOL-USDT',)))
        eligible, report = self.qualify(self.fetch, discover=lambda: next(inventories))
        self.assertEqual(eligible, SYMBOLS)
        self.assertFalse(report['passed'])
        self.assertIn('SOL-USDT', report['active_at_end'])

    def test_two_groups_rollover_gap_and_both_directions(self):
        self.seed()
        report = {}
        def log(message):
            if message.startswith('ROLLOVER TARGET'):
                self.clock.rollover()
        with patch.object(m, 'MIN_POST_MS', 20_000), \
             patch.object(m, 'COLLECT_SECONDS', 12), \
             patch.object(m.u, 'partition', return_value=((SYMBOLS[0],), (SYMBOLS[1],))), \
             patch.object(m, 'log', side_effect=log):
            passed = m.collect(self.store, SYMBOLS, report, clock=self.clock,
                               fetch=self.fetch, connect=self.connect)
        self.assertTrue(passed, report.get('error') or report['checks'])
        self.assertTrue(all(report['checks'].values()))
        self.assertEqual(report['boundary_ms'], A+h.HOUR)
        self.assertEqual(report['rollover_symbols'], 2)
        self.assertEqual(report['rsi_coverage_pct'], 100)
        self.assertEqual(report['post_rollover_requests'], 2)
        self.assertEqual(self.calls, Counter({(x, 3): 1 for x in SYMBOLS}))
        self.assertTrue(report['both_live_directions_observed'])
        self.assertLessEqual(report['max_replay_delta'], 1e-12)
        self.assertEqual(len(self.sockets), 2)
        self.assertTrue(all(sock.closed and sock.pongs > 0 for sock in self.sockets))
        self.assertFalse(report['signals']['production_alerts'])
        for symbol in SYMBOLS:
            self.assertEqual(self.store.ready_rows(symbol, self.clock())[-1]['time'], A)

    def test_subscription_error_fails_closed(self):
        self.seed()
        report = {}
        sock = FakeSocket(self.clock, bad_subscription=True)
        with patch.object(m, 'COLLECT_SECONDS', 3):
            passed = m.collect(self.store, SYMBOLS, report, clock=self.clock,
                               fetch=self.fetch, connect=lambda *a, **k: sock)
        self.assertFalse(passed)
        self.assertIn('subscription error', report['groups'][0]['error'])
        self.assertTrue(sock.closed)

    def test_missing_ack_prevents_acceptance(self):
        self.seed()
        report = {}
        sock = FakeSocket(self.clock, omit_ack=True)
        with patch.object(m, 'COLLECT_SECONDS', 1):
            passed = m.collect(self.store, SYMBOLS, report, clock=self.clock,
                               fetch=self.fetch, connect=lambda *a, **k: sock)
        self.assertFalse(passed)
        self.assertIsNone(report['boundary_ms'])
        self.assertEqual(report['groups'][0]['acknowledged'], [])
        self.assertTrue(sock.closed)


if __name__ == '__main__':
    unittest.main()
