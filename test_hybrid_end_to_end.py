"""V1.6.6.1: deterministic, offline hybrid integration acceptance tests.

Uses the real history store, recovery workers, RSI6 and zone detector. Only
REST data and wall time are simulated. No sockets, Telegram or orders.
The scale fixture is 543 synthetic contracts, NOT live market coverage.
"""
import tempfile
import threading
import time
import unittest
from pathlib import Path

import candle_history as h
from hybrid_engine import HybridEngine, FRESH_MS
from hybrid_signals import HybridSignals
from scanner import rsi6

A = 500_000 * h.HOUR
BTC, ETH = 'BTC-USDT', 'ETH-USDT'


def fixture(anchor, count=200):
    # Alternating closes maintain both positive and negative Wilder averages.
    return [{'time': t, 'close': str(100 + (t // h.HOUR) % 2)}
            for t in range(anchor-(count-1)*h.HOUR, anchor+h.HOUR, h.HOUR)]


class HybridEndToEndTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / 'acceptance.sqlite3'
        self.store = h.HistoryStore(self.path)
        self.now = A + 20_000
        self.calls = []
        self.calls_lock = threading.Lock()

    def clock(self):
        return self.now

    def fetch(self, symbol, limit):
        with self.calls_lock:
            self.calls.append((symbol, limit))
        return fixture(h.hour(self.now), limit)

    def seed(self, symbol, anchor=A):
        self.store.save_rest(symbol, fixture(anchor), anchor+15_000, anchor+16_000)

    def pipeline(self, symbols=(BTC,), *, fetch=None, workers=4, store=None):
        engine = HybridEngine(self.store if store is None else store, symbols,
                              fetch=self.fetch if fetch is None else fetch,
                              clock=self.clock, workers=workers)
        self.addCleanup(engine.close)
        return engine, HybridSignals(symbols, clock=self.clock)

    def pump(self, engine, predicate, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            engine.service()
            snap = engine.snapshot()
            if predicate(snap):
                return snap
            time.sleep(.002)
        self.fail(f'acceptance timeout: {engine.snapshot()}')

    def ready(self, engine, symbols=(BTC,), timeout=10):
        return self.pump(engine, lambda x: set(x['ready']) == set(symbols), timeout)

    def feed(self, engine, detector, close, symbol=BTC, *, stamp=None, received=None):
        sample = engine.observe(symbol, {
            'time': h.hour(self.now) if stamp is None else stamp,
            'close': str(close)}, self.now if received is None else received)
        event = detector.observe(sample)
        return sample, event

    def direction(self, engine, detector, close, symbol=BTC, **kwargs):
        sample, event = self.feed(engine, detector, close, symbol, **kwargs)
        return event.direction if event else None

    def test_price_to_rsi_to_both_signal_directions(self):
        engine, detector = self.pipeline()
        self.ready(engine)
        expected = [(1, 'LONG'), (1, None), (100, None), (1, 'LONG'),
                    (1000, 'SHORT'), (1000, None), (100, None),
                    (1000, 'SHORT'), (1, 'LONG')]
        for price, direction in expected:
            sample, event = self.feed(engine, detector, price)
            self.assertIsNotNone(sample)
            reference = rsi6([float(x['close']) for x in fixture(A)[:-1]] + [float(price)])
            self.assertAlmostEqual(sample.rsi6, reference, places=12)
            self.assertEqual(event.direction if event else None, direction)
            if event:
                self.assertEqual(event.candle_count, 200)
                self.assertEqual(event.observed_ms, self.now)
                self.assertEqual(event.detection_delay_ms, 0)
        counts = detector.snapshot()['counts']
        self.assertEqual((counts['accepted'], counts['long_entries'], counts['short_entries'],
                          counts['duplicates'], counts['exits']), (9, 3, 2, 2, 4))
        self.assertEqual(self.calls, [(BTC, 200)])

    def test_warm_restart_reuses_confirmed_history(self):
        cold, detector = self.pipeline()
        self.ready(cold)
        first, event = self.feed(cold, detector, 1)
        self.assertEqual(event.direction, 'LONG')
        saved = self.store.load(BTC, self.now)
        cold.close()
        reopened = h.HistoryStore(self.path)
        warm, second_detector = self.pipeline(store=reopened)
        self.ready(warm)
        sample, event = self.feed(warm, second_detector, 1)
        self.assertEqual(first, sample)
        # Zone memory is deliberately not durable between detector instances.
        self.assertEqual(event.direction, 'LONG')
        self.assertEqual(self.calls, [(BTC, 200)])
        self.assertEqual(warm.snapshot()['recovery_modes'], {'cache': 1})
        self.assertEqual(reopened.load(BTC, self.now), saved)

    def test_rollover_preserves_zone_and_repairs_only_gap(self):
        self.seed(BTC)
        engine, detector = self.pipeline()
        self.ready(engine)
        self.assertEqual(self.direction(engine, detector, 1), 'LONG')
        self.now = A + h.HOUR + 1
        sample, event = self.feed(engine, detector, 100)
        self.assertIsNone(sample)
        self.assertIsNone(event)
        engine.service()
        self.assertEqual(self.calls, [])
        self.assertEqual(detector.snapshot()['zones'][BTC], 'LONG')
        self.now = A + h.HOUR + 20_000
        self.ready(engine)
        self.assertEqual(self.calls, [(BTC, 3)])
        self.assertIsNone(self.direction(engine, detector, 1))
        self.assertIsNone(self.direction(engine, detector, 100))
        self.assertEqual(self.direction(engine, detector, 1), 'LONG')
        self.assertEqual(detector.snapshot()['counts']['entries'], 2)

    def test_invalid_and_disconnected_observations_do_not_rearm(self):
        self.seed(BTC)
        engine, detector = self.pipeline()
        self.ready(engine)
        self.assertEqual(self.direction(engine, detector, 1000), 'SHORT')
        self.now += FRESH_MS + 1
        for close, kwargs in [('NaN', {}), (100, {'stamp': A-h.HOUR}),
                              (100, {'received': self.now-FRESH_MS-1}),
                              (100, {'received': self.now+1})]:
            sample, event = self.feed(engine, detector, close, **kwargs)
            self.assertIsNone(sample)
            self.assertIsNone(event)
        engine.invalidate_stream((BTC,))
        self.assertEqual(engine.snapshot()['fresh_rsi'], {})
        self.assertEqual(detector.snapshot()['zones'][BTC], 'SHORT')
        self.assertIsNone(self.direction(engine, detector, 1000))
        self.assertIsNone(self.direction(engine, detector, 100))
        self.assertEqual(self.direction(engine, detector, 1000), 'SHORT')

    def test_ready_symbol_signals_while_other_rest_is_blocked(self):
        self.seed(BTC)
        entered = threading.Event()
        release = threading.Event()

        def blocked_fetch(symbol, limit):
            if symbol == ETH:
                entered.set()
                if not release.wait(10):
                    raise TimeoutError('offline fixture wait exhausted')
            return self.fetch(symbol, limit)

        engine, detector = self.pipeline((BTC, ETH), fetch=blocked_fetch, workers=2)
        self.addCleanup(release.set)  # Release worker before engine.close on failure.
        try:
            self.pump(engine, lambda x: BTC in x['ready'] and ETH in x['pending'])
            self.assertTrue(entered.wait(2))
            for _ in range(20):
                self.assertEqual(self.direction(engine, detector, 1), 'LONG')
                self.assertIsNone(self.direction(engine, detector, 100))
                self.assertIsNone(self.direction(engine, detector, 1000, ETH))
            self.assertEqual(detector.snapshot()['counts']['long_entries'], 20)
            self.assertFalse(release.is_set())
        finally:
            release.set()
        self.ready(engine, (BTC, ETH))
        self.assertEqual(self.direction(engine, detector, 1000, ETH), 'SHORT')
        self.assertEqual(self.calls, [(ETH, 200)])

    def test_conflicting_history_quarantines_without_false_exit(self):
        self.seed(BTC)

        def conflicting(symbol, limit):
            result = self.fetch(symbol, limit)
            result[0]['close'] = '999'
            return result

        engine, detector = self.pipeline(fetch=conflicting)
        self.ready(engine)
        self.assertEqual(self.direction(engine, detector, 1), 'LONG')
        self.now += h.HOUR
        self.pump(engine, lambda x: BTC in x['quarantined'])
        sample, event = self.feed(engine, detector, 100)
        self.assertIsNone(sample)
        self.assertIsNone(event)
        self.assertEqual(detector.snapshot()['zones'][BTC], 'LONG')
        self.assertEqual(self.store.load(BTC, self.now)['anchor'], A)
        self.assertEqual(self.calls, [(BTC, 3)])

    def test_five_hour_gap_then_signal(self):
        self.seed(BTC)
        self.now += 5*h.HOUR
        engine, detector = self.pipeline()
        self.ready(engine)
        self.assertEqual(self.calls, [(BTC, 7)])
        self.assertEqual(self.direction(engine, detector, 1000), 'SHORT')
        self.assertEqual(self.store.load(BTC, self.now)['missing_hours'], 0)

    def test_543_synthetic_symbols_warm_scale(self):
        symbols = tuple(f'TEST{i:03d}-USDT' for i in range(543))
        for symbol in symbols:
            self.seed(symbol)
        engine, detector = self.pipeline(symbols)
        self.ready(engine, symbols, timeout=60)
        for symbol in symbols:
            self.assertEqual(self.direction(engine, detector, 1, symbol), 'LONG')
            self.assertIsNone(self.direction(engine, detector, 1, symbol))
            self.assertEqual(self.direction(engine, detector, 1000, symbol), 'SHORT')
        snap = engine.snapshot()
        counts = detector.snapshot()['counts']
        self.assertEqual(len(snap['fresh_rsi']), 543)
        self.assertEqual(sum(snap['evaluated'].values()), 1629)
        self.assertEqual(counts['accepted'], 1629)
        self.assertEqual(counts['long_entries'], 543)
        self.assertEqual(counts['short_entries'], 543)
        self.assertEqual(counts['duplicates'], 543)
        self.assertEqual(counts['invalid'], 0)
        self.assertEqual(snap['recovery_modes'], {'cache': 543})
        self.assertEqual(self.calls, [])
        self.assertFalse(detector.snapshot()['production_alerts'])


if __name__ == '__main__':
    unittest.main()
