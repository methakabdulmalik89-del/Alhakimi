"""Offline regressions for V1.6.5.1; no network or production alerts."""
from dataclasses import replace
import unittest
from concurrent.futures import ThreadPoolExecutor

import candle_history as h
from hybrid_engine import Sample, FRESH_MS
from hybrid_signals import HybridSignals

A = 500_000 * h.HOUR


class SignalTests(unittest.TestCase):
    def setUp(self):
        self.now = A + 60_000
        self.d = HybridSignals(('BTC-USDT', 'ETH-USDT'), clock=lambda: self.now)

    def sample(self, value, symbol='BTC-USDT', **kwargs):
        return replace(Sample(symbol, h.hour(self.now), self.now, '100', value), **kwargs)

    def feed(self, value, symbol='BTC-USDT', **kwargs):
        return self.d.observe(self.sample(value, symbol, **kwargs))

    def directions(self, values):
        return [event.direction if event else None for event in map(self.feed, values)]

    def test_long_boundary(self):
        self.assertEqual(self.directions([5.0001, 5, 4, 0, 5]), [None, 'LONG', None, None, None])

    def test_short_boundary(self):
        self.assertEqual(self.directions([97.9999, 98, 99, 100, 98]), [None, 'SHORT', None, None, None])

    def test_long_reentry(self):
        self.assertEqual(self.directions([4, 5.0001, 5]), ['LONG', None, 'LONG'])

    def test_short_reentry(self):
        self.assertEqual(self.directions([99, 97.9999, 98]), ['SHORT', None, 'SHORT'])

    def test_direct_switch(self):
        self.assertEqual(self.directions([4, 99, 98, 5]), ['LONG', 'SHORT', None, 'LONG'])
        self.assertEqual(self.d.snapshot()['counts']['exits'], 2)

    def test_initial_neutral(self):
        self.assertIsNone(self.feed(50))
        self.assertEqual(self.d.snapshot()['counts']['entries'], 0)

    def test_symbols_independent(self):
        self.assertEqual(self.feed(4).direction, 'LONG')
        self.assertEqual(self.feed(4, 'ETH-USDT').direction, 'LONG')
        self.feed(50, 'ETH-USDT')
        self.assertIsNone(self.feed(4))
        self.assertEqual(self.feed(4, 'ETH-USDT').direction, 'LONG')

    def test_missing_does_not_rearm(self):
        self.feed(4)
        self.assertIsNone(self.d.observe(None))
        self.assertIsNone(self.feed(4))

    def test_invalid_rsi_does_not_rearm(self):
        self.feed(99)
        for value in (float('nan'), float('inf'), -1, 101, True, '50', None, 10**400):
            with self.subTest(value=value):
                self.assertIsNone(self.feed(value))
        self.assertIsNone(self.feed(99))
        self.assertEqual(self.d.snapshot()['counts']['invalid'], 8)

    def test_invalid_close(self):
        self.feed(4)
        for close in ('0', '-1', 'NaN', True):
            self.assertIsNone(self.feed(50, close=close))
        self.assertIsNone(self.feed(4))

    def test_wrong_count(self):
        self.feed(4)
        for count in (199, 201, 200.0, True):
            self.assertIsNone(self.feed(50, candle_count=count))
        self.assertIsNone(self.feed(4))

    def test_wrong_symbol_and_type(self):
        self.assertIsNone(self.feed(4, 'XRP-USDT'))
        self.assertIsNone(self.d.observe({'rsi6':4}))
        self.assertEqual(self.d.snapshot()['counts']['entries'], 0)

    def test_stale_future_and_wrong_hour(self):
        self.feed(4)
        self.assertIsNone(self.feed(50, observed_ms=self.now-FRESH_MS-1))
        self.assertIsNone(self.feed(50, observed_ms=self.now+1))
        self.assertIsNone(self.feed(50, anchor=A-h.HOUR))
        self.assertIsNone(self.feed(4))

    def test_out_of_order(self):
        self.feed(4)
        self.now += 10
        self.assertIsNone(self.feed(50, observed_ms=self.now-11))
        self.assertIsNone(self.feed(4))

    def test_same_millisecond_order(self):
        self.assertEqual(self.directions([4, 50, 4]), ['LONG', None, 'LONG'])

    def test_rollover_keeps_zone(self):
        self.feed(99)
        self.now = A+h.HOUR+20_000
        self.assertIsNone(self.feed(99))
        self.assertEqual(self.directions([50, 98]), [None, 'SHORT'])

    def test_clock_regression(self):
        self.feed(4)
        self.now -= 1
        self.assertIsNone(self.feed(50))
        self.now += 1
        self.assertIsNone(self.feed(4))

    def test_delay_and_sequence(self):
        event = self.feed(4, observed_ms=self.now-7)
        self.assertEqual(event.detection_delay_ms, 7)
        self.assertEqual(event.sequence, 1)
        event = self.feed(99, observed_ms=self.now-3)
        self.assertEqual(event.sequence, 2)
        state = self.d.snapshot()
        self.assertEqual(state['detection_delay_mean_ms'], 5)
        self.assertEqual(state['detection_delay_max_ms'], 7)
        self.assertFalse(state['production_alerts'])

    def test_snapshot_copy(self):
        self.feed(4)
        state = self.d.snapshot()
        state['zones']['BTC-USDT'] = None
        state['counts']['entries'] = 0
        self.assertIsNone(self.feed(4))
        self.assertEqual(self.d.snapshot()['counts']['entries'], 1)

    def test_concurrent_duplicate(self):
        sample = self.sample(4)
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(self.d.observe, [sample]*32))
        self.assertEqual(sum(x is not None for x in results), 1)
        self.assertEqual(self.d.snapshot()['counts']['duplicates'], 31)

    def test_bad_configuration(self):
        for symbols in ((), ('BTC-USDT','BTC-USDT'), ('BTC/USDT',)):
            with self.assertRaises(h.HistoryError):
                HybridSignals(symbols)

    def test_expiry_during_validation(self):
        times = iter((A+h.HOUR-1, A+h.HOUR))
        detector = HybridSignals(('BTC-USDT',), clock=lambda: next(times))
        sample = Sample('BTC-USDT', A, A+h.HOUR-1, '100', 4)
        self.assertIsNone(detector.observe(sample))
        self.assertEqual(detector.snapshot()['counts']['entries'], 0)


if __name__ == '__main__':
    unittest.main()
