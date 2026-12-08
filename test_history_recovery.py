"""Offline V1.6.2 regression tests; no real API or Telegram calls."""
import tempfile
import unittest
from pathlib import Path

import candle_history as h
import history_recovery as r
from test_candle_history import ANCHOR, START, END, rows


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'history.sqlite3'
        self.store = h.HistoryStore(self.path)
        self.symbol = 'BTC-USDT'
        self.calls = []
        self.at = END

    def seed(self):
        self.store.save_rest(self.symbol, rows(), START, END)

    def fetch(self, symbol, limit):
        self.calls.append((symbol, limit))
        return rows(h.hour(self.at))[-limit:]

    def run_recovery(self, fetch=None, clock=None):
        return r.recover_history(self.store, self.symbol, fetch or self.fetch,
                                 clock or (lambda: self.at))

    def assert_window(self, result):
        expected = h.confirmed_rest_history(rows(h.hour(self.at)),
                                            self.at, self.at)[0]
        self.assertEqual(list(result.rows), expected)
        self.assertEqual(len(result.rows), 199)
        self.assertEqual(result.anchor, h.hour(self.at))
        self.assertEqual(list(result.rows), self.store.ready_rows(self.symbol, self.at))

    def test_cold_full(self):
        result = self.run_recovery()
        self.assertEqual(result.mode, 'cold')
        self.assertEqual(result.request_limits, (200,))
        self.assert_window(result)

    def test_warm_no_request_after_reopen(self):
        self.seed()
        self.store = h.HistoryStore(self.path)
        result = self.run_recovery()
        self.assertEqual(result.mode, 'cache')
        self.assertEqual(self.calls, [])
        self.assertEqual(result.missing_hours, 0)
        self.assert_window(result)

    def test_one_hour_three_rows(self):
        self.seed(); self.at += h.HOUR
        result = self.run_recovery()
        self.assertEqual(result.mode, 'incremental')
        self.assertEqual(result.request_limits, (3,))
        self.assert_window(result)

    def test_five_hours_seven_rows(self):
        self.seed(); self.at += 5*h.HOUR
        result = self.run_recovery()
        self.assertEqual(result.request_limits, (7,))
        self.assert_window(result)

    def test_max_incremental(self):
        self.seed(); self.at += 24*h.HOUR
        result = self.run_recovery()
        self.assertEqual(result.request_limits, (26,))
        self.assert_window(result)

    def test_long_gap_full(self):
        self.seed(); self.at += 25*h.HOUR
        result = self.run_recovery()
        self.assertEqual(result.mode, 'full_gap')
        self.assertEqual(result.request_limits, (200,))
        self.assert_window(result)

    def test_no_overlap_long_gap(self):
        self.seed(); self.at += 250*h.HOUR
        result = self.run_recovery()
        self.assertEqual(result.request_limits, (200,))
        self.assert_window(result)

    def test_unsorted_incremental(self):
        self.seed(); self.at += h.HOUR
        result = self.run_recovery(lambda s,n:list(reversed(self.fetch(s,n))))
        self.assert_window(result)

    def test_incomplete_incremental_full_fallback(self):
        self.seed(); self.at += h.HOUR
        def fetch(s,n):
            result = self.fetch(s,n)
            return result[1:] if n != 200 else result
        result = self.run_recovery(fetch)
        self.assertEqual(result.mode, 'full_fallback')
        self.assertEqual(result.request_limits, (3,200))
        self.assert_window(result)

    def test_duplicate_incremental_fallback(self):
        self.seed(); self.at += 2*h.HOUR
        def fetch(s,n):
            result = self.fetch(s,n)
            if n != 200:
                result[1] = dict(result[0])
            return result
        result = self.run_recovery(fetch)
        self.assertEqual(result.request_limits, (4,200))
        self.assert_window(result)

    def test_invalid_fallback_preserves_old(self):
        self.seed(); self.at += h.HOUR
        old = self.store.load(self.symbol,self.at)
        with self.assertRaises(h.HistoryError):
            self.run_recovery(lambda s,n:self.fetch(s,n)[1:])
        self.assertEqual(self.store.load(self.symbol,self.at),old)
        self.assertEqual([n for _,n in self.calls],[3,200])

    def test_conflicting_overlap_no_fallback(self):
        self.seed(); self.at += h.HOUR
        old = self.store.load(self.symbol,self.at)
        def fetch(s,n):
            result = self.fetch(s,n); result[0]['close']='999'
            return result
        with self.assertRaises(r.RecoveryConflict):
            self.run_recovery(fetch)
        self.assertEqual([n for _,n in self.calls],[3])
        self.assertEqual(self.store.load(self.symbol,self.at),old)

    def test_full_conflict_preserves_old(self):
        self.seed(); self.at += 25*h.HOUR
        old = self.store.load(self.symbol,self.at)
        def fetch(s,n):
            result = self.fetch(s,n); result[0]['close']='999'
            return result
        with self.assertRaises(r.RecoveryConflict):
            self.run_recovery(fetch)
        self.assertEqual(self.store.load(self.symbol,self.at),old)

    def test_transport_failure_no_extra_request(self):
        self.seed(); self.at += h.HOUR
        old = self.store.load(self.symbol,self.at)
        def fetch(s,n):
            self.calls.append((s,n)); raise RuntimeError('REST unavailable')
        with self.assertRaises(RuntimeError):
            self.run_recovery(fetch)
        self.assertEqual(len(self.calls),1)
        self.assertEqual(self.store.load(self.symbol,self.at),old)

    def test_guard_no_request(self):
        self.seed(); self.at=ANCHOR+h.HOUR+1
        with self.assertRaises(r.RecoveryDeferred):
            self.run_recovery()
        self.assertEqual(self.calls,[])

    def test_cross_hour_no_write(self):
        self.seed(); self.at += h.HOUR
        old=self.store.load(self.symbol,self.at)
        def fetch(s,n):
            result=self.fetch(s,n); self.at+=h.HOUR
            return result
        with self.assertRaises(r.RecoveryDeferred):
            self.run_recovery(fetch)
        self.assertEqual(self.store.load(self.symbol,self.at)['rows'],old['rows'])
        self.assertEqual(len(self.calls),1)

    def test_cross_hour_before_request(self):
        ticks=iter([END, END+h.HOUR])
        with self.assertRaises(r.RecoveryDeferred):
            self.run_recovery(clock=lambda:next(ticks))
        self.assertEqual(self.calls,[])

    def test_cross_hour_before_cache_use(self):
        self.seed()
        ticks=iter([END, END+h.HOUR])
        with self.assertRaises(r.RecoveryDeferred):
            self.run_recovery(clock=lambda:next(ticks))
        self.assertEqual(self.calls,[])

    def test_cross_hour_after_valid_save(self):
        ticks=iter([END,END,END,END+h.HOUR])
        with self.assertRaises(r.RecoveryDeferred):
            self.run_recovery(clock=lambda:next(ticks))
        self.assertFalse(self.store.load(self.symbol,END+h.HOUR)['ready'])

    def test_corrupt_store_no_network(self):
        import sqlite3
        self.seed()
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE history SET digest='bad'")
        with self.assertRaises(h.HistoryError):
            self.run_recovery()
        self.assertEqual(self.calls,[])

    def test_live_close_not_saved(self):
        def fetch(s,n):
            result=self.fetch(s,n); result[-1]['close']='999999'
            return result
        result=self.run_recovery(fetch)
        self.assert_window(result)
        self.assertNotIn('999999',[x['close'] for x in result.rows])

    def test_invalid_symbol_no_network(self):
        self.symbol='BTC/USDT'
        with self.assertRaises(h.HistoryError):
            self.run_recovery()
        self.assertEqual(self.calls,[])

    def test_sequential_rollovers_match_full_history(self):
        self.seed()
        for _ in range(30):
            self.at += h.HOUR
            result=self.run_recovery()
            self.assertEqual(result.request_limits,(3,))
            self.assert_window(result)
        self.assertEqual(sum(n for _,n in self.calls),90)


if __name__ == '__main__':
    unittest.main()
