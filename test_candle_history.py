"""Offline regression tests for the isolated V1.6.1 history store."""
import concurrent.futures
import sqlite3
import tempfile
import unittest
from pathlib import Path

import candle_history as h

ANCHOR = 500_000 * h.HOUR
START = ANCHOR + 20_000
END = START + 300


def rows(anchor=ANCHOR):
    return [{'time': t, 'close': str(100 + (t // h.HOUR) % 29)}
            for t in range(anchor-199*h.HOUR, anchor+h.HOUR, h.HOUR)]


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'history.sqlite3'
        self.store = h.HistoryStore(self.path)

    def save(self):
        return self.store.save_rest('BTC-USDT', rows(), START, END)

    def test_exact_closed_window(self):
        self.assertTrue(self.save())
        r = self.store.ready_rows('BTC-USDT', END)
        self.assertEqual(len(r), 199)
        self.assertEqual(r[-1]['time'], ANCHOR-h.HOUR)
        self.assertNotIn(ANCHOR, [x['time'] for x in r])

    def test_restart_preserves_history(self):
        self.save()
        self.assertEqual(h.HistoryStore(self.path).load('BTC-USDT', END),
                         self.store.load('BTC-USDT', END))

    def test_missing_symbol(self):
        self.assertIsNone(self.store.load('BTC-USDT', END))
        with self.assertRaises(h.HistoryError):
            self.store.ready_rows('BTC-USDT', END)

    def test_stale_not_ready_and_gap_count(self):
        self.save()
        snap = self.store.load('BTC-USDT', END+3*h.HOUR)
        self.assertEqual(snap['missing_hours'], 3)
        self.assertFalse(snap['ready'])
        with self.assertRaises(h.HistoryError):
            self.store.ready_rows('BTC-USDT', END+h.HOUR)

    def test_short_and_excess_rejected(self):
        for r in (rows()[1:], rows()+[rows()[0]]):
            with self.assertRaises(h.HistoryError):
                self.store.save_rest('BTC-USDT', r, START, END)

    def test_duplicates_rejected(self):
        r = rows(); r[10] = r[9].copy()
        with self.assertRaises(h.HistoryError):
            self.store.save_rest('BTC-USDT', r, START, END)

    def test_gap_rejected(self):
        r = rows(); r[0]['time'] -= h.HOUR
        with self.assertRaises(h.HistoryError):
            self.store.save_rest('BTC-USDT', r, START, END)

    def test_old_future_and_unaligned_rejected(self):
        for r in (rows(ANCHOR-h.HOUR), rows(ANCHOR+h.HOUR)):
            with self.assertRaises(h.HistoryError):
                self.store.save_rest('BTC-USDT', r, START, END)
        r = rows(); r[3]['time'] += 1
        with self.assertRaises(h.HistoryError):
            self.store.save_rest('BTC-USDT', r, START, END)

    def test_invalid_price_rejected(self):
        for p in ('NaN','Infinity','0','-1','1e9999','1e-9999',True):
            r = rows(); r[0]['close'] = p
            with self.subTest(p=p), self.assertRaises(h.HistoryError):
                self.store.save_rest('BTC-USDT', r, START, END)

    def test_boundary_and_clock_guard(self):
        for start,end in ((ANCHOR-1,END),(ANCHOR+100,END),(END+1,END)):
            with self.assertRaises(h.HistoryError):
                self.store.save_rest('BTC-USDT', rows(), start,end)

    def test_same_snapshot_idempotent(self):
        self.save()
        r = rows(); r[0]['close'] += '.000'; r[-1]['close']='999'
        self.assertFalse(self.store.save_rest('BTC-USDT', list(reversed(r)), START, END))

    def test_conflict_does_not_replace_valid_data(self):
        self.save(); old = self.store.load('BTC-USDT', END)
        r = rows(); r[10]['close']='999'
        with self.assertRaises(h.HistoryError):
            self.store.save_rest('BTC-USDT', r, START, END+1)
        self.assertEqual(self.store.load('BTC-USDT', END), old)

    def test_next_hour_valid_overlap(self):
        self.save()
        self.assertTrue(self.store.save_rest('BTC-USDT', rows(ANCHOR+h.HOUR), START+h.HOUR, END+h.HOUR))
        self.assertEqual(self.store.ready_rows('BTC-USDT', END+h.HOUR)[-1]['time'], ANCHOR)
        with self.assertRaises(h.HistoryError):
            self.save()

    def test_future_snapshot_not_usable(self):
        self.save()
        with self.assertRaises(h.HistoryError):
            self.store.load('BTC-USDT', END-1)

    def test_corruption_rejected_not_overwritten(self):
        self.save()
        with sqlite3.connect(self.path) as db:
            db.execute("UPDATE history SET payload='{}' WHERE symbol='BTC-USDT'")
        with self.assertRaises(h.HistoryError):
            self.store.load('BTC-USDT', END)
        with self.assertRaises(h.HistoryError):
            self.save()
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute('SELECT payload FROM history').fetchone()[0], '{}')

    def test_unknown_schema_rejected(self):
        with sqlite3.connect(self.path) as db:
            db.execute('PRAGMA user_version=9')
        with self.assertRaises(h.HistoryError):
            h.HistoryStore(self.path)

    def test_concurrent_independent_symbols(self):
        symbols = [f'TEST{i}-USDT' for i in range(12)]
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            self.assertTrue(all(pool.map(lambda x:self.store.save_rest(x,rows(),START,END),symbols)))
        for symbol in symbols:
            self.assertEqual(len(self.store.ready_rows(symbol, END)),199)

    def test_precise_decimal_preserved(self):
        r = rows(); r[0]['close']='0.1234567890123456789012345678912345'
        self.store.save_rest('BTC-USDT',r,START,END)
        self.assertEqual(self.store.ready_rows('BTC-USDT',END)[0]['close'],r[0]['close'])

    def test_invalid_symbol(self):
        with self.assertRaises(h.HistoryError):
            self.store.save_rest('BTC/USDT', rows(),START,END)


if __name__ == '__main__':
    unittest.main()
