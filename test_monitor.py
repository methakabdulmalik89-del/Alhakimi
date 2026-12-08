"""Regression tests for Alhakimi V1.4 scan monitoring."""
import threading
import unittest

from monitor import ScanMonitor


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.now = 100.0
        self.lines = []

    def make(self, total=4, mode='audit', **kwargs):
        monitor = ScanMonitor(total, mode, clock=lambda: self.now,
                              emit=self.lines.append, **kwargs)
        self.addCleanup(monitor.close)
        return monitor

    def test_initial_state(self):
        m = self.make()
        s = m.snapshot()
        self.assertEqual((s['total'], s['scanned'], s['remaining']), (4, 0, 4))
        self.assertEqual(s['coverage_percent'], 0)
        self.assertIsNone(s['eta_seconds'])

    def test_progress_coverage_and_eta(self):
        m = self.make()
        self.now += 10
        m.result('A-USDT', rsi=50)
        m.result('B-USDT', failed=True)
        s = m.snapshot()
        self.assertEqual((s['scanned'], s['remaining'], s['valid'], s['failed']), (2, 2, 1, 1))
        self.assertEqual(s['progress_percent'], 50)
        self.assertEqual(s['coverage_percent'], 25)
        self.assertEqual(s['eta_seconds'], 10)
        m.progress()
        self.assertIn('PROGRESS 2/4 (50.00%)', self.lines[-1])

    def test_signal_boundaries(self):
        m = self.make(6)
        for i, value in enumerate((0, 5, 5.0001, 97.9999, 98, 100)):
            m.result(str(i), rsi=value)
        s = m.snapshot()
        self.assertEqual((s['long'], s['short']), (2, 2))
        self.assertEqual(s['coverage_percent'], 100)

    def test_audit_details_and_timestamp(self):
        m = self.make()
        m.result('BTC-USDT', rsi=4.25)
        m.result('ETH-USDT', failed=True)
        self.assertRegex(self.lines[0], r'^\d{4}-\d{2}-\d{2}T.*\+03:00 INFO BTC-USDT RSI6=4\.250000$')
        self.assertIn('WARNING ETH-USDT FAILED', self.lines[1])

    def test_live_privacy(self):
        m = self.make(2, 'live')
        m.result('PRIVATE-USDT', rsi=4.25)
        m.result('OTHER-USDT', failed=True)
        m.progress()
        logs = '\n'.join(self.lines)
        for secret in ('PRIVATE-USDT', 'OTHER-USDT', '4.250000', 'RSI6='):
            self.assertNotIn(secret, logs)
        self.assertIn('LONG=1', logs)

    def test_stall_warning_and_recovery(self):
        m = self.make(stall_after=60)
        self.now += 59
        m.heartbeat()
        self.assertFalse(any('NO SCAN PROGRESS' in x for x in self.lines))
        self.now += 1
        m.heartbeat()
        self.assertIn('NO SCAN PROGRESS for 60.0s', self.lines[-1])
        m.result('A-USDT', rsi=50)
        self.lines.clear()
        m.heartbeat()
        self.assertFalse(any('NO SCAN PROGRESS' in x for x in self.lines))

    def test_delivery_counters(self):
        m = self.make()
        for status in ('sent', 'sent', 'expired', 'delivery_failed', 'edit_failed', 'edited'):
            m.delivery_result(status)
        self.assertEqual(m.snapshot()['delivery'], dict(sent=2, expired=1,
                         delivery_failed=1, edit_failed=1, edited=1))
        with self.assertRaises(ValueError):
            m.delivery_result('unknown')
        copy = m.snapshot()['delivery']
        copy['sent'] = 999
        self.assertEqual(m.snapshot()['delivery']['sent'], 2)

    def test_invalid_and_duplicate_results(self):
        m = self.make(1)
        for bad in (None, float('nan'), float('inf'), -1, 101):
            with self.assertRaises(ValueError):
                m.result('A-USDT', rsi=bad)
        m.result('A-USDT', rsi=50)
        for symbol in ('A-USDT', 'B-USDT'):
            with self.assertRaises(ValueError):
                m.result(symbol, rsi=50)
        self.assertEqual(m.snapshot()['scanned'], 1)

    def test_scan_complete_phase(self):
        m = self.make(1)
        with self.assertRaises(RuntimeError):
            m.scan_complete()
        m.result('A-USDT', rsi=50)
        m.scan_complete()
        self.assertEqual(m.snapshot()['phase'], 'delivery')
        self.assertIsNone(m.snapshot()['eta_seconds'])
        self.now += 120
        m.heartbeat()
        self.assertIn('waiting for delivery completion', self.lines[-1])
        m.close()
        self.assertEqual(m.snapshot()['phase'], 'closed')

    def test_thread_lifecycle(self):
        m = self.make(interval=15)
        m.start()
        self.assertTrue(m.thread.is_alive())
        self.assertIn('MONITOR START', self.lines[0])
        with self.assertRaises(RuntimeError):
            m.start()
        m.close()
        self.assertFalse(m.thread.is_alive())

    def test_concurrent_counters(self):
        m = self.make(50, 'live')
        errors = []
        def run(start):
            try:
                for i in range(start, start + 10):
                    m.result(str(i), rsi=4 if i % 2 == 0 else 99)
                    m.delivery_result('sent')
            except Exception as exc:
                errors.append(exc)
        threads = [threading.Thread(target=run, args=(i,)) for i in range(0, 50, 10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertFalse(errors)
        s = m.snapshot()
        self.assertEqual((s['valid'], s['long'], s['short'], s['delivery']['sent']), (50, 25, 25, 50))

    def test_invalid_configuration(self):
        for args, kwargs in [((0,), {}), ((1, 'wrong'), {}), ((1,), {'interval': 0}), ((1,), {'stall_after': 0})]:
            with self.assertRaises(ValueError):
                ScanMonitor(*args, **kwargs)


if __name__ == '__main__':
    unittest.main()
