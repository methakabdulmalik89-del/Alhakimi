import unittest
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from rest_rate_limiter import AdaptiveRestLimiter, RatePolicy, retry_after_seconds

class Clock:
    def __init__(self): self.t = 100.0
    def __call__(self): return self.t
    def sleep(self, seconds): self.t += seconds

class Tests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.l = AdaptiveRestLimiter(clock=self.clock, sleep=self.clock.sleep)
    def done(self, outcome='success', **kw):
        p=self.l.acquire(); self.l.finish(p,outcome,**kw); return p
    def test_base_spacing(self):
        a=self.done(); b=self.done(); self.assertAlmostEqual(b.started-a.started,1.05)
    def test_no_accumulated_burst(self):
        self.done(); self.clock.t+=100; a=self.done(); b=self.done(); self.assertAlmostEqual(b.started-a.started,1.05)
    def test_first_limit(self):
        self.done('rate_limit'); self.assertEqual(self.l.snapshot()['cooldown_remaining_seconds'],12); self.assertGreater(self.l.snapshot()['interval_seconds'],1.05)
    def test_repeated_limit(self):
        self.done('rate_limit'); self.done('rate_limit'); self.assertEqual(self.l.snapshot()['cooldown_remaining_seconds'],24)
    def test_cap(self):
        for _ in range(30): self.done('rate_limit')
        self.assertEqual(self.l.snapshot()['cooldown_remaining_seconds'],60); self.assertEqual(self.l.snapshot()['interval_seconds'],5)
    def test_retry_after(self):
        self.done('rate_limit',retry_after=90); self.assertEqual(self.l.snapshot()['cooldown_remaining_seconds'],90)
    def test_stale_success(self):
        a=self.l.acquire(); b=self.l.acquire(); self.l.finish(b,'rate_limit'); self.l.finish(a,'success'); s=self.l.snapshot(); self.assertEqual(s['stale_success'],1); self.assertEqual(s['success_streak'],0); self.assertEqual(s['cooldown_remaining_seconds'],12)
    def test_late_rate_limit(self):
        a=self.l.acquire(); b=self.l.acquire(); self.l.finish(b,'rate_limit'); self.l.finish(a,'rate_limit'); self.assertEqual(self.l.snapshot()['cooldown_remaining_seconds'],24)
    def test_recovery(self):
        self.done('rate_limit'); before=self.l.snapshot()['interval_seconds'];
        for _ in range(20): self.done()
        self.assertLess(self.l.snapshot()['interval_seconds'],before)
        for _ in range(100): self.done()
        self.assertEqual(self.l.snapshot()['interval_seconds'],1.05)
    def test_failure_resets_streak(self):
        self.done('rate_limit'); self.done(); self.done('failure'); self.assertEqual(self.l.snapshot()['success_streak'],0)
    def test_timeout_no_permit(self):
        self.done('rate_limit');
        with self.assertRaises(TimeoutError): self.l.acquire(max_wait=5)
        self.assertEqual(self.l.snapshot()['in_flight'],0); self.assertEqual(self.l.snapshot()['acquired'],1)
    def test_duplicate_finish(self):
        p=self.done();
        with self.assertRaises(ValueError): self.l.finish(p,'success')
    def test_foreign_permit(self):
        a=AdaptiveRestLimiter(clock=self.clock,sleep=self.clock.sleep); p=a.acquire();
        with self.assertRaises(ValueError): self.l.finish(p,'success')
        a.finish(p,'success')
    def test_invalid_inputs(self):
        with self.assertRaises(ValueError): RatePolicy(base_interval=0)
        with self.assertRaises(ValueError): self.l.acquire(max_wait=-1)
        p=self.l.acquire()
        with self.assertRaises(ValueError): self.l.finish(p,'rate_limit',retry_after=float('nan'))
        self.l.finish(p,'failure')
    def test_header_parse(self):
        self.assertEqual(retry_after_seconds('120'),120); self.assertEqual(retry_after_seconds('Thu, 01 Jan 1970 00:02:00 GMT',wall_time=60),60)
        for v in (None,'bad','-10',True): self.assertIsNone(retry_after_seconds(v))
    def test_concurrent_spacing(self):
        l=AdaptiveRestLimiter(RatePolicy(base_interval=.01,max_interval=.1)); gate=threading.Barrier(8)
        def f(_):
            gate.wait(); p=l.acquire(); l.finish(p,'success'); return p.started
        with ThreadPoolExecutor(max_workers=8) as e: starts=sorted(e.map(f,range(8)))
        self.assertTrue(all(b-a>=.009999 for a,b in zip(starts,starts[1:]))); self.assertEqual(l.snapshot()['in_flight'],0)

if __name__=='__main__': unittest.main()
