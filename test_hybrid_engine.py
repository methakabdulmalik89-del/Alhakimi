"""Offline integration regressions for V1.6.3.1; no network or alerts."""
import tempfile
import threading
import time
import unittest
from pathlib import Path

import candle_history as h
import hybrid_engine as e
import history_recovery as r
from scanner import rsi6

A = 500_000 * h.HOUR
NOW = A + 20_000
BTC, ETH = 'BTC-USDT', 'ETH-USDT'


def rows(anchor=A, count=200):
    return [{'time': t, 'close': str(100 + (t // h.HOUR) % 29)}
            for t in range(anchor-(count-1)*h.HOUR, anchor+h.HOUR, h.HOUR)]


class HybridTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = h.HistoryStore(Path(self.tmp.name)/'history.sqlite3')
        self.now = NOW
        self.calls = []
        self.block = threading.Event()
        self.block.set()

    def fetch(self, symbol, limit):
        self.calls.append((symbol, limit))
        if not self.block.wait(2):
            raise RuntimeError('test fetch timeout')
        return rows(h.hour(self.now), limit)

    def engine(self, symbols=(BTC,), fetch=None, workers=2):
        obj = e.HybridEngine(self.store, symbols, fetch=fetch or self.fetch,
                             clock=lambda:self.now, workers=workers)
        self.addCleanup(obj.close)
        self.addCleanup(self.block.set)
        return obj

    def save(self, symbol=BTC, anchor=A):
        self.store.save_rest(symbol, rows(anchor), anchor+15_000, anchor+16_000)

    def pump(self, obj, predicate):
        deadline = time.monotonic()+3
        while time.monotonic()<deadline:
            obj.service()
            snap = obj.snapshot()
            if predicate(snap):
                return snap
            time.sleep(.002)
        self.fail(f'condition not reached: {obj.snapshot()}')

    def ready(self, obj, symbols=(BTC,)):
        return self.pump(obj, lambda s:set(s['ready'])==set(symbols))

    def event(self, obj, symbol=BTC, price='111', stamp=None, received=None):
        return obj.observe(symbol, {'time':h.hour(self.now) if stamp is None else stamp,
                                    'close':price}, self.now if received is None else received)

    def test_cold_200_and_exact_rsi(self):
        obj=self.engine(); self.ready(obj)
        self.assertEqual(self.calls, [(BTC,200)])
        sample=self.event(obj)
        self.assertEqual(sample.rsi6,rsi6([float(x['close']) for x in rows()[:-1]]+[111.]))
        self.assertEqual(sample.candle_count,200)

    def test_warm_zero_rest(self):
        self.save(); obj=self.engine(); snap=self.ready(obj)
        self.assertEqual(self.calls,[])
        self.assertEqual(snap['recovery_modes'],{'cache':1})

    def test_same_hour_updates_replace_not_append(self):
        self.save(); obj=self.engine(); self.ready(obj)
        before=self.store.load(BTC,self.now)
        for price in ('105','120','108'):
            sample=self.event(obj,price=price)
            self.assertEqual(sample.rsi6,rsi6([float(x['close']) for x in before['rows']]+[float(price)]))
        self.assertEqual(self.store.load(BTC,self.now),before)
        self.assertEqual(obj.snapshot()['evaluated'][BTC],3)

    def test_rollover_blocks_old_history_then_three_rows(self):
        self.save(); obj=self.engine(); self.ready(obj); self.event(obj)
        self.now=A+h.HOUR+1
        self.assertIsNone(self.event(obj))
        obj.service(); self.assertEqual(self.calls,[])
        self.assertEqual(obj.snapshot()['fresh_rsi'],{})
        self.now=A+h.HOUR+20_000
        self.ready(obj)
        self.assertEqual(self.calls,[(BTC,3)])
        self.assertEqual(self.event(obj).anchor,A+h.HOUR)

    def test_gap_five(self):
        self.save(); self.now+=5*h.HOUR; obj=self.engine(); self.ready(obj)
        self.assertEqual(self.calls,[(BTC,7)])

    def test_long_gap(self):
        self.save(); self.now+=25*h.HOUR; obj=self.engine(); self.ready(obj)
        self.assertEqual(self.calls,[(BTC,200)])

    def test_blocked_rest_does_not_block_ready_symbol(self):
        self.save(); obj=self.engine((BTC,ETH)); self.block.clear()
        self.pump(obj,lambda s:BTC in s['ready'] and ETH in s['pending'])
        for _ in range(50):
            self.assertIsNotNone(self.event(obj))
            self.assertIsNone(self.event(obj,ETH))
        self.assertEqual(obj.snapshot()['evaluated'][BTC],50)
        self.block.set(); self.ready(obj,(BTC,ETH))
        self.assertIsNotNone(self.event(obj,ETH))

    def test_no_replay_before_ready(self):
        self.block.clear(); obj=self.engine(); obj.service()
        self.assertIsNone(self.event(obj)); self.block.set(); self.now+=100
        self.ready(obj)
        self.assertEqual(obj.snapshot()['evaluated'][BTC],0)
        self.assertIsNone(self.event(obj,received=self.now-100))
        self.assertIsNotNone(self.event(obj))

    def test_disconnect_clears_sample_not_history(self):
        self.save(); obj=self.engine(); self.ready(obj); self.event(obj)
        obj.invalidate_stream((BTC,))
        self.assertEqual(obj.snapshot()['fresh_rsi'],{})
        self.assertIsNotNone(self.event(obj)); self.assertEqual(self.calls,[])

    def test_stale_future_old_hour_and_bad_price_rejected(self):
        self.save(); obj=self.engine(); self.ready(obj)
        for kwargs in ({'stamp':A-h.HOUR},{'stamp':A+h.HOUR},
                       {'received':self.now+1},{'price':'NaN'}, {'price':'0'}):
            self.assertIsNone(self.event(obj,**kwargs))
        self.now+=31_000
        self.assertIsNone(self.event(obj,received=NOW))
        self.assertEqual(obj.snapshot()['evaluated'][BTC],0)

    def test_freshness_and_order(self):
        self.save(); obj=self.engine(); self.ready(obj); self.now+=100; self.event(obj)
        self.assertIsNone(self.event(obj,received=self.now-1))
        self.now+=e.FRESH_MS+1
        self.assertEqual(obj.snapshot()['fresh_rsi'],{})

    def test_confirmed_conflict_quarantine(self):
        self.save(); self.now+=h.HOUR
        def bad(symbol,limit):
            data=rows(h.hour(self.now),limit); data[0]['close']='999'; return data
        obj=self.engine(fetch=bad)
        snap=self.pump(obj,lambda s:BTC in s['quarantined'])
        self.assertEqual(snap['ready'],[]); self.assertIsNone(self.event(obj))
        self.now+=h.HOUR; obj.service()
        self.assertEqual(obj.snapshot()['pending'],[])
        self.assertEqual(self.store.load(BTC,self.now)['anchor'],A)

    def test_transport_retry_bounded(self):
        def bad(symbol,limit):
            self.calls.append((symbol,limit)); raise OSError('offline')
        obj=self.engine(fetch=bad)
        for i in range(e.MAX_ATTEMPTS_PER_HOUR):
            self.pump(obj,lambda s:len(self.calls)==i+1 and BTC in s['errors'] and not s['pending'])
            self.now+=e.RETRY_DELAY_MS
        for _ in range(10): obj.service()
        self.assertEqual(len(self.calls),e.MAX_ATTEMPTS_PER_HOUR)
        self.assertIsNone(self.event(obj))

    def test_cross_hour_inflight_rejected(self):
        self.block.clear(); started=threading.Event()
        def fetch(symbol,limit):
            started.set(); self.block.wait(2); return rows(h.hour(self.now),limit)
        obj=self.engine(fetch=fetch); obj.service(); self.assertTrue(started.wait(1))
        self.now=A+h.HOUR+1; self.block.set()
        self.pump(obj,lambda s:not s['pending'] and BTC in s['errors'])
        self.assertIsNone(self.event(obj)); self.assertIsNone(self.store.load(BTC,self.now))
        self.now+=e.RETRY_DELAY_MS; self.ready(obj)
        self.assertEqual(self.event(obj).anchor,A+h.HOUR)

    def test_no_unbounded_pending_queue(self):
        self.block.clear(); obj=self.engine((BTC,ETH,'SOL-USDT'),workers=1)
        for _ in range(50): obj.service()
        self.assertEqual(len(obj.snapshot()['pending']),1)
        self.block.set(); self.ready(obj,(BTC,ETH,'SOL-USDT'))
        self.assertEqual(len(self.calls),3)

    def test_clock_regression_fails_closed(self):
        self.save(); obj=self.engine(); self.ready(obj); self.now-=1
        with self.assertRaises(h.HistoryError): self.event(obj)

    def test_invalid_symbols_and_closed_engine(self):
        with self.assertRaises(h.HistoryError): self.engine((BTC,BTC))
        obj=self.engine(); self.ready(obj)
        with self.assertRaises(h.HistoryError): self.event(obj,ETH)
        obj.close()
        with self.assertRaises(RuntimeError): obj.service()

if __name__=='__main__':
    unittest.main()
