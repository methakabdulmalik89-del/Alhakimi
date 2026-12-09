"""V1.6.6.7.6: persistent offline regressions for the root recovery fixes.

Uses synthetic candles, controlled clocks, temporary SQLite and fake transports.
No BingX network, Telegram delivery or production state. Existing test modules
remain unchanged. A passing suite is not proof of live rollover continuity.
"""
import gzip
import json
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import candle_history as h
import history_recovery as r
import hybrid_engine as e
import hybrid_market_probe as m
import scanner as s
import ws_probe as w
import test_rest_integration as t
import test_hybrid_market_probe as market_fixture
from scanner import rsi6
from hybrid_signals import HybridSignals
from rest_rate_limiter import AdaptiveRestLimiter, RatePolicy, PacingDeferred
from test_candle_history import ANCHOR, START, END, rows as history_rows
from test_hybrid_engine import A as ENGINE_ANCHOR, NOW, BTC, ETH, rows as engine_rows

class ShadowTests(unittest.TestCase):
    def setUp(self):
        import tempfile
        from pathlib import Path
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.store=h.HistoryStore(Path(self.tmp.name)/'history.sqlite3')
        self.symbol='SOL-USDT'; self.store.save_rest(self.symbol, history_rows(), START, END)
        self.next=ANCHOR+h.HOUR; self.start=START+h.HOUR; self.end=END+h.HOUR
        self.fresh=history_rows(self.next)[-3:]
    def candidate(self): return self.store.prepare_rollover(self.symbol,self.fresh[-2],self.next+100)
    def confirm(self,c=None): return self.store.confirm_rollover_rest(c or self.candidate(), self.fresh,self.start,self.end)
    def test_shadow_not_ready(self):
        c=self.candidate(); self.assertEqual(len(c.rows),199); self.assertFalse(self.store.load(self.symbol,self.end)['ready']); self.assertEqual(c.rows[-1][0],ANCHOR)
    def test_match_and_live_exclusion(self):
        self.assertTrue(self.confirm()); self.assertEqual(self.store.ready_rows(self.symbol,self.end),h._window(history_rows(self.next),200,self.next)[:-1])
    def test_mismatch_does_not_write(self):
        c=self.store.prepare_rollover(self.symbol,dict(self.fresh[-2],close='999'),self.next+100)
        with self.assertRaises(h.CandidateMismatch) as e: self.confirm(c)
        self.assertEqual(e.exception.difference.previous,'999'); self.assertFalse(self.store.load(self.symbol,self.end)['ready'])
    def test_confirmed_conflict_exact(self):
        c=self.candidate(); self.fresh[0]['close']='999'
        with self.assertRaises(h.HistoryConflict) as e: self.confirm(c)
        self.assertEqual(e.exception.as_dict()['differences'][0]['time'],ANCHOR-h.HOUR); self.assertFalse(self.store.load(self.symbol,self.end)['ready'])
    def test_inspect_and_save_conflict(self):
        r=history_rows();r[2]['close']='777'; old=self.store.load(self.symbol,END)
        d=self.store.inspect_rest(self.symbol,r,START,END+1)['differences'];self.assertEqual(d[0]['received'],'777')
        with self.assertRaises(h.HistoryConflict) as e:self.store.save_rest(self.symbol,r,START,END+1)
        self.assertEqual(e.exception.as_dict()['differences'],d); self.assertEqual(self.store.load(self.symbol,END),old)
    def test_candidate_stale_base(self):
        c=self.candidate(); self.store.save_rest(self.symbol,history_rows(),START,END+1)
        with self.assertRaises(h.HistoryError): self.confirm(c)
    def test_tampered_candidate(self):
        c=self.candidate(); changed=((c.rows[0][0],'999'),)+c.rows[1:]
        with self.assertRaises(h.HistoryError): self.confirm(replace(c,rows=changed))
    def test_reject_invalid_timing_and_gap(self):
        with self.assertRaises(h.HistoryError): self.store.confirm_rollover_rest(self.candidate(),self.fresh,self.next+1,self.end)
        with self.assertRaises(h.HistoryError): self.store.prepare_rollover(self.symbol,self.fresh[-2],self.next+h.HOUR)
    def test_exact_decimal_equivalence(self):
        self.assertFalse(h.close_differences([{'time':ANCHOR,'close':'10.000'}],[{'time':ANCHOR,'close':'1e1'}]))
    def test_atomic_cas(self):
        c=self.candidate(); orig=self.store._save_closed
        def race(*a,**kw):
            orig(self.symbol,h._window(history_rows(),200,ANCHOR)[:-1],ANCHOR,END+1)
            return orig(*a,**kw)
        self.store._save_closed=race
        with self.assertRaises(h.HistoryError): self.confirm(c)
        self.assertFalse(self.store.load(self.symbol,self.end)['ready'])

class NewRecoveryTests(unittest.TestCase):
    def setUp(self):
        t=tempfile.TemporaryDirectory(); self.addCleanup(t.cleanup)
        self.store=h.HistoryStore(Path(t.name)/'db.sqlite3')
        self.symbol='SOL-USDT'; self.store.save_rest(self.symbol,history_rows(),START,END)
        self.at=END+h.HOUR; self.calls=[]; self.audit=[]
    def clock(self): return self.at
    def fetch(self,s,n):
        self.calls.append(n); return history_rows(h.hour(self.at))[-n:]
    def conflicting(self,s,n):
        data=self.fetch(s,n)
        for x in data:
            if x['time']==ANCHOR-h.HOUR: x['close']='999.125'
        return data
    def capture(self):
        return r.capture_reconciliation(self.store,self.symbol,self.conflicting,self.clock)
    def recorder(self,a): self.audit.append(a); return True
    def apply(self,e,fetch=None,recorder=None):
        return r.apply_reconciliation(self.store,e,fetch=fetch or self.conflicting,clock=self.clock,record_evidence=recorder or self.recorder)
    def test_conflict_has_exact_evidence(self):
        with self.assertRaises(r.RecoveryConflict) as cm:
            r.recover_history(self.store,self.symbol,self.conflicting,self.clock)
        self.assertEqual(cm.exception.as_dict()['differences'][0]['received'],'999.125')
        self.assertEqual(self.calls,[3]); self.assertFalse(self.store.load(self.symbol,self.at)['ready'])
    def test_matching_ws_uses_one_call(self):
        candidate=self.store.prepare_rollover(self.symbol,history_rows(ANCHOR+h.HOUR)[-2],self.at)
        x=r.recover_history(self.store,self.symbol,self.fetch,self.clock,candidate=candidate)
        self.assertEqual(x.mode,'incremental_ws_match'); self.assertEqual(self.calls,[3])
    def test_mismatching_ws_uses_same_rest(self):
        candidate=self.store.prepare_rollover(self.symbol,{'time':ANCHOR,'close':'9999'},self.at)
        x=r.recover_history(self.store,self.symbol,self.fetch,self.clock,candidate=candidate)
        self.assertEqual(x.mode,'incremental_ws_mismatch'); self.assertEqual(self.calls,[3]); self.assertNotEqual(x.rows[-1]['close'],'9999')
    def test_repair_requires_two_matching_observations(self):
        e=self.capture(); self.at+=2000; x=self.apply(e)
        self.assertEqual(self.calls,[200,200]); self.assertEqual(x.mode,'reconciled')
        self.assertEqual(len(self.audit),1); self.assertEqual(self.audit[0]['differences'][0]['received'],'999.125')
        self.assertEqual(self.store.ready_rows(self.symbol,self.at)[-2]['close'],'999.125')
        self.assertEqual(len(self.audit[0]['previous_rows']),199)
    def test_disagreement_preserves_old(self):
        e=self.capture(); old=self.store.load(self.symbol,self.at); self.at+=2000
        with self.assertRaises(r.RecoveryConflict): self.apply(e,fetch=self.fetch)
        self.assertEqual(self.audit,[]); self.assertEqual(self.store.load(self.symbol,self.at),old)
    def test_spacing_no_request(self):
        e=self.capture()
        with self.assertRaises(r.RecoveryDeferred): self.apply(e)
        self.assertEqual(self.calls,[200])
    def test_expired_evidence_no_request(self):
        e=self.capture(); self.at+=h.HOUR
        with self.assertRaises(r.RecoveryDeferred): self.apply(e)
        self.assertEqual(self.calls,[200])
    def test_recorder_failure_preserves_old(self):
        e=self.capture(); old=self.store.load(self.symbol,self.at); self.at+=2000
        with self.assertRaises(h.HistoryError): self.apply(e,recorder=lambda a:False)
        self.assertEqual(self.store.load(self.symbol,self.at),old)
    def test_cas_detects_concurrent_writer(self):
        e=self.capture(); self.at+=2000
        def recorder(a):
            self.store.save_rest(self.symbol,history_rows(h.hour(self.at)),self.at,self.at)
            return True
        with self.assertRaises(r.RecoveryDeferred): self.apply(e,recorder=recorder)
        self.assertNotEqual(self.store.ready_rows(self.symbol,self.at)[-2]['close'],'999.125')
    def test_no_conflict_no_reconciliation(self):
        with self.assertRaises(h.HistoryError): r.capture_reconciliation(self.store,self.symbol,self.fetch,self.clock)
        self.assertFalse(self.store.load(self.symbol,self.at)['ready'])
    def test_hour_crossing_during_second_request(self):
        e=self.capture(); self.at+=2000
        def fetch(s,n):
            d=self.conflicting(s,n); self.at+=h.HOUR; return d
        with self.assertRaises(r.RecoveryDeferred): self.apply(e,fetch=fetch)
        self.assertFalse(self.store.load(self.symbol,self.at)['ready'])

class NewEngineTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.store=h.HistoryStore(Path(self.tmp.name)/'hist.sqlite3')
        self.now=NOW; self.calls=[]; self.engines=[]
        self.gate=threading.Event(); self.gate.set()
        self.addCleanup(self.cleanup)
    def cleanup(self):
        self.gate.set()
        for obj in self.engines: obj.close()
    def fetch(self,symbol,limit):
        self.calls.append((symbol,limit)); self.gate.wait(2)
        return engine_rows(h.hour(self.now),limit)
    def eng(self,symbols=(BTC,),**kw):
        obj=e.HybridEngine(self.store,symbols,clock=lambda:self.now,**{'fetch':self.fetch,**kw}); self.engines.append(obj); return obj
    def seed(self,symbol=BTC): self.store.save_rest(symbol,engine_rows(ENGINE_ANCHOR),ENGINE_ANCHOR+15000,ENGINE_ANCHOR+16000)
    def pump(self,obj,fn):
        end=time.monotonic()+3
        while time.monotonic()<end:
            obj.service(); s=obj.snapshot()
            if fn(s): return s
            time.sleep(.002)
        self.fail(obj.snapshot())
    def obs(self,obj,symbol=BTC,price='110'):
        return obj.observe(symbol,{'time':h.hour(self.now),'close':price},self.now)
    def test_candidate_confirm_and_mismatch(self):
        for i,sym in enumerate((BTC,ETH)):
            self.seed(sym)
        obj=self.eng((BTC,ETH)); self.pump(obj,lambda s:len(s['ready'])==2)
        self.now=ENGINE_ANCHOR+h.HOUR-1000
        self.obs(obj,BTC,engine_rows(ENGINE_ANCHOR+h.HOUR,3)[-2]['close']); self.obs(obj,ETH,'999')
        self.now=ENGINE_ANCHOR+h.HOUR+1000
        self.assertIsNone(self.obs(obj,BTC)); self.assertEqual(obj.snapshot()['ready'],[])
        self.now=ENGINE_ANCHOR+h.HOUR+20000
        s=self.pump(obj,lambda s:len(s['ready'])==2)
        self.assertEqual(s['recovery_modes'],{'cache':2,'incremental_ws_match':1,'incremental_ws_mismatch':1})
        self.assertCountEqual(self.calls,[(BTC,3),(ETH,3)])
        self.assertEqual(self.store.load(ETH,self.now)['rows'][-1]['close'],h._price(engine_rows(ENGINE_ANCHOR+h.HOUR,3)[-2]['close']))
    def test_delayed_samples_are_not_live_and_exact(self):
        self.gate.clear(); obj=self.eng(); obj.service()
        for price in ['1','100','1000']:
            self.assertIsNone(self.obs(obj,price=price)); self.now+=1
        self.gate.set(); self.pump(obj,lambda s:BTC in s['ready'])
        batch=obj.drain_delayed_samples()
        self.assertEqual([x.close for x in batch],['1','1E+2','1E+3'])
        detector=HybridSignals((BTC,),clock=lambda:self.now)
        for x in batch:
            self.assertIs(type(x),e.DelayedSample)
            self.assertEqual(x.rsi6,rsi6([float(y['close']) for y in engine_rows()[:-1]]+[float(x.close)]))
            self.assertIsNone(detector.observe(x))
        self.assertEqual(detector.snapshot()['counts']['accepted'],0)
        self.assertEqual(obj.snapshot()['evaluated'][BTC],0)
        self.assertIsNotNone(self.obs(obj))
    def test_overflow_counted(self):
        self.gate.clear(); obj=self.eng(buffer_per_symbol=2,delayed_capacity=1); obj.service()
        for p in ['1','2','3']: self.obs(obj,price=p)
        self.gate.set(); s=self.pump(obj,lambda s:BTC in s['ready'])
        self.assertEqual(s['buffer_dropped'][BTC],1); self.assertEqual(s['delayed_dropped'][BTC],1)
        self.assertEqual(obj.drain_delayed_samples()[0].close,'3')
    def test_disconnect_and_hour_drop_pending(self):
        self.gate.clear(); obj=self.eng(); obj.service(); self.obs(obj); obj.invalidate_stream((BTC,))
        self.assertEqual(obj.snapshot()['buffer_dropped'][BTC],1)
        self.obs(obj); self.now+=h.HOUR; self.assertEqual(obj.snapshot()['buffer_dropped'][BTC],2)
    def test_local_deferral_not_attempt_budget(self):
        def fetch(symbol,limit):
            self.calls.append((symbol,limit))
            if len(self.calls)<=4:
                try: raise TimeoutError('local')
                except TimeoutError as exc: raise RuntimeError('REST pacing wait budget exceeded; last=unknown') from exc
            return engine_rows(h.hour(self.now),limit)
        obj=self.eng(fetch=fetch)
        for i in range(4):
            self.pump(obj,lambda s:s['local_deferrals'][BTC]==i+1 and not s['pending']); self.now+=e.RETRY_DELAY_MS
        self.pump(obj,lambda s:BTC in s['ready']); self.assertEqual(len(self.calls),5)
    def test_conflict_other_symbol_continues_and_reconciliation(self):
        self.seed(BTC); self.seed(ETH); self.now+=h.HOUR; journal=[]
        overlap=ENGINE_ANCHOR-h.HOUR
        def fetch(sym,limit):
            self.calls.append((sym,limit)); data=engine_rows(h.hour(self.now),limit)
            if sym==BTC:
                for row in data:
                    if row['time']==overlap: row['close']='999'
            return data
        def record(x): journal.append(x); return True
        obj=self.eng((BTC,ETH),fetch=fetch,record_evidence=record)
        s=self.pump(obj,lambda s:BTC in s['quarantined'] and ETH in s['ready'])
        self.assertEqual(s['conflicts'][BTC]['differences'][0]['received'],'999')
        self.assertIsNotNone(self.obs(obj,ETH)); self.assertIsNone(self.obs(obj,BTC))
        self.now+=e.RETRY_DELAY_MS
        self.pump(obj,lambda s:len(self.calls)>=3 and not s['pending'])
        self.now+=2000
        s=self.pump(obj,lambda s:s['reconciled']==1)
        self.assertEqual(s['ready'],[BTC,ETH]); self.assertEqual(s['quarantined'],[])
        self.assertEqual([x['event'] for x in journal],['historical_repair_proposed','historical_repair_committed'])
        self.assertIsNotNone(self.obs(obj,BTC))
    def test_repair_requires_durable_outcome(self):
        self.seed(); self.now+=h.HOUR; overlap=ENGINE_ANCHOR-h.HOUR
        def fetch(sym,limit):
            data=engine_rows(h.hour(self.now),limit)
            for row in data:
                if row['time']==overlap: row['close']='999'
            return data
        obj=self.eng(fetch=fetch,record_evidence=lambda x:x['event']=='historical_repair_proposed')
        self.pump(obj,lambda s:BTC in s['quarantined']); self.now+=e.RETRY_DELAY_MS
        self.pump(obj,lambda s:BTC in obj._evidence and not s['pending']); self.now+=2000
        s=self.pump(obj,lambda s:BTC in s['repair_blocked']); self.assertEqual(s['ready'],[])
        self.assertIsNone(self.obs(obj)); self.assertEqual(s['reconciled'],0)
    def test_freshness_uses_current_anchor(self):
        self.seed(); obj=self.eng(); self.pump(obj,lambda s:BTC in s['ready']); self.obs(obj)
        self.now=ENGINE_ANCHOR+h.HOUR+1; s=obj.snapshot(); self.assertEqual(s['ready'],[]); self.assertEqual(s['fresh_rsi'],{})
        self.assertEqual(s['first_ready_after_hour_ms'],{})

class RestQueueTests(unittest.TestCase):
    def limiter(self, **kw):
        return AdaptiveRestLimiter(RatePolicy(base_interval=.01,max_interval=.05, first_cooldown=.04,max_cooldown=.2, **kw))
    def until(self, pred):
        end=time.monotonic()+2
        while time.monotonic()<end:
            if pred(): return
            time.sleep(.001)
        self.fail('condition not reached')
    def test_fifo_and_capacity(self):
        l=self.limiter(max_in_flight=1)
        p=l.acquire(); order=[]
        def run(i):
            permit=l.acquire(max_wait=2)
            order.append(i)
            l.finish(permit,'success')
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures=[]
            for i in range(8):
                futures.append(pool.submit(run,i)); self.until(lambda:l.snapshot()['queued']==i+1)
            l.finish(p,'success')
            for f in futures: f.result(3)
        self.assertEqual(order,list(range(8)))
        self.assertEqual(l.snapshot()['queue_peak'],8)
        self.assertEqual(l.snapshot()['queued'],0)
    def test_typed_deferral_and_no_attempt(self):
        l=self.limiter(); p=l.acquire(); l.finish(p,'rate_limit',retry_after=.15)
        with self.assertRaises(PacingDeferred) as cm: l.acquire(max_wait=.01)
        self.assertEqual(cm.exception.reason,'pacing'); self.assertGreater(cm.exception.retry_in_seconds,.1)
        self.assertEqual(l.snapshot()['acquired'],1); self.assertEqual(l.snapshot()['queued'],0)
    def test_queue_capacity(self):
        l=self.limiter(max_in_flight=1,max_queue=1); p=l.acquire()
        with ThreadPoolExecutor(max_workers=1) as pool:
            f=pool.submit(l.acquire,max_wait=1); self.until(lambda:l.snapshot()['queued']==1)
            with self.assertRaises(PacingDeferred) as cm: l.acquire(max_wait=1)
            self.assertEqual(cm.exception.reason,'queue_full'); l.finish(p,'success'); l.finish(f.result(2),'success')
        self.assertEqual(l.snapshot()['queued'],0)
    def test_expired_head_removed(self):
        l=self.limiter(max_in_flight=1); p=l.acquire()
        with ThreadPoolExecutor(max_workers=2) as pool:
            f=pool.submit(l.acquire,max_wait=.08); self.until(lambda:l.snapshot()['queued']==1)
            g=pool.submit(l.acquire,max_wait=1); self.until(lambda:l.snapshot()['queued']==2)
            with self.assertRaises(PacingDeferred): f.result(1)
            self.assertEqual(l.snapshot()['queued'],1); l.finish(p,'success'); l.finish(g.result(2),'success')
        self.assertEqual(l.snapshot()['acquired'],2)
    def test_new_cooldown_respected_by_waiter(self):
        l=self.limiter(max_in_flight=1); p=l.acquire()
        with ThreadPoolExecutor(max_workers=1) as pool:
            f=pool.submit(l.acquire,max_wait=1); self.until(lambda:l.snapshot()['queued']==1)
            before=time.monotonic(); l.finish(p,'rate_limit',retry_after=.12); q=f.result(2)
            self.assertGreaterEqual(q.started-before,.119); l.finish(q,'success')
    def test_non_reserving_hint_and_zero_wait(self):
        l=self.limiter(max_in_flight=1); self.assertTrue(l.admission_hint()['can_start_now'])
        p=l.acquire(max_wait=0); self.assertFalse(l.admission_hint()['can_start_now'])
        with self.assertRaises(PacingDeferred): l.acquire(max_wait=0)
        self.assertEqual(l.snapshot()['acquired'],1); l.finish(p,'success')
    def test_maximum_inflight_543(self):
        l=AdaptiveRestLimiter(RatePolicy(base_interval=.0001,max_interval=.001,max_in_flight=2)); active=0; peak=0; lock=threading.Lock()
        def run(_):
            nonlocal active,peak
            p=l.acquire(max_wait=5)
            with lock: active+=1; peak=max(peak,active)
            time.sleep(.0005)
            with lock: active-=1
            l.finish(p,'success')
            return p.started
        with ThreadPoolExecutor(max_workers=16) as pool: starts=sorted(pool.map(run,range(543)))
        self.assertLessEqual(peak,2); self.assertEqual(l.snapshot()['acquired'],543)
        self.assertEqual(l.snapshot()['deferred'],0); self.assertEqual(l.snapshot()['queued'],0)
        self.assertTrue(all(b-a>=.000099999 for a,b in zip(starts,starts[1:])))
    def test_invalid_bounds(self):
        for kw in ({'max_queue':0},{'max_in_flight':True},{'max_in_flight':65}):
            with self.assertRaises(ValueError): RatePolicy(**kw)

class AdapterTests(unittest.TestCase):
    setUp = t.RestIntegrationTests.setUp
    send = t.RestIntegrationTests.send
    request = t.RestIntegrationTests.request
    assert_counts = t.RestIntegrationTests.assert_counts

    def test_pure_deferral_preserves_attempt_budget(self):
        p = self.limiter.acquire()
        self.limiter.finish(p, 'rate_limit', retry_after=120)
        with self.assertRaises(s.RestPacingDeferred) as err:
            self.request()
        x=err.exception
        self.assertTrue(x.before_transport)
        self.assertEqual(x.attempts_started,0)
        self.assertEqual(x.retry_in_seconds,120)
        self.assertEqual(x.reason,'pacing')
        self.assertIsInstance(x.__cause__,PacingDeferred)
        self.assertTrue(e._local_deferral(x))
        self.assertEqual(self.transport.call_count,0)
        self.assertEqual(self.metrics['rest_pacing_deferred_before_transport'],1)
        self.assertEqual(self.metrics.get('rest_attempts',0),0)

    def test_retry_defer_counts_actual_transport(self):
        self.results=[t.http_error(429,120)]
        with self.assertRaises(s.RestPacingDeferred) as err:
            self.request()
        x=err.exception
        self.assertFalse(x.before_transport)
        self.assertEqual(x.attempts_started,1)
        self.assertFalse(e._local_deferral(x))
        self.assertEqual(x.retry_in_seconds,120)
        self.assertEqual(self.metrics['rest_pacing_deferred_after_transport'],1)
        self.assert_counts(1,0,1,0,0)

    def test_network_timeout_is_not_admission_deferral(self):
        self.results=[TimeoutError('network') for _ in range(3)]
        with self.assertRaisesRegex(RuntimeError,'TimeoutError') as err:
            self.request()
        self.assertFalse(isinstance(err.exception,s.RestPacingDeferred))
        self.assertFalse(e._local_deferral(err.exception))
        self.assert_counts(3,2,0,3,0)

    def test_zero_budget_success_then_deferral(self):
        self.results=[t.response({'code':0,'data':[]})]
        self.assertEqual(s.bingx_with_budget(t.PATH,max_wait=0),[])
        with self.assertRaises(s.RestPacingDeferred) as err:
            s.bingx_with_budget(t.OTHER_PATH,max_wait=0)
        self.assertTrue(err.exception.before_transport)
        self.assert_counts(1,0,0,0,1)

    def test_admission_hint_does_not_reserve(self):
        self.assertTrue(s.rest_admission_hint()['can_start_now'])
        self.assertEqual(self.limiter.snapshot()['acquired'],0)
        self.results=[t.response({'code':0,'data':[]})]
        self.request()
        hint=s.rest_admission_hint()
        self.assertFalse(hint['can_start_now'])
        self.assertAlmostEqual(hint['retry_in_seconds'],1.05)
        self.assert_counts(1,0,0,0,1)

    def test_cross_endpoint_cooldown_and_recovery(self):
        self.results=[t.http_error(429,120),t.response({'code':0,'data':[]})]
        with self.assertRaises(s.RestPacingDeferred): self.request()
        with self.assertRaises(s.RestPacingDeferred): self.request(t.OTHER_PATH)
        self.clock.sleep(120)
        self.assertEqual(self.request(t.OTHER_PATH),[])
        self.assert_counts(2,0,1,0,1)
        self.assertEqual(self.metrics['rest_pacing_deferred_before_transport'],1)
        self.assertEqual(self.metrics['rest_pacing_deferred_after_transport'],1)

class MarketRecoveryTests(unittest.TestCase):
    # Reuse fixtures without inheriting or rediscovering the old tests.
    setUp = market_fixture.MarketProbeTests.setUp
    seed = market_fixture.MarketProbeTests.seed
    fetch = market_fixture.MarketProbeTests.fetch
    connect = market_fixture.MarketProbeTests.connect

    def test_new_stale_checkpoint_classification_not_readiness(self):
        self.seed(); self.clock.value += h.HOUR
        report={}
        eligible=m.qualify(self.store,report,clock=self.clock,fetch=self.fetch,
                  discover=lambda:market_fixture.SYMBOLS,sleep=lambda _:None,reuse_stale=True)
        self.assertEqual(eligible,market_fixture.SYMBOLS)
        self.assertEqual(report['logical_rest_requests'],0)
        self.assertEqual(report['deferred_history'],list(market_fixture.SYMBOLS))
        for x in market_fixture.SYMBOLS:
            self.assertFalse(self.store.load(x,self.clock())['ready'])

    def test_new_journal_fsync_and_cap(self):
        journal=m.RepairJournal(self.store.path.parent)
        self.assertTrue(journal({'event':'test'}))
        self.assertEqual(journal.records(),[{'event':'test'}])
        with patch.object(m,'MAX_EVIDENCE_BYTES',1):
            self.assertFalse(journal({'event':'blocked'}))
        self.assertTrue(journal.failed)
        self.assertFalse(journal({'event':'later'}))

    def test_new_audit_deferral_not_transport(self):
        def f(symbol,limit):
            raise s.RestPacingDeferred('cooldown',10,0,'unknown')
        audit=m.RecoveryAudit(f,self.clock)
        with self.assertRaises(s.RestPacingDeferred):audit(market_fixture.SYMBOLS[0],3)
        self.assertEqual(audit.records()[0]['deferred_before_transport'],1)
        self.assertEqual(audit.records()[0]['failed_calls'],0)

    def test_new_conflict_repair_while_other_symbol_live(self):
        self.seed(); report={}; advance=threading.Event(); stop=threading.Event()
        healthy_during_repair=[]
        def ticker():
            while not stop.wait(.015):
                if advance.is_set():
                    with self.clock.condition:self.clock.value+=500
        thread=threading.Thread(target=ticker,daemon=True);thread.start()
        def log(msg):
            if msg.startswith('ROLLOVER TARGET'):
                self.clock.rollover();advance.set()
        def fetch(symbol,limit):
            data=self.fetch(symbol,limit)
            if h.hour(self.clock())==market_fixture.A+h.HOUR and symbol==market_fixture.SYMBOLS[0]:
                for row in data:
                    if row['time']==market_fixture.A-h.HOUR:row['close']='999'
                if limit==200:
                    # Inspect independent reader activity during the repair.
                    healthy_during_repair.append(self.sockets[1].prices[market_fixture.SYMBOLS[1]] if len(self.sockets)>1 else 0)
            return data
        try:
            with patch.object(m,'MIN_POST_MS',20_000),patch.object(m,'COLLECT_SECONDS',12),patch.object(m.u,'partition',return_value=((market_fixture.SYMBOLS[0],),(market_fixture.SYMBOLS[1],))),patch.object(m,'log',side_effect=log):
                passed=m.collect(self.store,market_fixture.SYMBOLS,report,clock=self.clock,fetch=fetch,connect=self.connect)
        finally:
            stop.set();thread.join(1)
        self.assertTrue(passed, (report.get('error'),report.get('checks'),report.get('final',{}).get('errors')))
        self.assertEqual(report['final']['reconciled'],1)
        self.assertEqual(report['max_quarantined'],1)
        self.assertTrue(healthy_during_repair and all(healthy_during_repair))
        self.assertEqual([x['event'] for x in report['repair_evidence']],['historical_repair_proposed','historical_repair_committed'])
        self.assertFalse(report['continuity_target_met'])
        self.assertFalse(report['production_ready'])
        self.assertEqual(report['final']['quarantined'],[])
        self.assertGreater(report['delayed_audit']['evaluated'],0)

WS_ANCHOR=500000*h.HOUR
WS_SYMBOL='BTC-USDT'
def frame(close='1.2345', stamp=WS_ANCHOR, **extra):
    return {'code':0,'dataType':WS_SYMBOL+'@kline_1h','s':WS_SYMBOL,
            'data':[dict(T=stamp,c=close,**extra)]}

class ParserTests(unittest.TestCase):
    def parse(self, obj, current=WS_ANCHOR+20_000, **kw):
        return w.candle_event(json.dumps(obj),current,**kw)
    def test_exact_unquoted_number(self):
        price='1.123456789012345678901234567890123456789'
        raw=json.dumps(frame('REPLACE')).replace('"REPLACE"',price)
        self.assertEqual(w.candle_event(raw,WS_ANCHOR+20_000)[1]['close'],price)
    def test_exact_quoted_gzip(self):
        price='0.000012345678901234567890123456789'
        raw=gzip.compress(json.dumps(frame(price)).encode())
        self.assertEqual(w.candle_event(raw,WS_ANCHOR+20_000)[1]['close'],price)
    def test_duplicate_keys(self):
        raw=json.dumps(frame()).replace('"c": "1.2345"','"c": "1", "c": "2"')
        with self.assertRaisesRegex(ValueError,'duplicate JSON field'):
            w.candle_event(raw,WS_ANCHOR+20_000)
    def test_nested_symbol_conflict(self):
        obj={'dataType':WS_SYMBOL+'@kline_1h','data':{'s':WS_SYMBOL,'K':{'t':WS_ANCHOR,'c':'10','s':'ETH-USDT'}}}
        with self.assertRaises(ValueError): self.parse(obj)
    def test_strict_receipt(self):
        for t in (True, -1, WS_ANCHOR+0.5, 2**64):
            with self.subTest(t=t),self.assertRaises(ValueError): self.parse(frame(),t)
    def test_bad_prices(self):
        for p in (' 1','1_000','1e9999','1e-9999',True,None):
            with self.subTest(p=p),self.assertRaises(ValueError): self.parse(frame(p))
    def test_previous_grace(self):
        obj=frame(stamp=WS_ANCHOR-h.HOUR)
        self.assertEqual(self.parse(obj,WS_ANCHOR+5000,allow_previous=True)[1]['time'],WS_ANCHOR-h.HOUR)
        for t,allow in ((WS_ANCHOR+5001,True),(WS_ANCHOR,False)):
            with self.assertRaises(ValueError): self.parse(obj,t,allow_previous=allow)
    def test_finality_flags_not_authority(self):
        self.assertEqual(self.parse(frame(x=True,closed=True)),(WS_SYMBOL,{'time':WS_ANCHOR,'close':'1.2345'}))
    def test_huge_decimal_exponent(self):
        raw=json.dumps(frame('REPLACE')).replace('"REPLACE"','1e999999999999999999999999')
        with self.assertRaises(ValueError): w.candle_event(raw,WS_ANCHOR+20000)
    def test_nonfinite_json(self):
        raw=json.dumps(frame(float('nan')))
        with self.assertRaises(ValueError): w.candle_event(raw,WS_ANCHOR+20000)

if __name__ == '__main__':
    unittest.main()
