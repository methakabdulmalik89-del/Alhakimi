import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import scanner as s
import ws_probe
import soak

class OptimizationTests(unittest.TestCase):
    def setUp(self):
        self.h = 200*s.HOUR
        self.current = self.h+20_000
        self.rows = [{'time':i*s.HOUR,'close':str(100+i%7)} for i in range(1,200)]
        self.cache = {'BTC-USDT':{'rows':self.rows}}
        self.ticks = {'BTC-USDT':{'time':self.current-100,'price':'109'}}
    def test_bulk_matches_full_rsi(self):
        with patch.object(s,'HISTORY',self.cache),patch.object(s,'PRICES',self.ticks),patch.object(s,'now_ms',return_value=self.current),patch.object(s,'bingx') as api:
            value=s.scan_one('BTC-USDT',0)[2]
            expected=s.validate_candles(self.rows+[{'time':self.h,'close':'109'}],0,self.current)[2]
            self.assertAlmostEqual(value,expected,places=12)
            api.assert_not_called()
    def test_stale_or_wrong_hour(self):
        for t in (self.current-31_000,self.current+1,self.h-1):
            with patch.object(s,'HISTORY',self.cache),patch.object(s,'PRICES',{'BTC-USDT':{'time':t,'price':'109'}}):
                with self.assertRaises(ValueError): s.from_bulk('BTC-USDT',0,self.current)
    def test_gap_rejected(self):
        self.rows.pop(50)
        with patch.object(s,'HISTORY',self.cache),patch.object(s,'PRICES',self.ticks):
            with self.assertRaises(ValueError): s.from_bulk('BTC-USDT',0,self.current)
    def test_incremental_refresh(self):
        self.rows.pop()
        fresh=[{'time':i*s.HOUR,'close':str(100+i%7)} for i in range(197,201)]
        with patch.object(s,'HISTORY',self.cache),patch.object(s,'PRICES',{}),patch.object(s,'now_ms',return_value=self.current),patch.object(s,'bingx',return_value=fresh) as api:
            result=s.scan_one('BTC-USDT',0)
            self.assertEqual(result[0],self.h)
            self.assertEqual(api.call_args.kwargs['limit'],4)
            self.assertEqual(s.HISTORY['BTC-USDT']['rows'][-1]['time'],self.h-s.HOUR)
    def test_incremental_missing_overlap_full_retry(self):
        fresh=[{'time':i*s.HOUR,'close':str(100+i%7)} for i in range(1,201)]
        with patch.object(s,'HISTORY',self.cache),patch.object(s,'PRICES',{}),patch.object(s,'now_ms',return_value=self.current),patch.object(s,'bingx',side_effect=[[fresh[-1]],fresh]) as api,patch.object(s.time,'sleep'):
            self.assertEqual(s.scan_one('BTC-USDT',0)[3],200)
            self.assertEqual(api.call_args.kwargs['limit'],200)
    def test_ws_gzip_and_interval(self):
        obj={'code':0,'dataType':'BTC-USDT@kline_1h','data':{'s':'BTC-USDT','K':{'t':self.h,'c':'109'}}}
        raw=gzip.compress(json.dumps(obj).encode())
        symbol,row=ws_probe.candle_event(raw,self.current)
        self.assertEqual(symbol,'BTC-USDT'); self.assertEqual(row['close'],'109')
        with self.assertRaises(ValueError): ws_probe.candle_event(raw,self.current+s.HOUR)
        obj['dataType']='BTC-USDT@kline_1m'
        self.assertIsNone(ws_probe.candle_event(json.dumps(obj),self.current))
    def test_metrics_percentile(self):
        with patch.object(s,'METRICS',{}):
            for x in range(1,101): s.timing('queue_seconds',x)
            self.assertEqual(s.summarize_metrics()['queue_seconds']['p95'],95)
    def test_edit_deferred(self):
        queued=[]
        with tempfile.TemporaryDirectory() as d,patch.object(s,'STATE',Path(d)/'state.json'),patch.object(s,'now_ms',return_value=self.current),patch.object(s,'EDIT_SUBMIT',lambda fn:queued.append(fn)),patch.object(s,'EDIT_JOBS',[]),patch.object(s,'telegram',side_effect=[({'date':self.current//1000,'message_id':1},10.1,10.2),({},11,11.1)]) as tg:
            self.assertEqual(s.deliver('t','c',{},'BTC-USDT','LONG','100',4,'1 USDT',self.h,self.current/1000,10),'sent')
            self.assertEqual(tg.call_count,1)
            self.assertEqual(queued[0](),'edited')
            self.assertEqual(tg.call_count,2)
    def test_continuity_rejects_gap_and_short_span(self):
        with tempfile.TemporaryDirectory() as d,patch.object(soak.Path,'write_text'):
            # Aggregate a mocked 2-run report, not a real 24h run.
            with patch.object(soak.glob,'glob',return_value=['x']),patch.object(soak.Path,'read_text',return_value=json.dumps({'runs':[{'start':0,'end':5,'code':0,'report':{'stats':{'valid':1},'contracts':1}},{'start':1000,'end':1005,'code':0,'report':{'stats':{'valid':1},'contracts':1}}]})):
                self.assertEqual(soak.aggregate('*'),1)
