"""Alhakimi V1.4: independent, read-only scan monitoring."""
import math
import threading
import time
from datetime import datetime, timedelta, timezone

TZ = timezone(timedelta(hours=3))


class ScanMonitor:
    """Thread-safe counters and periodic heartbeat; never sends trading alerts."""

    def __init__(self, total, mode='audit', *, interval=15, stall_after=60,
                 clock=time.monotonic, emit=None):
        if total <= 0 or mode not in ('audit', 'live'):
            raise ValueError('invalid monitor configuration')
        if interval <= 0 or stall_after <= 0:
            raise ValueError('invalid monitor timing')
        self.total = total
        self.mode = mode
        self.interval = interval
        self.stall_after = stall_after
        self.clock = clock
        self.emit = emit if emit is not None else lambda line: print(line, flush=True)
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.thread = None
        self.started = self.last_progress = clock()
        self.valid = self.failed = self.long = self.short = 0
        self.seen = set()
        self.delivery = {}
        self.phase = 'scan'

    def _log(self, level, message):
        with self.lock:
            stamp = datetime.now(TZ).isoformat(timespec='milliseconds')
            self.emit(f'{stamp} {level} {message}')

    def result(self, symbol, *, rsi=None, failed=False):
        if not failed and (rsi is None or not math.isfinite(rsi) or not 0 <= rsi <= 100):
            raise ValueError('invalid RSI observation')
        with self.lock:
            if self.phase != 'scan' or symbol in self.seen or len(self.seen) >= self.total:
                raise ValueError('unexpected or duplicate scan result')
            self.seen.add(symbol)
            self.last_progress = self.clock()
            if failed:
                self.failed += 1
            else:
                self.valid += 1
                self.long += int(rsi <= 5)
                self.short += int(rsi >= 98)
            # Never expose individual symbols or RSI values in production logs.
            if self.mode == 'audit':
                self._log('WARNING' if failed else 'INFO',
                          f'{symbol} FAILED' if failed else f'{symbol} RSI6={rsi:.6f}')
            if len(self.seen) % 25 == 0 or len(self.seen) == self.total:
                self.progress()

    def delivery_result(self, status):
        if status not in ('sent', 'expired', 'delivery_failed', 'edit_failed', 'edited'):
            raise ValueError('invalid delivery status')
        with self.lock:
            self.delivery[status] = self.delivery.get(status, 0) + 1

    def snapshot(self):
        with self.lock:
            done = self.valid + self.failed
            elapsed = max(0.0, self.clock() - self.started)
            idle = max(0.0, self.clock() - self.last_progress)
            return dict(total=self.total, scanned=done, remaining=self.total-done,
                        valid=self.valid, failed=self.failed,
                        progress_percent=round(100*done/self.total, 2),
                        coverage_percent=round(100*self.valid/self.total, 2),
                        elapsed_seconds=round(elapsed, 3),
                        eta_seconds=round(elapsed*(self.total-done)/done, 3)
                        if done and self.phase == 'scan' else None,
                        idle_seconds=round(idle, 3), long=self.long, short=self.short,
                        phase=self.phase, delivery=dict(self.delivery))

    def progress(self):
        with self.lock:
            s = self.snapshot()
            eta = 'N/A' if s['eta_seconds'] is None else f"{s['eta_seconds']:.1f}s"
            self._log('INFO', f"PROGRESS {s['scanned']}/{s['total']} "
                      f"({s['progress_percent']:.2f}%) | REMAINING={s['remaining']} "
                      f"SUCCESS={s['valid']} FAILED={s['failed']} "
                      f"ELAPSED={s['elapsed_seconds']:.1f}s ETA={eta} "
                      f"LONG={s['long']} SHORT={s['short']}")

    def heartbeat(self):
        with self.lock:
            s = self.snapshot()
            if self.phase == 'scan':
                self.progress()
                if s['remaining'] and s['idle_seconds'] >= self.stall_after:
                    self._log('WARNING', f"NO SCAN PROGRESS for {s['idle_seconds']:.1f}s; "
                              'possible slow request or stall')
            elif self.phase == 'delivery':
                self._log('INFO', 'HEARTBEAT: waiting for delivery completion')

    def _loop(self):
        while not self.stop_event.wait(self.interval):
            self.heartbeat()

    def start(self):
        with self.lock:
            if self.thread is not None or self.stop_event.is_set():
                raise RuntimeError('monitor already started or closed')
            self.thread = threading.Thread(target=self._loop, name='scan-monitor', daemon=True)
            self.thread.start()
            self._log('INFO', f'MONITOR START mode={self.mode} contracts={self.total}')

    def scan_complete(self):
        with self.lock:
            if len(self.seen) != self.total:
                raise RuntimeError('scan results incomplete')
            self.progress()
            self.phase = 'delivery'

    def close(self):
        self.stop_event.set()
        if self.thread is not None and self.thread is not threading.current_thread():
            self.thread.join()
        with self.lock:
            self.phase = 'closed'
