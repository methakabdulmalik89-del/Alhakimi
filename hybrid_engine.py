"""V1.6.3.1: read-only bridge from confirmed REST history to live WS closes.

A coordinator calls service() periodically; socket readers call observe()
with normalized, ordered 1h events from ws_probe.candle_event. REST/SQLite
work happens only in recovery workers. No alerts, orders or Telegram.
Only samples observed AFTER history is ready are evaluated (no backfill
of transient live observations). At rollover, wait for REST confirmation.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import math
import threading

import candle_history as h
import history_recovery as recovery
from scanner import rsi6

VERSION = 'V1.6.3.1'
FRESH_MS = 30_000
RETRY_DELAY_MS = 15_000
MAX_ATTEMPTS_PER_HOUR = 3


@dataclass(frozen=True)
class Sample:
    symbol: str
    anchor: int
    observed_ms: int
    close: str
    rsi6: float
    candle_count: int = h.WINDOW_COUNT


class HybridEngine:
    """Thread-safe, bounded recovery bridge; one job per symbol at a time.

    A trusted caller supplies symbols, a HistoryStore and a wall clock in ms.
    It owns subscriptions, validates frame identity and invalidates streams on
    disconnect. No calls to service/observe after close. A sample is valid at
    its observation, not a guarantee of the market price at delivery time.
    """
    def __init__(self, store, symbols, *, fetch=recovery.bingx_fetch,
                 clock=recovery.now_ms, workers=4):
        symbols = tuple(h._symbol(x) for x in symbols)
        if not symbols or len(set(symbols)) != len(symbols):
            raise h.HistoryError('empty or duplicate symbols')
        if type(workers) is not int or not 1 <= workers <= 16:
            raise ValueError('invalid recovery worker count')
        self.symbols = symbols
        self.store = store
        self.fetch = fetch
        self.clock = clock
        self.workers = workers
        self._lock = threading.Lock()
        self._pool = ThreadPoolExecutor(max_workers=workers,
                                        thread_name_prefix='history-recovery')
        self._closed = False
        self._last_clock = None
        self._anchor = None
        self._cursor = 0
        self._ready = {}        # symbol -> (anchor, immutable price tuple, ready time)
        self._pending = {}      # symbol -> (requested anchor, future)
        self._attempts = {}
        self._retry_after = {}
        self._quarantine = set()  # confirmed price conflict: manual review
        self._errors = {}
        self._last_seen = {}
        self._samples = {}
        self._frames = dict.fromkeys(symbols, 0)
        self._evaluated = dict.fromkeys(symbols, 0)
        self._discarded = dict.fromkeys(symbols, 0)
        self._modes = {}
        self._successful_limits = {}
        self._recoveries = 0

    def _now(self):
        # Called with lock held. Fail closed if wall clock regresses.
        if self._closed:
            raise RuntimeError('hybrid engine closed')
        now = h._timestamp(self.clock())
        if self._last_clock is not None and now < self._last_clock:
            raise h.HistoryError('hybrid clock regressed')
        self._last_clock = now
        anchor = h.hour(now)
        if anchor != self._anchor:
            self._anchor = anchor
            self._ready.clear()
            self._samples.clear()
            self._last_seen.clear()
            self._attempts.clear()
            self._retry_after.clear()
            self._errors = {x: self._errors[x] for x in self._quarantine}
        return now

    def _recover(self, symbol):
        # No engine lock is held during REST or SQLite calls.
        return recovery.recover_history(self.store, symbol, self.fetch,
                                        self.clock)

    def service(self):
        """Nonblocking coordinator step: harvest completed jobs, submit work.

        Never waits for a pending future. Round-robin admission is bounded by
        workers, with no unbounded queue. Retry policy is provisional; adaptive
        API pacing belongs to V1.6.4. Do not call from a network fetcher.
        """
        with self._lock:
            now = self._now()
            for symbol, (requested, future) in list(self._pending.items()):
                if not future.done():
                    continue
                del self._pending[symbol]
                try:
                    result = future.result()
                    self._recoveries += 1
                    self._modes[result.mode] = self._modes.get(result.mode, 0) + 1
                    for limit in result.request_limits:
                        self._successful_limits[limit] = self._successful_limits.get(limit, 0) + 1
                    now = self._now()
                    # A completion from the previous hour cannot make us ready.
                    if requested != self._anchor or result.anchor != self._anchor:
                        continue
                    if result.symbol != symbol or result.observed_ms > now:
                        raise h.HistoryError('invalid recovery result identity/time')
                    closed = h._window(result.rows, h.CLOSED_COUNT,
                                       self._anchor - h.HOUR)
                    self._ready[symbol] = (self._anchor,
                                          tuple(float(row['close']) for row in closed), now)
                    self._errors.pop(symbol, None)
                except Exception as exc:
                    if isinstance(exc, recovery.RecoveryConflict) or (
                            isinstance(exc, h.HistoryError) and
                            'confirmed history conflict' in str(exc)):
                        self._quarantine.add(symbol)
                    self._errors[symbol] = f'{type(exc).__name__}: {exc}'[:300]
                    self._ready.pop(symbol, None)
                    self._samples.pop(symbol, None)
                    self._retry_after[symbol] = now + RETRY_DELAY_MS
            now = self._now()
            if now - self._anchor < h.CLOSE_GUARD_MS:
                return
            for _ in self.symbols:
                if len(self._pending) >= self.workers:
                    break
                symbol = self.symbols[self._cursor]
                self._cursor = (self._cursor + 1) % len(self.symbols)
                if (symbol in self._ready or symbol in self._pending or
                        symbol in self._quarantine or
                        now < self._retry_after.get(symbol, 0) or
                        self._attempts.get(symbol, 0) >= MAX_ATTEMPTS_PER_HOUR):
                    continue
                self._attempts[symbol] = self._attempts.get(symbol, 0) + 1
                self._pending[symbol] = (self._anchor,
                                          self._pool.submit(self._recover, symbol))

    def observe(self, symbol, row, received_ms):
        """Consume one normalized candle update. Never performs REST/disk I/O.

        Returns a Sample only if the symbol has a current confirmed history.
        Reader must deliver updates in socket order; old/future or stale frames
        are rejected. Live closes never become confirmed history here.
        """
        with self._lock:
            now = self._now()
            if symbol not in self._frames:
                raise h.HistoryError('unexpected symbol')
            try:
                observed = h._timestamp(received_ms)
                if not isinstance(row, dict):
                    raise h.HistoryError('invalid candle row')
                anchor = h._timestamp(row['time'])
                close = h._price(row['close'])
                if (anchor != self._anchor or h.hour(observed) != anchor or
                        not 0 <= now - observed <= FRESH_MS or
                        observed < self._last_seen.get(symbol, 0)):
                    raise h.HistoryError('stale, future or out-of-order update')
            except (h.HistoryError, KeyError, TypeError):
                self._discarded[symbol] += 1
                return None
            self._frames[symbol] += 1
            self._last_seen[symbol] = observed
            ready = self._ready.get(symbol)
            if ready is None or ready[0] != anchor or observed < ready[2]:
                self._discarded[symbol] += 1
                return None
            value = rsi6(list(ready[1]) + [float(close)])
            if not math.isfinite(value) or not 0 <= value <= 100:
                raise h.HistoryError('invalid RSI6 result')
            finished = self._now()
            if self._anchor != anchor or finished - observed > FRESH_MS:
                self._discarded[symbol] += 1
                return None
            sample = Sample(symbol, anchor, observed, close, value)
            self._samples[symbol] = sample
            self._evaluated[symbol] += 1
            return sample

    def invalidate_stream(self, symbols):
        """On disconnect, forget observations; confirmed history stays valid."""
        with self._lock:
            self._now()
            symbols = tuple(symbols)
            if any(x not in self._frames for x in symbols):
                raise h.HistoryError('unexpected symbol')
            for symbol in symbols:
                self._samples.pop(symbol, None)
                self._last_seen.pop(symbol, None)

    def snapshot(self):
        """Report distinct history readiness and fresh WS/RSI sample coverage."""
        with self._lock:
            now = self._now()
            fresh = {x: sample for x, sample in self._samples.items()
                     if sample.anchor == self._anchor and
                     0 <= now - sample.observed_ms <= FRESH_MS}
            return {'version': VERSION, 'anchor': self._anchor,
                    'symbols': list(self.symbols),
                    'ready': sorted(self._ready),
                    'pending': sorted(self._pending),
                    'quarantined': sorted(self._quarantine),
                    'errors': dict(self._errors),
                    'frames': dict(self._frames),
                    'evaluated': dict(self._evaluated),
                    'discarded': dict(self._discarded),
                    'fresh_rsi': {x: vars(v).copy() for x, v in fresh.items()},
                    'recoveries': self._recoveries,
                    'recovery_modes': dict(self._modes),
                    # Only successful logical recovery requests, not API retries.
                    'successful_request_limits': dict(self._successful_limits),
                    'production_alerts': False}

    def close(self):
        """Stop admission; wait for already-running REST jobs outside lock."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._pool.shutdown(wait=True, cancel_futures=True)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
