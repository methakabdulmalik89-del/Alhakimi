"""V1.6.6.7.3: per-symbol confirmed history and bounded delayed audit.

WebSocket closes are candidates only. REST confirmation is still required.
Never feed DelayedSample to the live detector. A coordinator must drain the
separate audit queue and provide durable reconciliation evidence if enabled.
No network or disk I/O in observe(); no Telegram or production state access.
"""
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import math
import threading

import candle_history as h
import history_recovery as recovery
from scanner import rsi6

VERSION = 'V1.6.6.7.3'
FRESH_MS = 30_000
RETRY_DELAY_MS = 15_000
MAX_ATTEMPTS_PER_HOUR = 3
MAX_BUFFER_PER_SYMBOL = 1024
MAX_DELAYED_QUEUE = 65536


@dataclass(frozen=True)
class Sample:
    symbol: str
    anchor: int
    observed_ms: int
    close: str
    rsi6: float
    candle_count: int = h.WINDOW_COUNT


@dataclass(frozen=True)
class DelayedSample:
    """Audit only: never a live Sample or an authorization to send an alert."""
    symbol: str
    anchor: int
    observed_ms: int
    close: str
    rsi6: float
    history_ready_ms: int
    delay_ms: int
    candle_count: int = h.WINDOW_COUNT


def _value(prices, close):
    value = rsi6(list(prices) + [float(close)])
    if not math.isfinite(value) or not 0 <= value <= 100:
        raise h.HistoryError('invalid RSI6 result')
    return value


def _local_deferral(exc):
    # Compatibility with V1.6.4.3 until the shared scheduler exposes a
    # typed deferral. Do not classify arbitrary network TimeoutErrors here.
    return isinstance(exc, recovery.RecoveryDeferred) or (
        isinstance(exc, RuntimeError) and
        str(exc).startswith('REST pacing wait budget exceeded;') and
        isinstance(exc.__cause__, TimeoutError))


class HybridEngine:
    """Bounded coordinator, one recovery job per symbol, independent readiness.

    All REST/SQLite work runs outside the socket reader. The reader must
    validate stream identity and invalidate disconnected streams. The audit
    buffer is intentionally in memory, bounded, and not a lossless journal.
    Reconciliation is opt-in and requires a durable recorder. The recorder
    must return True only after persisting evidence and repair outcomes.
    """
    def __init__(self, store, symbols, *, fetch=recovery.bingx_fetch,
                 clock=recovery.now_ms, workers=4, record_evidence=None,
                 buffer_per_symbol=MAX_BUFFER_PER_SYMBOL,
                 delayed_capacity=MAX_DELAYED_QUEUE):
        symbols = tuple(h._symbol(x) for x in symbols)
        if not symbols or len(set(symbols)) != len(symbols):
            raise h.HistoryError('empty or duplicate symbols')
        if type(workers) is not int or not 1 <= workers <= 16:
            raise ValueError('invalid recovery worker count')
        if (type(buffer_per_symbol) is not int or not 1 <= buffer_per_symbol <= MAX_BUFFER_PER_SYMBOL
                or type(delayed_capacity) is not int or not 1 <= delayed_capacity <= MAX_DELAYED_QUEUE):
            raise ValueError('invalid audit buffer capacity')
        if record_evidence is not None and not callable(record_evidence):
            raise TypeError('invalid evidence recorder')
        self.symbols, self.store, self.fetch, self.clock = symbols, store, fetch, clock
        self.workers = workers
        self._recorder = record_evidence
        self._buffer_limit = buffer_per_symbol
        self._delayed_limit = delayed_capacity
        self._lock = threading.Lock()
        self._pool = ThreadPoolExecutor(max_workers=workers,
                                        thread_name_prefix='history-recovery')
        self._closed = False
        self._last_clock = None
        self._anchor = None
        self._cursor = 0
        self._ready = {}        # symbol -> (anchor, immutable prices, ready time)
        self._pending = {}      # symbol -> (requested anchor, phase, future)
        self._attempts = {}
        self._retry_after = {}
        self._quarantine = set()
        self._repair_blocked = set()
        self._repair_attempts = {}
        self._evidence = {}
        self._conflicts = {}
        self._repaired = 0
        self._errors = {}
        self._last_seen = {}
        self._last_live = {}    # symbol -> (anchor, receipt time, close)
        self._samples = {}
        self._buffers = {}      # current anchor only; per-symbol FIFO
        self._delayed = deque() # confirmed history + original observations
        self._buffered = dict.fromkeys(symbols, 0)
        self._buffer_dropped = dict.fromkeys(symbols, 0)
        self._delayed_dropped = dict.fromkeys(symbols, 0)
        self._delayed_evaluated = dict.fromkeys(symbols, 0)
        self._delayed_errors = dict.fromkeys(symbols, 0)
        self._deferred = dict.fromkeys(symbols, 0)
        self._first_ready = {}
        self._first_sample = {}
        self._frames = dict.fromkeys(symbols, 0)
        self._evaluated = dict.fromkeys(symbols, 0)
        self._discarded = dict.fromkeys(symbols, 0)
        self._modes = {}
        self._successful_limits = {}
        self._recoveries = 0

    def _drop_buffer(self, symbol):
        old = self._buffers.pop(symbol, None)
        if old:
            self._buffer_dropped[symbol] += len(old)

    def _now(self):
        if self._closed:
            raise RuntimeError('hybrid engine closed')
        now = h._timestamp(self.clock())
        if self._last_clock is not None and now < self._last_clock:
            raise h.HistoryError('hybrid clock regressed')
        self._last_clock = now
        anchor = h.hour(now)
        if anchor != self._anchor:
            self._anchor = anchor
            # Keep per-symbol historical anchors, never mark a stale window
            # ready for a new hour. No global destruction of confirmed rows.
            for symbol in tuple(self._buffers):
                self._drop_buffer(symbol)
            self._last_seen.clear()
            self._attempts.clear()
            self._retry_after.clear()
            self._repair_attempts.clear()
            self._evidence.clear()
            self._first_ready.clear()
            self._first_sample.clear()
            self._errors = {x: self._errors[x] for x in self._quarantine if x in self._errors}
        return now

    def _is_ready(self, symbol):
        row = self._ready.get(symbol)
        return row is not None and row[0] == self._anchor and symbol not in self._quarantine

    def _recover(self, symbol, anchor, last_live):
        # Last observed close is only a shadow candidate, never finality proof.
        now = h._timestamp(self.clock())
        candidate = None
        if (last_live is not None and last_live[0] == anchor-h.HOUR and
                0 < anchor-last_live[1] <= FRESH_MS and h.hour(now) == anchor):
            try:
                candidate = self.store.prepare_rollover(
                    symbol, {'time': last_live[0], 'close': last_live[2]}, now)
            except h.HistoryError:
                # Ordinary recovery validates storage independently. This is
                # not a waiver of corruption, conflicts or exact overlap.
                candidate = None
        if candidate is None:
            return recovery.recover_history(self.store, symbol, self.fetch, self.clock)
        return recovery.recover_history(self.store, symbol, self.fetch, self.clock,
                                        candidate=candidate)

    def _capture(self, symbol):
        return recovery.capture_reconciliation(self.store, symbol, self.fetch, self.clock)

    def _apply(self, evidence):
        result = recovery.apply_reconciliation(self.store, evidence,
                    record_evidence=self._recorder, fetch=self.fetch, clock=self.clock)
        # If the write succeeded but this acknowledgement fails, keep the
        # symbol isolated until an operator can inspect the durable journal.
        try:
            if self._recorder({'event': 'historical_repair_committed',
                               'symbol': result.symbol, 'anchor': result.anchor,
                               'observed_ms': result.observed_ms}) is not True:
                raise RuntimeError('repair outcome not durably recorded')
        except Exception as exc:
            raise _RepairOutcomeError('repair outcome not durably recorded') from exc
        return result

    def _accept_result(self, symbol, result, now):
        if result.symbol != symbol or result.observed_ms > now or result.anchor != self._anchor:
            raise h.HistoryError('invalid recovery result identity/time')
        closed = h._window(result.rows, h.CLOSED_COUNT, self._anchor-h.HOUR)
        prices = tuple(float(row['close']) for row in closed)
        self._ready[symbol] = (self._anchor, prices, now)
        self._first_ready.setdefault(symbol, now-self._anchor)
        self._errors.pop(symbol, None)
        self._retry_after.pop(symbol, None)
        # Audit only; never change the live sample or signal state. Hold a
        # single immutable price tuple per batch through shared references.
        for observed, close in self._buffers.pop(symbol, ()):
            if len(self._delayed) >= self._delayed_limit:
                old = self._delayed.popleft()
                self._delayed_dropped[old[0]] += 1
            self._delayed.append((symbol, self._anchor, observed, close, prices, now))

    def _record_failure(self, symbol, requested, phase, exc, now):
        self._errors[symbol] = f'{type(exc).__name__}: {exc}'[:500]
        if requested != self._anchor:
            # A previous-hour worker must not quarantine current-hour data.
            if isinstance(exc, _RepairOutcomeError):
                self._quarantine.add(symbol)
                self._repair_blocked.add(symbol)
            self._retry_after[symbol] = now + RETRY_DELAY_MS
            return
        conflict = isinstance(exc, (recovery.RecoveryConflict, h.HistoryConflict)) or (
            isinstance(exc, h.HistoryError) and 'confirmed history conflict' in str(exc))
        if conflict:
            self._quarantine.add(symbol)
            detail = exc.as_dict() if callable(getattr(exc, 'as_dict', None)) else None
            self._conflicts[symbol] = detail or {'symbol': symbol, 'message': str(exc)}
        if isinstance(exc, _RepairOutcomeError):
            self._quarantine.add(symbol)
            self._repair_blocked.add(symbol)
        self._ready.pop(symbol, None)
        self._samples.pop(symbol, None)
        if _local_deferral(exc):
            self._deferred[symbol] += 1
            if phase == 'recover':
                self._attempts[symbol] = max(0, self._attempts.get(symbol, 0)-1)
            elif phase == 'capture':
                self._repair_attempts[symbol] = max(0, self._repair_attempts.get(symbol, 0)-1)
            elif phase == 'apply':
                # A pacing defer keeps first evidence; expiry/base-change
                # requires new first evidence, not repeated stale submissions.
                if isinstance(exc, recovery.RecoveryDeferred):
                    self._evidence.pop(symbol, None)
                else:
                    self._repair_attempts[symbol] = max(0, self._repair_attempts.get(symbol, 0)-1)
        elif phase == 'apply':
            self._evidence.pop(symbol, None)
        self._retry_after[symbol] = now + RETRY_DELAY_MS

    def service(self):
        """Harvest done jobs and admit bounded round-robin work, no REST wait."""
        with self._lock:
            now = self._now()
            for symbol, (requested, phase, future) in list(self._pending.items()):
                if not future.done():
                    continue
                del self._pending[symbol]
                try:
                    result = future.result()
                    now = self._now()
                    if phase == 'capture':
                        if requested == self._anchor and result.anchor == self._anchor:
                            self._evidence[symbol] = result
                            self._retry_after[symbol] = result.observed_ms + recovery.RECONCILE_MIN_MS
                        continue
                    self._recoveries += 1
                    self._modes[result.mode] = self._modes.get(result.mode, 0) + 1
                    for limit in result.request_limits:
                        self._successful_limits[limit] = self._successful_limits.get(limit, 0) + 1
                    if requested != self._anchor or result.anchor != self._anchor:
                        # Even a committed repair from an old hour cannot
                        # authorize a current-hour sample; keep quarantine.
                        continue
                    self._accept_result(symbol, result, now)
                    if phase == 'apply':
                        self._quarantine.discard(symbol)
                        self._evidence.pop(symbol, None)
                        self._repaired += 1
                except Exception as exc:
                    now = self._now()
                    self._record_failure(symbol, requested, phase, exc, now)
            now = self._now()
            if now-self._anchor < h.CLOSE_GUARD_MS:
                return
            for _ in self.symbols:
                if len(self._pending) >= self.workers:
                    break
                symbol = self.symbols[self._cursor]
                self._cursor = (self._cursor+1) % len(self.symbols)
                if (self._is_ready(symbol) or symbol in self._pending or
                        now < self._retry_after.get(symbol, 0)):
                    continue
                if symbol in self._quarantine:
                    if self._recorder is None or symbol in self._repair_blocked:
                        continue
                    evidence = self._evidence.get(symbol)
                    if evidence is not None and evidence.anchor == self._anchor:
                        phase, future = 'apply', self._pool.submit(self._apply, evidence)
                    elif self._repair_attempts.get(symbol, 0) < MAX_ATTEMPTS_PER_HOUR:
                        self._repair_attempts[symbol] = self._repair_attempts.get(symbol, 0)+1
                        phase, future = 'capture', self._pool.submit(self._capture, symbol)
                    else:
                        continue
                else:
                    if self._attempts.get(symbol, 0) >= MAX_ATTEMPTS_PER_HOUR:
                        continue
                    self._attempts[symbol] = self._attempts.get(symbol, 0)+1
                    phase, future = 'recover', self._pool.submit(
                        self._recover, symbol, self._anchor, self._last_live.get(symbol))
                self._pending[symbol] = (self._anchor, phase, future)

    def observe(self, symbol, row, received_ms):
        """Consume a normalized current-hour update; no disk, REST or replay."""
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
                        not 0 <= now-observed <= FRESH_MS or
                        observed < self._last_seen.get(symbol, 0)):
                    raise h.HistoryError('stale, future or out-of-order update')
            except (h.HistoryError, KeyError, TypeError):
                self._discarded[symbol] += 1
                return None
            self._frames[symbol] += 1
            self._last_seen[symbol] = observed
            # Separate previous-hour candidate is retained until its recovery
            # has been scheduled. Do not overwrite it with the new live close.
            prior = self._last_live.get(symbol)
            if (prior is None or prior[0] == anchor or
                    self._is_ready(symbol) or prior[0] < anchor-h.HOUR):
                self._last_live[symbol] = (anchor, observed, close)
            ready = self._ready.get(symbol)
            if not self._is_ready(symbol):
                buffer = self._buffers.setdefault(symbol, deque())
                if len(buffer) >= self._buffer_limit:
                    buffer.popleft()
                    self._buffer_dropped[symbol] += 1
                buffer.append((observed, close))
                self._buffered[symbol] += 1
                self._discarded[symbol] += 1  # not delivered to live detector
                return None
            if observed < ready[2]:
                self._discarded[symbol] += 1
                return None
            value = _value(ready[1], close)
            finished = self._now()
            if self._anchor != anchor or finished-observed > FRESH_MS:
                self._discarded[symbol] += 1
                return None
            sample = Sample(symbol, anchor, observed, close, value)
            self._samples[symbol] = sample
            self._first_sample.setdefault(symbol, observed-anchor)
            self._evaluated[symbol] += 1
            return sample

    def drain_delayed_samples(self, max_items=256):
        """Return separate audit-only samples in per-symbol observation order.

        Take a bounded batch under lock, then compute RSI outside the lock.
        Only one coordinator should drain; results never mutate live zones.
        Consumers must account for overflow, disconnect and hour expiry.
        """
        if type(max_items) is not int or not 1 <= max_items <= 4096:
            raise ValueError('invalid delayed batch size')
        with self._lock:
            self._now()
            batch = [self._delayed.popleft() for _ in range(min(max_items, len(self._delayed)))]
        result, counts, errors = [], {}, {}
        for symbol, anchor, observed, close, prices, ready_ms in batch:
            try:
                value = _value(prices, close)
                result.append(DelayedSample(symbol, anchor, observed, close, value,
                                            ready_ms, max(0, ready_ms-observed)))
                counts[symbol] = counts.get(symbol, 0)+1
            except (ValueError, OverflowError):
                errors[symbol] = errors.get(symbol, 0)+1
        with self._lock:
            for symbol, count in counts.items():
                self._delayed_evaluated[symbol] += count
            for symbol, count in errors.items():
                self._delayed_errors[symbol] += count
        return result

    def invalidate_stream(self, symbols):
        """Forget disconnected stream observations; confirmed history remains."""
        with self._lock:
            self._now()
            symbols = tuple(symbols)
            if any(x not in self._frames for x in symbols):
                raise h.HistoryError('unexpected symbol')
            for symbol in symbols:
                self._samples.pop(symbol, None)
                self._last_seen.pop(symbol, None)
                self._last_live.pop(symbol, None)
                self._drop_buffer(symbol)

    def snapshot(self):
        with self._lock:
            now = self._now()
            fresh = {x: sample for x, sample in self._samples.items()
                     if self._is_ready(x) and sample.anchor == self._anchor and
                     0 <= now-sample.observed_ms <= FRESH_MS}
            return {'version': VERSION, 'anchor': self._anchor,
                    'symbols': list(self.symbols),
                    'ready': sorted(x for x in self.symbols if self._is_ready(x)),
                    'pending': sorted(self._pending),
                    'quarantined': sorted(self._quarantine),
                    'errors': dict(self._errors),
                    'conflicts': dict(self._conflicts),
                    'reconciled': self._repaired,
                    'repair_blocked': sorted(self._repair_blocked),
                    'frames': dict(self._frames), 'evaluated': dict(self._evaluated),
                    'discarded': dict(self._discarded),
                    'fresh_rsi': {x: vars(v).copy() for x, v in fresh.items()},
                    'recoveries': self._recoveries, 'recovery_modes': dict(self._modes),
                    'successful_request_limits': dict(self._successful_limits),
                    'local_deferrals': dict(self._deferred),
                    'first_ready_after_hour_ms': dict(self._first_ready),
                    'first_sample_after_hour_ms': dict(self._first_sample),
                    'buffered': dict(self._buffered),
                    'buffer_pending': {x: len(v) for x, v in self._buffers.items()},
                    'buffer_dropped': dict(self._buffer_dropped),
                    'delayed_pending': len(self._delayed),
                    'delayed_dropped': dict(self._delayed_dropped),
                    'delayed_evaluated': dict(self._delayed_evaluated),
                    'delayed_errors': dict(self._delayed_errors),
                    'production_alerts': False}

    def close(self):
        """Stop admission; wait for already-running jobs outside engine lock."""
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self._pool.shutdown(wait=True, cancel_futures=True)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()


class _RepairOutcomeError(RuntimeError):
    """Repair write succeeded but audit acknowledgement failed; stay isolated."""
