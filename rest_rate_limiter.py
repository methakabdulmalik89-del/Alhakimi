"""V1.6.6.7.4: fair bounded REST admission with adaptive pacing.

Standalone and offline on import. No network, WebSocket, Telegram or state
access. A caller must acquire before EVERY transport attempt and finish the
permit exactly once, including on errors. One instance per process/IP budget;
this cannot coordinate other processes or traffic sharing the same IP.
"""
import math
from collections import deque
import threading
import time
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime

_REAL_CLOCK = time.monotonic
_REAL_SLEEP = time.sleep


@dataclass(frozen=True)
class RatePolicy:
    # Local conservative policy, NOT a claim about BingX's current limits.
    base_interval: float = 1.05
    max_interval: float = 5.0
    first_cooldown: float = 12.0
    max_cooldown: float = 60.0
    increase_factor: float = 1.25
    recovery_factor: float = 0.90
    successes_to_recover: int = 20
    max_in_flight: int = 2
    max_queue: int = 1024

    def __post_init__(self):
        values = (self.base_interval, self.max_interval, self.first_cooldown,
                  self.max_cooldown, self.increase_factor, self.recovery_factor)
        if any(isinstance(v, bool) or not isinstance(v, (int, float))
               or not math.isfinite(v) or v <= 0 for v in values):
            raise ValueError('policy values must be finite and positive')
        if (self.max_interval < self.base_interval
                or self.max_cooldown < self.first_cooldown
                or self.increase_factor <= 1 or not 0 < self.recovery_factor < 1
                or type(self.successes_to_recover) is not int
                or self.successes_to_recover < 1
                or type(self.max_in_flight) is not int
                or not 1 <= self.max_in_flight <= 64
                or type(self.max_queue) is not int
                or not 1 <= self.max_queue <= 4096):
            raise ValueError('invalid adaptive policy')


class PacingDeferred(TimeoutError):
    """Local admission did not start a transport request; reschedule safely.

    retry_in_seconds is a lower bound, not a reservation or a guarantee.
    The caller must acquire again before a transport attempt.
    """
    def __init__(self, reason, retry_in_seconds):
        super().__init__('REST pacing wait budget exceeded')
        self.reason = reason
        self.retry_in_seconds = max(0.0, float(retry_in_seconds))


@dataclass(frozen=True, eq=False)
class Permit:
    started: float
    generation: int


def retry_after_seconds(value, wall_time=None):
    """Parse an HTTP Retry-After value (delay seconds or HTTP-date).

    Missing/malformed values return None. Valid delays are not shortened.
    Wall clock is used only for HTTP-date conversion, never for pacing.
    """
    if value is None or isinstance(value, bool):
        return None
    raw = str(value).strip()
    try:
        if raw.isascii() and raw.isdigit():
            delay = float(raw)
        else:
            date = parsedate_to_datetime(raw)
            if date.tzinfo is None:
                date = date.replace(tzinfo=timezone.utc)
            now = time.time() if wall_time is None else float(wall_time)
            delay = max(0.0, date.timestamp() - now)
        return delay if math.isfinite(delay) and delay >= 0 else None
    except (ValueError, TypeError, OverflowError, OSError, IndexError):
        return None


class AdaptiveRestLimiter:
    """FIFO admission, no burst accumulation, bounded exponential cooldown.

    Success from an older generation cannot undo a newer rate-limit response.
    All callers share the same cooldown, FIFO queue and in-flight budget.
    Condition waits release the lock; no lock is held during network I/O.
    Only the queue head can reserve a start. Each finish wakes waiters to
    recheck the latest cooldown. Injected clock/sleep support sequential
    virtual-time tests; real concurrent callers use the default clock/sleep.
    The caller owns logical retries, deduplication and transport timeouts.
    A supplied Retry-After can exceed the local cooldown cap; callers may use
    max_wait to defer instead of waiting indefinitely.
    """
    def __init__(self, policy=None, *, clock=time.monotonic, sleep=time.sleep):
        self.policy = RatePolicy() if policy is None else policy
        if not isinstance(self.policy, RatePolicy):
            raise TypeError('expected RatePolicy')
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._custom_sleep = sleep is not _REAL_SLEEP or clock is not _REAL_CLOCK
        self._queue = deque()
        self._wait_total = 0.0
        self._wait_max = 0.0
        self._queue_peak = 0
        self._deferred_reasons = {}
        self._interval = self.policy.base_interval
        self._next = 0.0
        self._blocked_until = 0.0
        self._generation = 0
        self._pressure = 0
        self._cooldown = 0.0
        self._streak = 0
        self._last_start = None
        self._active = set()
        self._counts = dict(acquired=0, success=0, rate_limit=0, failure=0,
                            stale_success=0, deferred=0, recoveries=0)

    def _defer(self, reason, delay):
        # Called under the condition lock. No permit or attempt is consumed.
        self._counts['deferred'] += 1
        self._deferred_reasons[reason] = self._deferred_reasons.get(reason, 0) + 1
        return PacingDeferred(reason, delay)

    def acquire(self, *, max_wait=None):
        """Reserve a FIFO request start, or raise PacingDeferred (TimeoutError).

        A zero wait budget permits only immediate admission. A deferred ticket
        is removed, never left blocking the queue. No transport is attempted
        by this class. A caller with no permit must not report finish().
        """
        if max_wait is not None and (isinstance(max_wait, bool)
                or not isinstance(max_wait, (int, float))
                or not math.isfinite(max_wait) or max_wait < 0):
            raise ValueError('invalid max_wait')
        entered = self._clock()
        deadline = None if max_wait is None else entered + max_wait
        ticket = object()
        with self._condition:
            now = self._clock()
            ready = max(self._next, self._blocked_until)
            # Do not occupy a queue slot when a known cooldown cannot fit.
            if deadline is not None and ready > deadline:
                raise self._defer('pacing', ready-now)
            if len(self._queue) >= self.policy.max_queue:
                raise self._defer('queue_full', max(ready-now, self._interval))
            self._queue.append(ticket)
            self._queue_peak = max(self._queue_peak, len(self._queue))
        try:
            while True:
                with self._condition:
                    now = self._clock()
                    ready = max(self._next, self._blocked_until)
                    head = self._queue[0] is ticket
                    capacity = len(self._active) < self.policy.max_in_flight
                    # For zero-budget calls, allow the initial lock acquisition
                    # overhead, but never wait behind another caller or cooldown.
                    immediate = max_wait == 0 and head and capacity and ready <= entered
                    if head and capacity and ready <= now and (
                            deadline is None or now <= deadline or immediate):
                        permit = Permit(now, self._generation)
                        self._queue.popleft()
                        self._active.add(permit)
                        self._last_start = now
                        self._next = now + self._interval
                        waited = max(0.0, now-entered)
                        self._wait_total += waited
                        self._wait_max = max(self._wait_max, waited)
                        self._counts['acquired'] += 1
                        self._condition.notify_all()
                        return permit
                    if deadline is not None and (now >= deadline or ready > deadline):
                        reason = 'pacing' if ready > deadline or (head and ready > now) else ('in_flight' if head else 'queue')
                        raise self._defer(reason, max(ready-now, 0.0))
                    remaining = None if deadline is None else max(0.0, deadline-now)
                    if not head or not capacity:
                        # Non-head waiters cannot reserve starts; no polling.
                        self._condition.wait(None if remaining is None else min(remaining, threading.TIMEOUT_MAX))
                        continue
                    wait = max(0.0, ready-now)
                    if remaining is not None:
                        wait = min(wait, remaining)
                    if not self._custom_sleep:
                        self._condition.wait(min(wait, threading.TIMEOUT_MAX))
                        continue
                # Sequential injected clock/sleep tests: advance outside lock.
                self._sleep(wait)
        finally:
            with self._condition:
                if ticket in self._queue:
                    self._queue.remove(ticket)
                    self._condition.notify_all()

    def admission_hint(self):
        """Non-reserving status for an external recovery coordinator.

        The lower bound cannot predict other callers' completion or future
        rate limits. Always call acquire() before actually using the API.
        """
        with self._lock:
            now = self._clock()
            delay = max(0.0, max(self._next, self._blocked_until)-now)
            return {'retry_in_seconds': delay,
                    'can_start_now': (not self._queue and delay == 0.0 and
                                      len(self._active) < self.policy.max_in_flight),
                    'queued': len(self._queue),
                    'in_flight': len(self._active)}

    def finish(self, permit, outcome, *, retry_after=None):
        """Report success, rate_limit (100410/429), or failure exactly once.

        retry_after is a parsed nonnegative number of seconds, not a header.
        Invalid arguments do not consume the permit. Non-rate errors never
        accelerate the limiter. In-flight requests cannot be cancelled here.
        """
        if outcome not in ('success', 'rate_limit', 'failure'):
            raise ValueError('invalid REST outcome')
        if retry_after is not None and (outcome != 'rate_limit'
                or isinstance(retry_after, bool)
                or not isinstance(retry_after, (int, float))
                or not math.isfinite(retry_after) or retry_after < 0):
            raise ValueError('invalid retry_after')
        with self._lock:
            if not isinstance(permit, Permit) or permit not in self._active:
                raise ValueError('unknown or already completed permit')
            self._active.remove(permit)
            now = self._clock()
            self._counts[outcome] += 1
            p = self.policy
            if outcome == 'rate_limit':
                self._generation += 1
                self._streak = 0
                self._pressure += 1
                self._interval = min(p.max_interval, self._interval * p.increase_factor)
                self._cooldown = min(p.max_cooldown, max(p.first_cooldown, self._cooldown * 2))
                delay = max(self._cooldown, retry_after or 0.0)
                self._blocked_until = max(self._blocked_until, now + delay)
                if self._last_start is not None:
                    self._next = max(self._next, self._last_start + self._interval)
            elif outcome == 'failure':
                if permit.generation == self._generation:
                    self._streak = 0
            elif permit.generation != self._generation or now < self._blocked_until:
                self._counts['stale_success'] += 1
            elif self._interval > p.base_interval or self._pressure:
                self._streak += 1
                if self._streak >= p.successes_to_recover:
                    self._interval = max(p.base_interval, self._interval * p.recovery_factor)
                    self._pressure = max(0, self._pressure - 1)
                    self._cooldown = max(p.first_cooldown, self._cooldown / 2) if self._pressure else 0.0
                    self._streak = 0
                    self._counts['recoveries'] += 1
                    # Never shorten an already promised pacing interval.
            self._condition.notify_all()

    def snapshot(self):
        """Copy metrics and current policy state without exposing credentials."""
        with self._lock:
            now = self._clock()
            return dict(self._counts, interval_seconds=self._interval,
                        cooldown_remaining_seconds=max(0.0, self._blocked_until - now),
                        next_wait_seconds=max(0.0, max(self._next, self._blocked_until) - now),
                        pressure=self._pressure, generation=self._generation,
                        success_streak=self._streak, in_flight=len(self._active),
                        max_in_flight=self.policy.max_in_flight,
                        queued=len(self._queue), queue_peak=self._queue_peak,
                        max_queue=self.policy.max_queue,
                        admission_wait_total_seconds=self._wait_total,
                        admission_wait_max_seconds=self._wait_max,
                        admission_wait_mean_seconds=(self._wait_total / self._counts['acquired']
                                                     if self._counts['acquired'] else 0.0),
                        deferred_reasons=dict(self._deferred_reasons))
