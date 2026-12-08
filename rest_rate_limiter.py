"""V1.6.4.1: shared adaptive pacing for public REST requests.

Standalone and offline on import. No network, WebSocket, Telegram or state
access. A caller must acquire before EVERY transport attempt and finish the
permit exactly once, including on errors. One instance per process/IP budget;
this cannot coordinate other processes or traffic sharing the same IP.
"""
import math
import threading
import time
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime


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
                or self.successes_to_recover < 1):
            raise ValueError('invalid adaptive policy')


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
    """Thread-safe, no burst accumulation, bounded local exponential cooldown.

    Success from an older generation cannot undo a newer rate-limit response.
    All callers share the same cooldown and pacing. The lock is never held
    during sleep or network I/O. The caller owns retries and transport timeout.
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

    def acquire(self, *, max_wait=None):
        """Reserve one request start, or raise TimeoutError without a permit."""
        if max_wait is not None and (isinstance(max_wait, bool)
                or not isinstance(max_wait, (int, float))
                or not math.isfinite(max_wait) or max_wait < 0):
            raise ValueError('invalid max_wait')
        deadline = None if max_wait is None else self._clock() + max_wait
        while True:
            with self._lock:
                now = self._clock()
                ready = max(self._next, self._blocked_until)
                if deadline is not None and (now > deadline or ready > deadline):
                    self._counts['deferred'] += 1
                    raise TimeoutError('REST pacing wait budget exceeded')
                wait = ready - now
                if wait <= 0:
                    permit = Permit(now, self._generation)
                    self._active.add(permit)
                    self._last_start = now
                    self._next = now + self._interval
                    self._counts['acquired'] += 1
                    return permit
            self._sleep(wait)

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

    def snapshot(self):
        """Copy metrics and current policy state without exposing credentials."""
        with self._lock:
            now = self._clock()
            return dict(self._counts, interval_seconds=self._interval,
                        cooldown_remaining_seconds=max(0.0, self._blocked_until - now),
                        next_wait_seconds=max(0.0, max(self._next, self._blocked_until) - now),
                        pressure=self._pressure, generation=self._generation,
                        success_streak=self._streak, in_flight=len(self._active))
