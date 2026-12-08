"""V1.6.5.1: read-only RSI6 zone-entry detector for HybridEngine samples.

Feed each non-None Sample directly, once, in per-symbol socket order.
The caller must discard observations from disconnected/obsolete streams.
No REST, disk writes, Telegram, orders, callbacks or background queue.
Zone state survives hour changes and reconnects within this instance only.
Durable production state and delivery are intentionally outside this module.
"""
from dataclasses import dataclass
import math
import threading

import candle_history as h
from history_recovery import now_ms
from hybrid_engine import FRESH_MS, Sample
from scanner import signal

VERSION = 'V1.6.5.1'


@dataclass(frozen=True)
class SignalEvent:
    symbol: str
    direction: str
    anchor: int
    observed_ms: int
    detected_ms: int
    close: str
    rsi6: float
    candle_count: int
    detection_delay_ms: int
    sequence: int


class HybridSignals:
    """Bounded, in-memory state machine; one observation per accepted sample.

    Equal millisecond timestamps can be genuine distinct socket updates.
    The caller must preserve their order; timestamps alone cannot establish
    exchange ordering or deduplicate an arbitrarily replayed stream.
    Only valid current-hour observations change a zone. A missing sample is
    not a neutral reading. No hour, timeout or disconnect resets a zone.
    Detection delay is local receipt-to-decision wall-clock time, not network
    or Telegram latency. Clock regression fails closed until time catches up.
    """
    def __init__(self, symbols, *, clock=now_ms):
        symbols = tuple(h._symbol(x) for x in symbols)
        if not symbols or len(set(symbols)) != len(symbols):
            raise h.HistoryError('empty or duplicate symbols')
        if not callable(clock):
            raise TypeError('clock must be callable')
        self.symbols = symbols
        self.clock = clock
        self._lock = threading.Lock()
        self._zones = dict.fromkeys(symbols)
        self._last_seen = {}
        self._last_clock = None
        self._sequence = 0
        self._counts = dict(accepted=0, invalid=0, no_sample=0,
                            entries=0, exits=0, duplicates=0,
                            long_entries=0, short_entries=0)
        self._entries = dict.fromkeys(symbols, 0)
        self._max_delay = None
        self._total_delay = 0

    def _now(self):
        now = h._timestamp(self.clock())
        if self._last_clock is not None and now < self._last_clock:
            raise h.HistoryError('signal clock regressed')
        self._last_clock = now
        return now

    def observe(self, sample):
        """Return a SignalEvent on zone entry; otherwise return None.

        Validation and state changes are serialized. Do not replace per-frame
        calls with periodic snapshot polling, which can miss transient entries.
        """
        with self._lock:
            if sample is None:
                self._counts['no_sample'] += 1
                return None
            try:
                now = self._now()
                if type(sample) is not Sample:
                    raise h.HistoryError('expected HybridEngine Sample')
                symbol = h._symbol(sample.symbol)
                if symbol not in self._zones:
                    raise h.HistoryError('unexpected symbol')
                anchor = h._timestamp(sample.anchor)
                observed = h._timestamp(sample.observed_ms)
                if (anchor != h.hour(now) or h.hour(observed) != anchor
                        or not 0 <= now - observed <= FRESH_MS
                        or observed < self._last_seen.get(symbol, 0)):
                    raise h.HistoryError('stale, future or unordered sample')
                if type(sample.candle_count) is not int or sample.candle_count != h.WINDOW_COUNT:
                    raise h.HistoryError('invalid candle count')
                close = h._price(sample.close)
                value = sample.rsi6
                if (type(value) not in (int, float) or not math.isfinite(value)
                        or not 0 <= value <= 100):
                    raise h.HistoryError('invalid RSI6')
                # Reuse the exact production threshold function without rounding.
                direction = signal(value)
                detected = self._now()
                if h.hour(detected) != anchor or detected - observed > FRESH_MS:
                    raise h.HistoryError('sample expired during validation')
            except (ValueError, TypeError, OverflowError):
                self._counts['invalid'] += 1
                return None

            prior = self._zones[symbol]
            self._last_seen[symbol] = observed
            self._counts['accepted'] += 1
            if prior == direction:
                if direction is not None:
                    self._counts['duplicates'] += 1
                return None

            # A direct LONG -> SHORT switch exits one zone and enters another.
            self._zones[symbol] = direction
            if prior is not None:
                self._counts['exits'] += 1
            if direction is None:
                return None

            self._sequence += 1
            self._counts['entries'] += 1
            self._counts[direction.lower() + '_entries'] += 1
            self._entries[symbol] += 1
            delay = detected - observed
            self._total_delay += delay
            self._max_delay = delay if self._max_delay is None else max(self._max_delay, delay)
            return SignalEvent(symbol, direction, anchor, observed, detected,
                               close, float(value), sample.candle_count, delay,
                               self._sequence)

    def snapshot(self):
        """Copy bounded audit state; no network or persistence."""
        with self._lock:
            count = self._counts['entries']
            return {'version': VERSION, 'production_alerts': False,
                    'zones': dict(self._zones), 'counts': dict(self._counts),
                    'entries_by_symbol': dict(self._entries),
                    'last_seen_ms': dict(self._last_seen),
                    'detection_delay_mean_ms': self._total_delay / count if count else None,
                    'detection_delay_max_ms': self._max_delay}
