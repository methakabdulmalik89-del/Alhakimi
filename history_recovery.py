"""V1.6.2: recover a strict 199-closed-candle history with minimal REST rows.

No network is performed on import. The caller supplies a trusted REST fetcher
and clock. This is a synchronous recovery component: run it outside a live
WebSocket reader. Never use the result after its anchor hour has changed.
"""
import time
from dataclasses import dataclass

import candle_history as h

# Conservative existing scanner policy; not an exchange API limit.
MAX_INCREMENTAL_GAP = 24


class RecoveryDeferred(h.HistoryError):
    """Retry later; the hour changed or the close guard is active."""


class RecoveryConflict(h.HistoryError):
    """Confirmed historical prices disagree. Do not silently replace them."""


@dataclass(frozen=True)
class RecoveryResult:
    symbol: str
    anchor: int
    observed_ms: int
    rows: tuple
    mode: str
    request_limits: tuple
    missing_hours: int | None


def now_ms():
    return time.time_ns() // 1_000_000


def bingx_fetch(symbol, limit):
    """Reuse the existing shared REST pacing/retry logic, only when called."""
    import scanner
    return scanner.bingx('/openApi/swap/v3/quote/klines',
                         symbol=symbol, interval='1h', limit=limit)


def _read_clock(clock):
    return h._timestamp(clock())


def _check_overlap(prior, fresh):
    if prior is None:
        return
    old = {row['time']: row['close'] for row in prior['rows']}
    for row in fresh:
        if row['time'] in old and old[row['time']] != row['close']:
            raise RecoveryConflict('confirmed history conflict; reconciliation required')


def recover_history(store, symbol, fetch=bingx_fetch, clock=now_ms):
    """Return ready closed rows; never use unconfirmed or stale history.

    Warm: zero REST calls. Gap 1..24: request gap+2 rows (one overlap,
    missing closed rows, and current candle). Cold/long gap: 200 rows.
    A structurally invalid incremental response permits one full fallback;
    conflicts, transport errors and hour changes propagate without fallback.
    request_limits counts logical fetch calls, not internal transport retries.
    Corrupt stores are not silently reset. The live candle is never returned.
    """
    symbol = h._symbol(symbol)
    initial = _read_clock(clock)
    anchor = h.hour(initial)
    prior = store.load(symbol, initial)
    missing = None if prior is None else prior['missing_hours']
    limits = []

    def result(mode):
        observed = _read_clock(clock)
        if observed < initial or h.hour(observed) != anchor:
            raise RecoveryDeferred('hour changed or clock regressed before use')
        snapshot = store.load(symbol, observed)
        if snapshot is None or not snapshot['ready']:
            raise h.HistoryError('history not ready after recovery')
        # Copy each row so callers cannot mutate the persistent snapshot.
        return RecoveryResult(symbol, anchor, observed,
                              tuple(dict(row) for row in snapshot['rows']),
                              mode, tuple(limits), missing)

    if prior is not None and prior['ready']:
        return result('cache')

    def request(limit):
        started = _read_clock(clock)
        if started < initial or h.hour(started) != anchor:
            raise RecoveryDeferred('hour changed or clock regressed before request')
        if started - anchor < h.CLOSE_GUARD_MS:
            raise RecoveryDeferred('REST close guard active')
        limits.append(limit)
        raw = fetch(symbol, limit)
        observed = _read_clock(clock)
        if observed < started or h.hour(observed) != anchor:
            raise RecoveryDeferred('REST request crossed hour or clock regressed')
        return raw, started, observed

    if missing is not None and 1 <= missing <= MAX_INCREMENTAL_GAP:
        raw, started, observed = request(missing + 2)
        try:
            # Reuse the same exact price/timestamp validator as V1.6.1.
            fresh = h._window(raw, missing + 2, anchor)
        except h.HistoryError:
            # Only malformed incremental data may trigger a full refresh.
            pass
        else:
            if fresh[0]['time'] != prior['rows'][-1]['time']:
                raise h.HistoryError('incremental overlap missing')
            _check_overlap(prior, fresh)
            merged = {row['time']: row for row in prior['rows']}
            merged.update({row['time']: row for row in fresh})
            window = [merged[t] for t in sorted(merged)[-h.WINDOW_COUNT:]]
            h.confirmed_rest_history(window, started, observed)
            store.save_rest(symbol, window, started, observed)
            return result('incremental')
        mode = 'full_fallback'
    else:
        mode = 'cold' if prior is None else 'full_gap'

    raw, started, observed = request(h.WINDOW_COUNT)
    closed, _, _ = h.confirmed_rest_history(raw, started, observed)
    _check_overlap(prior, closed)
    store.save_rest(symbol, raw, started, observed)
    return result(mode)
