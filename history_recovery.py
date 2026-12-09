"""V1.6.6.7.2: incremental recovery and explicit historical reconciliation.

No network is performed on import. The caller supplies a trusted REST fetcher
and clock. This is a synchronous recovery component: run it outside a live
WebSocket reader. Never use the result after its anchor hour has changed.
"""
import time
from dataclasses import dataclass

import candle_history as h

# Conservative existing scanner policy; not an exchange API limit.
MAX_INCREMENTAL_GAP = 24
RECONCILE_MIN_MS = 2_000


class RecoveryDeferred(h.HistoryError):
    """Retry later; the hour changed or the close guard is active."""


class RecoveryConflict(h.HistoryError):
    """Confirmed historical prices disagree. Do not silently replace them."""
    def __init__(self, message, *, evidence=None):
        super().__init__(message)
        self.evidence = evidence

    def as_dict(self):
        return self.evidence


@dataclass(frozen=True)
class ReconciliationEvidence:
    """First full REST observation, bound to the exact stored history."""
    symbol: str
    anchor: int
    started_ms: int
    observed_ms: int
    base_digest: str
    rows: tuple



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


def _base_digest(symbol, prior):
    return h._digest(h._payload(symbol, prior['anchor'], prior['observed_ms'],
                                prior['rows']))


def _conflict(exc):
    return RecoveryConflict(str(exc), evidence=exc.as_dict())


def _check_overlap(prior, fresh, symbol, anchor):
    if prior is None:
        return
    differences = h.close_differences(prior['rows'], fresh)
    if differences:
        raise _conflict(h.HistoryConflict(symbol, differences,
                        previous_anchor=prior['anchor'], received_anchor=anchor))


def _save_verified(store, symbol, closed, anchor, observed, prior):
    try:
        return store._save_closed(symbol, closed, anchor, observed,
                                  expected_digest=None if prior is None else _base_digest(symbol, prior))
    except h.HistoryConflict as exc:
        raise _conflict(exc) from exc


def recover_history(store, symbol, fetch=bingx_fetch, clock=now_ms, *, candidate=None):
    """Return ready closed rows; never use unconfirmed or stale history.

    Warm: zero REST calls. Gap 1..24: request gap+2 rows (one overlap,
    missing closed rows, and current candle). Cold/long gap: 200 rows.
    A structurally invalid incremental response permits one full fallback;
    conflicts, transport errors and hour changes propagate without fallback.
    request_limits counts logical fetch calls, not internal transport retries.
    Corrupt stores are not silently reset. The live candle is never returned.
    Optional WS candidate is compared using the same 3-row REST response.
    A mismatch falls back to verified REST data, not another network request.
    Ordinary recovery never rewrites conflicting confirmed closes.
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
            _check_overlap(prior, fresh[:-1], symbol, anchor)
            mode = 'incremental'
            if missing == 1 and candidate is not None:
                if not isinstance(candidate, h.RolloverCandidate) or candidate.symbol != symbol:
                    raise h.HistoryError('invalid candidate identity')
                try:
                    store.confirm_rollover_rest(candidate, raw, started, observed)
                    return result('incremental_ws_match')
                except h.CandidateMismatch:
                    # REST remains authoritative; reuse the response below.
                    mode = 'incremental_ws_mismatch'
                except h.HistoryConflict as exc:
                    raise _conflict(exc) from exc
            merged = {row['time']: row for row in prior['rows']}
            merged.update({row['time']: row for row in fresh})
            window = [merged[t] for t in sorted(merged)[-h.WINDOW_COUNT:]]
            closed, _, _ = h.confirmed_rest_history(window, started, observed)
            _save_verified(store, symbol, closed, anchor, observed, prior)
            return result(mode)
        mode = 'full_fallback'
    else:
        mode = 'cold' if prior is None else 'full_gap'

    raw, started, observed = request(h.WINDOW_COUNT)
    closed, _, _ = h.confirmed_rest_history(raw, started, observed)
    _check_overlap(prior, closed, symbol, anchor)
    _save_verified(store, symbol, closed, anchor, observed, prior)
    return result(mode)


def _full_observation(symbol, fetch, clock, *, earliest_ms=None, anchor=None):
    started = _read_clock(clock)
    if earliest_ms is not None and started < earliest_ms:
        raise RecoveryDeferred('reconciliation observation spacing not reached')
    if anchor is not None and h.hour(started) != anchor:
        raise RecoveryDeferred('reconciliation crossed hour; restart verification')
    if started - h.hour(started) < h.CLOSE_GUARD_MS:
        raise RecoveryDeferred('REST close guard active')
    raw = fetch(symbol, h.WINDOW_COUNT)
    observed = _read_clock(clock)
    if observed < started or h.hour(observed) != h.hour(started):
        raise RecoveryDeferred('reconciliation request crossed hour or clock regressed')
    closed, actual_anchor, _ = h.confirmed_rest_history(raw, started, observed)
    return closed, actual_anchor, started, observed


def capture_reconciliation(store, symbol, fetch=bingx_fetch, clock=now_ms):
    """Capture the first independent full REST observation; never write.

    Call only for a quarantined symbol. Schedule the second observation later
    using the shared REST scheduler; this function does not sleep or retry.
    """
    symbol = h._symbol(symbol)
    initial = _read_clock(clock)
    prior = store.load(symbol, initial)
    if prior is None:
        raise h.HistoryError('reconciliation requires existing confirmed history')
    digest = _base_digest(symbol, prior)
    closed, anchor, started, observed = _full_observation(
        symbol, fetch, clock, earliest_ms=initial, anchor=h.hour(initial))
    if not h.close_differences(prior['rows'], closed):
        raise h.HistoryError('no confirmed conflict in first full observation')
    return ReconciliationEvidence(symbol, anchor, started, observed, digest,
                                  tuple((r['time'], r['close']) for r in closed))


def apply_reconciliation(store, evidence, *, record_evidence, fetch=bingx_fetch,
                         clock=now_ms):
    """Explicit correction path, never called implicitly by recover_history.

    Require two matching full REST closed windows, separate request times,
    unchanged base digest, and a caller-supplied durable evidence recorder.
    The recorder must return True only after recording the proposed repair.
    This is repeated confirmation from one exchange, not independent proof
    of exchange truth. The caller must keep the symbol quarantined until
    the engine has rebuilt its RSI state and recorded the repair outcome.
    """
    if not isinstance(evidence, ReconciliationEvidence) or not callable(record_evidence):
        raise h.HistoryError('invalid reconciliation evidence or recorder')
    symbol = h._symbol(evidence.symbol)
    initial = _read_clock(clock)
    first_start = h._timestamp(evidence.started_ms)
    first_end = h._timestamp(evidence.observed_ms)
    anchor = h._timestamp(evidence.anchor)
    if (first_start > first_end or first_end > initial or
            h.hour(first_start) != anchor or h.hour(first_end) != anchor or
            first_start - anchor < h.CLOSE_GUARD_MS):
        raise h.HistoryError('invalid reconciliation evidence timing')
    if h.hour(initial) != anchor:
        raise RecoveryDeferred('reconciliation evidence expired')
    if initial < first_end + RECONCILE_MIN_MS:
        raise RecoveryDeferred('reconciliation observation spacing not reached')
    first = h._window([{'time': t, 'close': c} for t, c in evidence.rows],
                      h.CLOSED_COUNT, anchor-h.HOUR)
    prior = store.load(symbol, initial)
    if prior is None or _base_digest(symbol, prior) != evidence.base_digest:
        raise RecoveryDeferred('reconciliation base changed')
    differences = h.close_differences(prior['rows'], first)
    if not differences:
        raise h.HistoryError('no confirmed conflict to reconcile')
    second, _, started, observed = _full_observation(
        symbol, fetch, clock, earliest_ms=max(initial, first_end+RECONCILE_MIN_MS),
        anchor=anchor)
    if first != second:
        raise RecoveryConflict('reconciliation REST observations disagree',
                               evidence={'symbol': symbol, 'anchor': anchor,
                                         'differences': [vars(d).copy() for d in h.close_differences(first, second)]})
    payload = h._payload(symbol, anchor, observed, second)
    audit = {'event': 'historical_repair_proposed', 'symbol': symbol,
             'base_digest': evidence.base_digest, 'replacement_digest': h._digest(payload),
             'previous_anchor': prior['anchor'], 'anchor': anchor,
             'previous_observed_ms': prior['observed_ms'],
             'first_request': [first_start, first_end], 'second_request': [started, observed],
             'previous_rows': [dict(r) for r in prior['rows']],
             'replacement_rows': [dict(r) for r in second],
             'differences': [vars(d).copy() for d in differences]}
    if record_evidence(audit) is not True:
        raise h.HistoryError('reconciliation evidence not durably recorded')
    # The only explicit correction write. Keep v1 schema and verify CAS
    # inside the same transaction so concurrent history cannot be overwritten.
    with store._connection() as db:
        db.execute('BEGIN IMMEDIATE')
        current = db.execute('SELECT payload,digest FROM history WHERE symbol=?',
                             (symbol,)).fetchone()
        if current is None:
            raise RecoveryDeferred('reconciliation base missing')
        checked = store._decode(symbol, current)
        if current[1] != evidence.base_digest or observed < checked['observed_ms']:
            raise RecoveryDeferred('reconciliation base changed')
        now = _read_clock(clock)
        if now < observed or h.hour(now) != anchor:
            raise RecoveryDeferred('reconciliation expired before commit')
        updated = db.execute('UPDATE history SET payload=?, digest=? WHERE symbol=? AND digest=?',
                             (payload, h._digest(payload), symbol, evidence.base_digest))
        if updated.rowcount != 1:
            raise RecoveryDeferred('reconciliation compare-and-swap failed')
    return RecoveryResult(symbol, anchor, observed, tuple(dict(r) for r in second),
                          'reconciled', (h.WINDOW_COUNT, h.WINDOW_COUNT),
                          prior['missing_hours'])
