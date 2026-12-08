"""V1.6.5.3: read-only hybrid cold/warm probe with live signal observation.

Runs two independent WS/engine sessions in the same hour using one temporary
SQLite database. No production cache, orders, Telegram or alert state access.
The cold session must bootstrap 200 rows/symbol; warm restart must use no REST.
Each session has its own in-memory signal detector; no durable zone state.
Rollover and cross-runner persistence are separate acceptance tests.
"""
import argparse
import collections
import json
import math
import tempfile
import threading
import time
import uuid
from pathlib import Path

import candle_history as h
import history_recovery as recovery
import hybrid_engine as hybrid
from hybrid_signals import HybridSignals
import scanner as s
import ws_probe as w

VERSION = 'V1.6.5.3'
SYMBOLS = tuple(w.SYMBOLS_10)
REPORT = Path('hybrid_report.json')
COLD_SECONDS = 180
WARM_SECONDS = 90
MIN_SESSION_SECONDS = 20
MIN_START_REMAINING_SECONDS = 420
MIN_EVALUATIONS = 2
MAX_RECORDED_SIGNALS = 256


def log(message):
    print(f'{s.stamp(time.time())} HYBRID {message}', flush=True)


class FetchAudit:
    """Count all logical requests, including failed ones; transport retries separate."""
    def __init__(self, fetch):
        self.fetch = fetch
        self.lock = threading.Lock()
        self.calls = collections.Counter()

    def __call__(self, symbol, limit):
        with self.lock:
            self.calls[(symbol, limit)] += 1
        return self.fetch(symbol, limit)

    def records(self):
        with self.lock:
            return [{'symbol': symbol, 'limit': limit, 'count': count}
                    for (symbol, limit), count in sorted(self.calls.items())]


def transport_counts():
    with s.CACHE_LOCK:
        return {k: s.METRICS.get(k, 0) for k in
                ('rest_attempts', 'rest_retries', 'rest_rate_limits')}


def require_hour(clock, anchor):
    now = h._timestamp(clock())
    if h.hour(now) != anchor:
        raise RuntimeError('probe crossed hour; repeat same-hour test')
    return now


def reference_check(store, snapshot, symbols):
    """Replay the exact sampled close against confirmed SQLite rows.

    This checks the integration, not independent BingX chart parity.
    No REST call is made by this reference check.
    """
    samples = snapshot['fresh_rsi']
    if set(samples) != set(symbols):
        raise ValueError('incomplete fresh RSI samples')
    deltas = {}
    for symbol in symbols:
        sample = samples[symbol]
        observed = sample['observed_ms']
        if (sample['symbol'] != symbol or sample['anchor'] != snapshot['anchor']
                or h.hour(observed) != snapshot['anchor']
                or sample['candle_count'] != h.WINDOW_COUNT):
            raise ValueError('invalid sample identity or anchor')
        rows = store.ready_rows(symbol, observed)
        window = rows + [{'time': sample['anchor'], 'close': sample['close']}]
        anchor, _, expected, count = s.validate_candles(window, 0, observed)
        delta = abs(sample['rsi6'] - expected)
        if (anchor != sample['anchor'] or count != h.WINDOW_COUNT
                or not math.isfinite(delta) or delta > 1e-12):
            raise ValueError(f'{symbol}: hybrid RSI replay mismatch')
        deltas[symbol] = delta
    return deltas


def run_session(store, anchor, phase, report, *, symbols=SYMBOLS,
                clock=recovery.now_ms, fetch=recovery.bingx_fetch,
                connect=None, budget=None, min_seconds=MIN_SESSION_SECONDS):
    """Run real WS receiver and independent REST workers, or injected offline fakes."""
    import websocket
    if phase not in ('cold', 'warm'):
        raise ValueError('invalid phase')
    symbols = tuple(symbols)
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError('invalid symbol set')
    budget = (COLD_SECONDS if phase == 'cold' else WARM_SECONDS) if budget is None else budget
    if not 0 <= min_seconds < budget:
        raise ValueError('invalid session duration')
    connect = websocket.create_connection if connect is None else connect
    report.update(phase=phase, passed=False, symbols=list(symbols),
                  acknowledgements=[], ping=0, pong=0, late_previous=0,
                  subscription_errors=0, invalid_frames=0, unknown_frames=0,
                  receive_timeouts=0, connected=False, production_alerts=False)
    audit = FetchAudit(fetch)
    before = transport_counts()
    engine = None
    detector = HybridSignals(symbols, clock=clock)
    signal_events = []
    dropped_signal_events = 0
    ws = None
    start = time.monotonic()
    deadline = start + budget
    snapshot = None
    requested = {}
    acknowledged = set()
    topics = {symbol + '@kline_1h' for symbol in symbols}
    last_log = start
    try:
        require_hour(clock, anchor)
        engine = hybrid.HybridEngine(store, symbols, fetch=audit, clock=clock)
        ws = connect(w.URL, timeout=10)
        ws.settimeout(0.5)
        report['connected'] = True
        for symbol in symbols:
            topic = symbol + '@kline_1h'
            req_id = str(uuid.uuid4())
            requested[req_id] = topic
            ws.send(json.dumps({'id': req_id, 'reqType': 'sub', 'dataType': topic}))
        report['subscriptions'] = sorted(requested.values())
        log(f'{phase.upper()} START symbols={len(symbols)}')
        while time.monotonic() < deadline:
            require_hour(clock, anchor)
            engine.service()  # Never waits for a network recovery future.
            snapshot = engine.snapshot()
            if snapshot['quarantined']:
                raise RuntimeError('confirmed history conflict; reconciliation required')
            complete = (set(snapshot['ready']) == set(symbols)
                        and set(snapshot['fresh_rsi']) == set(symbols)
                        and all(snapshot['evaluated'][x] >= MIN_EVALUATIONS for x in symbols)
                        and acknowledged == topics and not snapshot['pending']
                        and not snapshot['errors'])
            mono = time.monotonic()
            if complete and mono - start >= min_seconds:
                break
            if mono - last_log >= 15:
                log(f'{phase.upper()} PROGRESS ready={len(snapshot["ready"])}/{len(symbols)} '
                    f'fresh_rsi={len(snapshot["fresh_rsi"])}/{len(symbols)}')
                last_log = mono
            try:
                raw = ws.recv()
                received = require_hour(clock, anchor)
            except websocket.WebSocketTimeoutException:
                report['receive_timeouts'] += 1
                continue
            if raw is None or raw == '' or raw == b'':
                raise OSError('WebSocket closed before acceptance')
            try:
                text = w.decode(raw)
                if text == 'Ping':
                    report['ping'] += 1
                    ws.send('Pong')
                    report['pong'] += 1
                    continue
                if text == 'Pong':
                    continue
                obj = json.loads(text)
                if not isinstance(obj, dict):
                    raise ValueError('invalid WebSocket object')
                if str(obj.get('code', 0)) != '0':
                    report['subscription_errors'] += 1
                    raise RuntimeError('WebSocket subscription error')
                req_id = str(obj.get('id', ''))
                if req_id in requested and not obj.get('data') and 'code' in obj:
                    acknowledged.add(requested[req_id])
                    continue
                if obj.get('dataType') not in topics:
                    report['unknown_frames'] += 1
                    continue
                event = w.candle_event(text, received, allow_previous=True)
                if event is None:
                    raise ValueError('unexpected candle payload')
                symbol, row = event
                if row['time'] != anchor:
                    report['late_previous'] += 1
                    continue
                sample = engine.observe(symbol, row, received)
                # Consume every sample in socket order, never poll snapshots
                # for zone transitions. No REST, disk, or Telegram here.
                signal_event = detector.observe(sample)
                if signal_event is not None:
                    if len(signal_events) < MAX_RECORDED_SIGNALS:
                        signal_events.append(vars(signal_event).copy())
                    else:
                        dropped_signal_events += 1
            except (ValueError, TypeError, KeyError, OverflowError, UnicodeError,
                    OSError, EOFError) as exc:
                report['invalid_frames'] += 1
                raise RuntimeError(f'invalid WebSocket frame: {exc}') from exc
        else:
            raise TimeoutError(f'{phase} coverage budget exhausted')

        require_hour(clock, anchor)
        deltas = reference_check(store, snapshot, symbols)
        report['replay_deltas'] = deltas
        report['max_replay_delta'] = max(deltas.values())
        signal_state = detector.snapshot()
        counts = signal_state['counts']
        report['checks'] = {
            'all_acknowledged': acknowledged == topics,
            'all_history_ready': set(snapshot['ready']) == set(symbols),
            'all_fresh_rsi': set(snapshot['fresh_rsi']) == set(symbols),
            'multiple_evaluations': all(snapshot['evaluated'][x] >= MIN_EVALUATIONS for x in symbols),
            'no_pending_errors': not any(snapshot[x] for x in ('pending', 'errors', 'quarantined')),
            'heartbeat_balanced': report['ping'] == report['pong'],
            'no_invalid_frames': report['invalid_frames'] == report['subscription_errors'] == 0,
            'exact_replay': len(deltas) == len(symbols) and max(deltas.values()) <= 1e-12,
            'all_samples_checked': counts['accepted'] == sum(snapshot['evaluated'].values())
                and counts['invalid'] == 0 and set(signal_state['last_seen_ms']) == set(symbols),
            'signal_counts_consistent': counts['entries'] == counts['long_entries'] + counts['short_entries']
                == sum(signal_state['entries_by_symbol'].values())
                == len(signal_events) + dropped_signal_events,
            'signal_zones_match_latest': all(signal_state['zones'][x] == s.signal(snapshot['fresh_rsi'][x]['rsi6'])
                                             for x in symbols),
            'signal_events_valid': all(e['sequence'] == i and e['symbol'] in symbols
                and e['anchor'] == anchor and e['candle_count'] == h.WINDOW_COUNT
                and e['direction'] == s.signal(e['rsi6'])
                and e['direction'] in ('LONG', 'SHORT')
                and 0 <= e['detection_delay_ms'] == e['detected_ms'] - e['observed_ms'] <= hybrid.FRESH_MS
                for i, e in enumerate(signal_events, 1)),
        }
    except Exception as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'[:500]
        if engine is not None:
            try:
                snapshot = engine.snapshot()
            except Exception:
                pass
    finally:
        # No more observations after socket close. Join workers before counting REST.
        if ws is not None:
            try:
                ws.close(timeout=1)
            except Exception as exc:
                report['close_error'] = type(exc).__name__
        if engine is not None:
            try:
                engine.close()
            except Exception as exc:
                report['engine_close_error'] = type(exc).__name__
        report['snapshot'] = snapshot
        report['signals'] = detector.snapshot()
        report['signal_events'] = signal_events
        report['signal_events_omitted'] = dropped_signal_events
        report['signal_state_scope'] = 'independent in-memory state per session'
        report['acknowledgements'] = sorted(acknowledged)
        report['logical_requests'] = audit.records()
        after = transport_counts()
        report['rest_metrics'] = {k: after[k] - before[k] for k in before}
        report['duration_seconds'] = round(time.monotonic() - start, 3)

    calls = {(r['symbol'], r['limit']): r['count'] for r in report['logical_requests']}
    expected = {(symbol, h.WINDOW_COUNT): 1 for symbol in symbols} if phase == 'cold' else {}
    if 'checks' in report:
        report['checks']['expected_logical_requests'] = calls == expected
        report['checks']['expected_recovery_modes'] = snapshot['recovery_modes'] == {
            'cold' if phase == 'cold' else 'cache': len(symbols)}
        report['checks']['warm_zero_transport'] = phase != 'warm' or not any(report['rest_metrics'].values())
        report['checks']['same_hour_at_finish'] = h.hour(clock()) == anchor
        report['passed'] = (not any(k in report for k in ('error', 'close_error', 'engine_close_error'))
                            and all(report['checks'].values()))
    report['rsi_coverage_pct'] = 100 * len((snapshot or {}).get('fresh_rsi', {})) / len(symbols)
    log(f'{phase.upper()} FINAL passed={report["passed"]} '
        f'rsi={report["rsi_coverage_pct"]:.2f}% logical_rest={sum(calls.values())}')
    counts = report['signals']['counts']
    log(f'{phase.upper()} SIGNALS accepted={counts["accepted"]} '
        f'long={counts["long_entries"]} short={counts["short_entries"]} '
        f'duplicates={counts["duplicates"]} invalid={counts["invalid"]} '
        f'max_delay_ms={report["signals"]["detection_delay_max_ms"]}')
    return report['passed']


def run(report_path=REPORT):
    report = {'version': VERSION, 'passed': False, 'production_alerts': False,
              'symbols': list(SYMBOLS), 'cold': {}, 'warm': {},
              'scope': 'same-hour 10-symbol cold and warm restart; temporary database; live signal audit'}
    try:
        now = recovery.now_ms()
        anchor = h.hour(now)
        report['anchor'] = anchor
        if now - anchor < h.CLOSE_GUARD_MS or anchor + h.HOUR - now < MIN_START_REMAINING_SECONDS * 1000:
            raise RuntimeError('start outside close guard and at least 7 minutes before next hour')
        with tempfile.TemporaryDirectory(prefix='alhakimi-hybrid-') as temp:
            path = Path(temp) / 'hybrid_history.sqlite3'
            cold = h.HistoryStore(path)
            if not run_session(cold, anchor, 'cold', report['cold']):
                raise RuntimeError('cold session failed')
            # Fresh engine, new WS connection and new store instance; same file.
            warm = h.HistoryStore(path)
            if not run_session(warm, anchor, 'warm', report['warm']):
                raise RuntimeError('warm session failed')
            report['database_bytes'] = path.stat().st_size
            report['passed'] = True
            # A quiet market is a valid pipeline test, not proof of both signals.
            counts = [report[phase]['signals']['counts'] for phase in ('cold', 'warm')]
            report['observed_live_entries'] = {
                direction: sum(c[direction.lower() + '_entries'] for c in counts)
                for direction in ('LONG', 'SHORT')}
            report['both_live_directions_observed'] = all(report['observed_live_entries'].values())
    except Exception as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'[:500]
        log(f'FAILED {report["error"]}')
    finally:
        path = Path(report_path)
        path.write_text(json.dumps(report, indent=2, sort_keys=True, allow_nan=False) + '\n', encoding='utf-8')
        log(f'FINAL passed={report["passed"]} production_alerts=False report={path}')
    return report['passed']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, default=REPORT)
    args = parser.parse_args()
    return 0 if run(args.report) else 1


if __name__ == '__main__':
    raise SystemExit(main())
