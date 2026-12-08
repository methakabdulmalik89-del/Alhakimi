"""V1.5.8.5.2: read-only synchronized full-market WebSocket rollover audit."""
import json
import math
import threading
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

import scanner as s
import ws_probe as w
import ws_universe as u

VERSION = 'V1.5.8.5.2'
START_BEFORE = 155
MIN_PRE = 120
MIN_POST = 180
MAX_POST = 300
MAX_ALIGN_WAIT = 3600
REST_BUDGET = 1800
REPORT = Path('ws_report.json')


def log(message):
    w.log('MARKET ' + message)


def require_universe(report):
    active = report['active']
    eligible = report['eligible']
    short = report['short_history']
    groups = tuple(tuple(g) for g in report['groups'])
    results = report['results']
    if not (report.get('passed') is True and eligible
            and not report['unresolved'] and not report['unchecked']
            and len(set(active)) == len(active)
            and len(set(eligible + short)) == len(eligible + short)
            and set(active) == set(eligible + short) == set(results)
            and report.get('active_at_end') == active
            and all(results[x].get('status') == 'eligible'
                    and results[x].get('history_count') == 200 for x in eligible)
            and all(results[x].get('status') == 'short_history'
                    for x in short)
            and groups == u.partition(eligible)):
        raise ValueError('incomplete or inconsistent universe qualification')
    return groups


def align_start():
    now = s.now_ms()
    boundary = s.hour(now) + s.HOUR
    if boundary - now < START_BEFORE * 1000:
        boundary += s.HOUR
    target = boundary - START_BEFORE * 1000
    started = time.monotonic()
    log(f'ALIGNMENT target_ms={target} boundary_ms={boundary}')
    while True:
        now = s.now_ms()
        left = (target - now) / 1000
        budget = MAX_ALIGN_WAIT - (time.monotonic() - started)
        if left <= 0:
            if not MIN_PRE * 1000 <= boundary - now <= START_BEFORE * 1000:
                raise RuntimeError('missed rollover start window')
            return boundary
        if budget <= 0 or left > budget + 1:
            raise RuntimeError('rollover alignment budget exceeded')
        time.sleep(min(2, left, budget))


class Group:
    def __init__(self, number, symbols):
        self.number = number
        self.symbols = tuple(symbols)
        self.topics = tuple(x + '@kline_1h' for x in symbols) + (w.TRADE,)
        self.lock = threading.Lock()
        self.latest = {}
        self.report = w.fresh_report(MIN_POST, self.symbols)
        # Internal compatibility flag: enables the proven scaled frame parser.
        # Group size and full-market acceptance are checked independently below.
        self.report['pilot'] = '100-symbol'
        self.report['group_id'] = number
        self.report['subscribed_ms'] = None
        self.report['fatal'] = None

    def worker(self, stop, boundary):
        ws = None
        requested = {}
        try:
            import websocket
            ws = websocket.create_connection(w.URL, timeout=10)
            ws.settimeout(1)
            with self.lock:
                self.report['connections'] = 1
                self.report['connected_ms'] = s.now_ms()
            for topic in self.topics:
                if stop.is_set():
                    return
                req_id = str(uuid.uuid4())
                requested[req_id] = topic
                ws.send(json.dumps({'id': req_id, 'reqType': 'sub',
                                    'dataType': topic}))
                with self.lock:
                    self.report['subscriptions'][topic] = 1
                if stop.wait(0.05):
                    return
            with self.lock:
                self.report['subscribed_ms'] = s.now_ms()
            log(f'GROUP {self.number} SUBMITTED {len(self.symbols)} contracts')
            while not stop.is_set():
                try:
                    raw = ws.recv()
                    observed = s.now_ms()
                except websocket.WebSocketTimeoutException:
                    with self.lock:
                        self.report['receive_timeouts'] += 1
                    continue
                with self.lock:
                    if stop.is_set():
                        break
                    if raw is None or raw == '' or raw == b'':
                        raise OSError('closed stream')
                    w.handle_frame(ws, raw, self.report, requested,
                                   self.latest, observed)
        except Exception as exc:
            with self.lock:
                if not stop.is_set():
                    self.report['fatal'] = f'{type(exc).__name__}: {exc}'[:500]
                    key = 'connection_errors' if ws is None else 'disconnects'
                    self.report[key] += 1
        finally:
            if ws is not None:
                try:
                    ws.close(timeout=1)
                except Exception as exc:
                    with self.lock:
                        self.report['close_error'] = type(exc).__name__

    def checks(self, boundary, cutoff):
        r = self.report
        missing = w.rollover_missing(r, self.symbols, boundary - s.HOUR,
                                     boundary, self.latest, cutoff)
        sent = r.get('subscribed_ms')
        return {
            'subscribed_before_boundary': type(sent) is int
                and sent <= boundary - MIN_PRE * 1000,
            'all_acknowledged': all(r['acknowledgements'].get(t) is True
                                    for t in self.topics),
            'all_subscribed_once': all(r['subscriptions'].get(t) == 1
                                       for t in self.topics),
            'previous_hour_complete': not missing['previous_hour_missing'],
            'current_hour_complete': not missing['current_hour_missing'],
            'all_symbols_fresh': not missing['current_hour_stale'],
            'exact_observed_hours': set(r['candle_frames_by_hour'])
                == {str(boundary - s.HOUR), str(boundary)},
            'single_connection': r['connections'] == 1,
            'heartbeat_ok': r['ping'] > 0 and r['ping'] == r['pong'],
            'trade_control_ok': r['trade_frames'] > 0,
            'no_errors': not any(r.get(k) for k in (
                'fatal', 'invalid_updates', 'subscription_errors',
                'disconnects', 'connection_errors')),
        }, missing


def collect_all(groups, boundary, report):
    workers = [Group(i + 1, g) for i, g in enumerate(groups)]
    stop = threading.Event()
    threads = [threading.Thread(target=g.worker, args=(stop, boundary),
                                name=f'market-ws-{g.number}', daemon=True)
               for g in workers]
    started = s.now_ms()
    mono = time.monotonic()
    before = (boundary - started) / 1000
    if not MIN_PRE <= before <= START_BEFORE:
        raise RuntimeError('invalid common start window')
    min_end = mono + before + MIN_POST
    max_end = mono + before + MAX_POST
    report['collection_start_ms'] = started
    report['boundary_ms'] = boundary
    cutoff = started
    stop_reason = 'coordinator_error'
    try:
        for t in threads:
            t.start()
        while True:
            with ExitStack() as stack:
                for g in workers:
                    stack.enter_context(g.lock)
                now = s.now_ms()
                clock = time.monotonic()
                ready = [g.checks(boundary, now) for g in workers]
                fatal = any(g.report['fatal'] for g in workers)
                complete = (clock >= min_end and now >= boundary + MIN_POST * 1000
                            and all(all(c.values()) for c, _ in ready))
                cap = clock >= max_end or now >= boundary + MAX_POST * 1000
                if fatal or complete or cap:
                    cutoff = now
                    stop_reason = ('worker_error' if fatal else
                                   'coverage_complete' if complete else 'post_window_cap')
                    stop.set()
                    break
            stop.wait(0.25)
    finally:
        stop.set()
        deadline = time.monotonic() + 20
        for t in threads:
            if t.ident is not None:
                t.join(max(0, deadline - time.monotonic()))
        if any(t.is_alive() for t in threads):
            raise RuntimeError('WebSocket worker did not stop')
    report['collection_end_ms'] = cutoff
    report['rollover_stop_reason'] = stop_reason
    report['rollover_pre_seconds'] = before
    report['rollover_post_seconds'] = (cutoff - boundary) / 1000
    report['groups'] = []
    latest = {}
    for g in workers:
        checks, missing = g.checks(boundary, cutoff)
        r = g.report
        r.pop('pilot', None)
        r['symbols'] = list(g.symbols)
        r['checks'] = checks
        r['rollover_missing'] = missing
        r['passed'] = all(checks.values())
        r['last_update_age_seconds'] = {
            x: (cutoff - ms) / 1000 for x, (_, ms) in g.latest.items()}
        report['groups'].append(r)
        if set(latest) & set(g.latest):
            raise RuntimeError('duplicate observations across groups')
        latest.update(g.latest)
    expected = {x for group in groups for x in group}
    report['ws_coverage_pct'] = 100 * len(set(latest) & expected) / len(expected)
    report['rollover_symbols'] = sum(
        all(g.report['candle_frames_by_hour'].get(str(h), {}).get(x, 0) >= 2
            for h in (boundary - s.HOUR, boundary))
        and g.latest.get(x, ({}, 0))[0].get('time') == boundary
        for g in workers for x in g.symbols)
    report['rollover_observed'] = (s.hour(started) == boundary - s.HOUR
                                   and s.hour(cutoff) == boundary)
    report['ws_passed'] = bool(
        stop_reason == 'coverage_complete' and report['rollover_observed']
        and MIN_PRE <= before <= START_BEFORE
        and MIN_POST <= report['rollover_post_seconds'] <= MAX_POST + 1
        and set(latest) == expected and all(r['passed'] for r in report['groups']))
    log(f'COLLECTION END reason={stop_reason} ws_passed={report["ws_passed"]}')
    return latest


def validate_market(latest, eligible, boundary, report):
    started = time.monotonic()
    rest = report.setdefault('rest', {})
    for symbol in eligible:
        if time.monotonic() - started >= REST_BUDGET:
            raise RuntimeError('REST validation budget exceeded')
        try:
            row, observed = latest[symbol]
            if row['time'] != boundary or s.hour(observed) != boundary:
                raise ValueError('wrong WebSocket reference hour')
            history, recovery = w.anchored_history(symbol, row, observed)
            window = history + [row]
            checked = u.inspect_history(window, observed)
            if checked['status'] != 'eligible':
                raise ValueError('incomplete 200-candle history')
            anchor, _, value, count = s.validate_candles(window, 0, observed)
            if anchor != boundary or count != 200 or not (
                    math.isfinite(value) and 0 <= value <= 100):
                raise ValueError('invalid RSI6 validation')
            rest[symbol] = {'status': 'ok', 'history_count': count,
                            'reference_hour': anchor, 'rsi6': value,
                            'history_recovery': recovery}
        except (RuntimeError, OSError, ValueError, TypeError, KeyError,
                OverflowError, ZeroDivisionError) as exc:
            rest[symbol] = {'status': 'failed',
                            'error': f'{type(exc).__name__}: {exc}'[:300]}
            log(f'RSI FAILED {symbol}: {exc}')
        if len(rest) % 25 == 0:
            log(f'REST VALIDATION {len(rest)}/{len(eligible)}')
    return set(rest) == set(eligible) and all(
        r['status'] == 'ok' for r in rest.values())


def recheck_universe(universe, boundary, report):
    # A previously short contract may have become eligible at rollover.
    checked = report.setdefault('short_history_recheck', {})
    started = time.monotonic()
    for symbol in universe['short_history']:
        if time.monotonic() - started >= REST_BUDGET:
            raise RuntimeError('short-history recheck budget exceeded')
        if s.hour(s.now_ms()) != boundary:
            raise RuntimeError('short-history recheck missed target hour')
        result = u.qualify_symbol(symbol)
        checked[symbol] = result
    short_ok = all(r['status'] == 'short_history'
                   and r.get('reference_hour') == boundary
                   for r in checked.values())
    active_now = list(u.discover_active())
    report['active_at_finish'] = active_now
    report['universe_unchanged'] = active_now == universe['active']
    return short_ok and report['universe_unchanged']


def run():
    report = {'version': VERSION, 'production_alerts': False,
              'passed': False, 'rollover_passed': False,
              'ws_passed': False, 'ws_coverage_pct': 0.0,
              'rsi_coverage_pct': 0.0, 'rollover_observed': False,
              'rollover_symbols': 0, 'universe_qualified': False,
              'active_count': 0, 'eligible_count': 0,
              'short_history_count': 0, 'unresolved_count': 0,
              'unchecked_count': 0, 'group_count': 0,
              'ws_started': False, 'rest_validation_started': False,
              'stage': 'qualification', 'start_ms': s.now_ms()}
    try:
        universe = u.qualify_universe()
        report['universe'] = universe
        # Preserve actual qualification counts even if the strict gate rejects
        # this inventory. These counts do not imply WebSocket coverage.
        for key in ('active', 'eligible', 'short_history', 'unresolved', 'unchecked'):
            report[key + '_count'] = len(universe[key])
        groups = require_universe(universe)
        eligible = universe['eligible']
        report['universe_qualified'] = True
        report['group_count'] = len(groups)
        log(f'QUALIFIED {len(eligible)} contracts in {len(groups)} groups')
        report['stage'] = 'alignment'
        boundary = align_start()
        report['stage'] = 'websocket'
        report['ws_started'] = True
        latest = collect_all(groups, boundary, report)
        if not report['ws_passed']:
            raise RuntimeError('full-market WebSocket coverage gate failed')
        report['stage'] = 'rest_validation'
        report['rest_validation_started'] = True
        rest_ok = validate_market(latest, eligible, boundary, report)
        report['stage'] = 'universe_recheck'
        universe_ok = recheck_universe(universe, boundary, report)
        report['checks'] = {'universe_qualified': True,
                            'websocket_passed': report['ws_passed'],
                            'all_rsi_validated': rest_ok,
                            'universe_recheck_passed': universe_ok}
        report['passed'] = all(report['checks'].values())
        report['rollover_passed'] = report['passed']
        report['stage'] = 'complete'
    except Exception as exc:
        report['fatal'] = f'{type(exc).__name__}: {exc}'[:500]
        log('FATAL ' + report['fatal'])
    finally:
        count = report.get('eligible_count', 0)
        validated = sum(r.get('status') == 'ok' for r in report.get('rest', {}).values())
        report['rsi_validated_count'] = validated
        report['rsi_coverage_pct'] = 100 * validated / count if count else 0.0
        report['end_ms'] = s.now_ms()
        report['rest_metrics'] = s.summarize_metrics()
        REPORT.write_text(json.dumps(report, indent=2, allow_nan=False), encoding='utf-8')
        log(f'FINAL active={report["active_count"]} eligible={count} '
            f'short={report["short_history_count"]} '
            f'unresolved={report["unresolved_count"]} '
            f'unchecked={report["unchecked_count"]} '
            f'stage={report["stage"]} ws_started={report["ws_started"]} '
            f'ws={report["ws_coverage_pct"]:.2f}% '
            f'rsi={report["rsi_coverage_pct"]:.2f}% '
            f'rollover={report.get("rollover_symbols", 0)}/{count} '
            f'passed={report["passed"]}')
    return int(not report['passed'])


if __name__ == '__main__':
    raise SystemExit(run())
