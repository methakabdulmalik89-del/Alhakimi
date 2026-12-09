"""V1.6.6.7.5: independent full-market recovery and rollover audit.

Qualifies a diagnostic universe, then keeps all eligible groups connected.
A validated recent checkpoint can establish historical eligibility, not current
readiness. Confirm current history only in the collection engine. WS candidates
remain untrusted until REST verification. Delayed samples are audit-only.
No Telegram, orders, production cache or production zone state. Actual signal
entries are reported separately from technical coverage; no synthetic prices.
"""
import argparse
from collections import Counter
from contextlib import ExitStack
import json
import os
import tempfile
import threading
import time
import uuid
from pathlib import Path

import candle_history as h
import history_recovery as recovery
import hybrid_engine as hybrid
from hybrid_signals import HybridSignals
import hybrid_probe as probe
import scanner as s
import ws_probe as w
import ws_universe as u

VERSION = 'V1.6.6.7.5'
REPORT = Path('hybrid_market_report.json')
QUALIFY_SECONDS = 3600
COLLECT_SECONDS = 8400
POST_SECONDS = 3000
MIN_PRE_MS = 120_000
MIN_POST_MS = 180_000
MAX_SIGNALS = 256
MAX_EVIDENCE_BYTES = 32 * 1024 * 1024
CONTINUITY_TARGET_MS = 5_000
DELAYED_BATCH = 1024
COLLECTION_REST_WAIT = 90.0


def log(message):
    probe.log('MARKET ' + message)


def qualify(store, report, *, clock=recovery.now_ms, fetch=recovery.bingx_fetch,
            discover=u.discover_active, sleep=time.sleep, reuse_stale=None):
    """Reuse only validated closed history; never resume exclusion decisions.

    The SQLite store commits each successful symbol independently. A subsequent
    run takes a new universe snapshot, revalidates every cached entry and fills
    gaps via the existing recovery component unless reuse_stale is enabled.
    In that mode, recent complete cached history is eligible for collection,
    not proof of current readiness. Short history always requires two
    fresh successful REST observations in this run. Failed/corrupt entries remain
    unresolved. The deadline is cooperative: an in-flight REST call may finish
    after it, but no new logical call is admitted then and no pass is reported.
    """
    if reuse_stale is None:
        reuse_stale = report.get('reuse_stale_for_collection', False) is True
    start = time.monotonic()
    report.update(active=[], eligible=[], short_history=[], unresolved=[],
                  unchecked=[], results={}, passed=False, budget_seconds=QUALIFY_SECONDS,
                  budget_exhausted=False, logical_rest_requests=0,
                  requested_candles=0, request_limits={}, recovery_modes={},
                  local_deferrals_before_transport=0, local_deferrals_after_transport=0,
                  deferred_history=[], reuse_stale_for_collection=bool(reuse_stale))

    def budget():
        if time.monotonic() - start >= QUALIFY_SECONDS:
            report['budget_exhausted'] = True
            raise TimeoutError('qualification budget exceeded')

    def request(symbol, limit):
        budget()
        report['logical_rest_requests'] += 1
        report['requested_candles'] += limit
        key = str(limit)
        report['request_limits'][key] = report['request_limits'].get(key, 0) + 1
        try:
            return fetch(symbol, limit)
        except s.RestPacingDeferred as exc:
            key = ('local_deferrals_before_transport' if exc.before_transport
                   else 'local_deferrals_after_transport')
            report[key] += 1
            raise

    def accounting():
        for key in ('eligible', 'short_history', 'unchecked'):
            report[key].sort()
        report['unresolved'] = sorted(set(report['active']) - set(report['eligible'])
                                      - set(report['short_history']) - set(report['unchecked']))
        for key in ('active', 'eligible', 'short_history', 'unresolved', 'unchecked'):
            report[key + '_count'] = len(report[key])
        report['checked_count'] = len(report['active']) - len(report['unchecked'])

    try:
        budget()
        active = tuple(sorted(discover()))
        if not active or len(set(active)) != len(active):
            raise ValueError('invalid active universe')
        for symbol in active:
            h._symbol(symbol)
        report.update(active=list(active), unchecked=list(active))
        budget()
        pending = list(active)
        for round_number in range(3):
            if round_number and pending:
                budget()
                sleep(15)
                budget()
            deferred = []
            for symbol in pending:
                budget()
                attempts = report['results'].setdefault(symbol, [])
                if symbol in report['unchecked']:
                    report['unchecked'].remove(symbol)
                status = 'unresolved'
                mode = None
                try:
                    now = h._timestamp(clock())
                    prior = store.load(symbol, now)
                    if (reuse_stale and prior is not None and
                            0 < prior['missing_hours'] <= recovery.MAX_INCREMENTAL_GAP):
                        # Classification only. Current readiness is still a hard
                        # gate in collect(); no stale rows reach the live detector.
                        h._window(prior['rows'], h.CLOSED_COUNT, prior['anchor']-h.HOUR)
                        status, mode = 'eligible', 'checkpoint_pending'
                        attempts.append(dict(status=status, mode=mode,
                            history_count=h.CLOSED_COUNT, reference_hour=prior['anchor'],
                            current_history_confirmed=False, observed_ms=now))
                        report['deferred_history'].append(symbol)
                        report['eligible'].append(symbol)
                        report['recovery_modes'][mode] = report['recovery_modes'].get(mode, 0)+1
                        accounting()
                        if len(report['results']) % 25 == 0 and round_number == 0:
                            log(f'QUALIFY checked={report["checked_count"]}/{len(active)} '
                                f'eligible={report["eligible_count"]} logical_rest={report["logical_rest_requests"]}')
                        continue
                    guard = h.CLOSE_GUARD_MS - (now - h.hour(now))
                    if guard > 0 and (prior is None or not prior['ready']):
                        budget()
                        sleep(guard / 1000 + .05)
                    budget()
                    if prior is not None:
                        recovered = recovery.recover_history(store, symbol, fetch=request, clock=clock)
                        observed = h._timestamp(clock())
                        if (h.hour(observed) != recovered.anchor or observed < recovered.observed_ms
                                or recovered.symbol != symbol):
                            raise h.HistoryError('unsafe qualification recovery time')
                        h._window(recovered.rows, h.CLOSED_COUNT, recovered.anchor - h.HOUR)
                        status = 'eligible'
                        mode = recovered.mode
                        result = {'status': status, 'history_count': h.WINDOW_COUNT,
                                  'confirmed_closed_count': h.CLOSED_COUNT,
                                  'reference_hour': recovered.anchor,
                                  'mode': mode, 'request_limits': list(recovered.request_limits)}
                    else:
                        started = h._timestamp(clock())
                        raw = request(symbol, h.WINDOW_COUNT)
                        observed = h._timestamp(clock())
                        if (observed < started or h.hour(started) != h.hour(observed)
                                or started - h.hour(started) < h.CLOSE_GUARD_MS):
                            raise h.HistoryError('unsafe qualification request time')
                        result = u.inspect_history(raw, observed)
                        status = result['status']
                        if status == 'eligible':
                            store.save_rest(symbol, raw, started, observed)
                            mode = 'cold'
                        elif status == 'short_history':
                            count = result['history_count']
                            if not 0 < count < h.WINDOW_COUNT:
                                raise ValueError('invalid short history count')
                            h._window(raw, count, h.hour(observed))
                        else:
                            raise ValueError('unexpected qualification status')
                    attempts.append(dict(result, observed_ms=observed))
                except Exception as exc:
                    status = 'unresolved'
                    attempts.append({'status': status, 'error': f'{type(exc).__name__}: {exc}'[:300]})
                if status == 'eligible':
                    report['eligible'].append(symbol)
                    report['recovery_modes'][mode] = report['recovery_modes'].get(mode, 0) + 1
                elif (status == 'short_history' and len(attempts) >= 2
                      and attempts[-2]['status'] == 'short_history'):
                    report['short_history'].append(symbol)
                else:
                    deferred.append(symbol)
                accounting()
                if len(report['results']) % 25 == 0 and round_number == 0:
                    log(f'QUALIFY checked={report["checked_count"]}/{len(active)} '
                        f'eligible={report["eligible_count"]} '
                        f'logical_rest={report["logical_rest_requests"]}')
                budget()
            pending = deferred
            if not pending:
                break
        budget()
        report['active_at_end'] = list(sorted(discover()))
        budget()
        accounted = report['eligible'] + report['short_history'] + report['unresolved']
        report['passed'] = (bool(report['eligible']) and not report['unresolved']
                            and not report['unchecked'] and len(accounted) == len(set(accounted))
                            and set(accounted) == set(active)
                            and report['active_at_end'] == list(active))
        return tuple(report['eligible'])
    except Exception as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'[:500]
        raise
    finally:
        accounting()
        report['duration_seconds'] = round(time.monotonic() - start, 3)
        log(f'QUALIFY FINAL active={report["active_count"]} eligible={report["eligible_count"]} '
            f'short={report["short_history_count"]} unresolved={report["unresolved_count"]} '
            f'unchecked={report["unchecked_count"]} cache={report["recovery_modes"].get("cache",0)} '
            f'logical_rest={report["logical_rest_requests"]} passed={report["passed"]}')


def collection_fetch(symbol, limit):
    """Use the same shared limiter; never bypass cooldown or transport budget."""
    return s.bingx_with_budget('/openApi/swap/v3/quote/klines',
                               max_wait=COLLECTION_REST_WAIT,
                               symbol=symbol, interval='1h', limit=limit)


class RepairJournal:
    """Per-run append-only evidence; fsync before acknowledging a repair.

    The report includes the journal so the existing artifact upload retains it.
    Local fsync is not remote persistence; abrupt runner loss can lose it.
    """
    def __init__(self, directory):
        fd, name = tempfile.mkstemp(prefix='hybrid-repair-', suffix='.jsonl', dir=directory)
        self.path = Path(name)
        os.close(fd)
        self.lock = threading.Lock()
        self.size = 0
        self.failed = False

    def __call__(self, event):
        with self.lock:
            try:
                data = (json.dumps(event, sort_keys=True, allow_nan=False,
                                   separators=(',', ':'))+'\n').encode('utf-8')
                if self.failed or self.size + len(data) > MAX_EVIDENCE_BYTES:
                    raise OSError('repair journal capacity or prior write failure')
                with self.path.open('ab') as out:
                    out.write(data)
                    out.flush()
                    os.fsync(out.fileno())
                self.size += len(data)
                return True
            except Exception:
                self.failed = True
                return False

    def records(self):
        with self.lock:
            return [json.loads(line) for line in self.path.read_text(encoding='utf-8').splitlines()]


class DelayedAudit:
    """Summarize historical replay without touching the live detector/zones."""
    def __init__(self):
        self.count = 0
        self.extremes = Counter()
        self.by_symbol = Counter()
        self.max_delay_ms = 0
        self.examples = []

    def consume(self, engine):
        for sample in engine.drain_delayed_samples(DELAYED_BATCH):
            self.count += 1
            self.by_symbol[sample.symbol] += 1
            self.max_delay_ms = max(self.max_delay_ms, sample.delay_ms)
            direction = s.signal(sample.rsi6)
            if direction:
                self.extremes[direction] += 1
                if len(self.examples) < MAX_SIGNALS:
                    self.examples.append(dict(vars(sample), direction=direction,
                                              audit_only=True))

    def report(self):
        return dict(evaluated=self.count, extreme_observations=dict(self.extremes),
                    by_symbol=dict(self.by_symbol), max_delay_ms=self.max_delay_ms,
                    extreme_examples=self.examples, production_alerts=False)


class RecoveryAudit:
    def __init__(self, fetch, clock):
        self.fetch, self.clock = fetch, clock
        self.lock = threading.Lock()
        self.calls = Counter()
        self.deferrals = Counter()
        self.failures = Counter()

    def __call__(self, symbol, limit):
        anchor = h.hour(self.clock())
        with self.lock:
            self.calls[(anchor, symbol, limit)] += 1
        try:
            return self.fetch(symbol, limit)
        except s.RestPacingDeferred as exc:
            with self.lock:
                if exc.before_transport:
                    self.deferrals[(anchor, symbol, limit)] += 1
                else:
                    self.failures[(anchor, symbol, limit)] += 1
            raise
        except Exception:
            with self.lock:
                self.failures[(anchor, symbol, limit)] += 1
            raise

    def records(self):
        with self.lock:
            return [{'anchor': a, 'symbol': x, 'limit': n, 'count': c,
                     'deferred_before_transport': self.deferrals[(a,x,n)],
                     'failed_calls': self.failures[(a,x,n)]}
                    for (a, x, n), c in sorted(self.calls.items())]


class Reader:
    """One ordered socket per disjoint group. No REST or disk on this thread."""
    def __init__(self, symbols, engine, detector, stop, *, connect, clock):
        self.symbols = tuple(symbols)
        self.engine, self.detector, self.stop = engine, detector, stop
        self.connect, self.clock = connect, clock
        self.acked = threading.Event()
        self.failed = threading.Event()
        self.error = None
        self.frames = 0
        self.ping = self.pong = self.late = self.timeouts = 0
        self.acknowledged = set()
        self.samples = Counter()
        self.first_sample_ms = {}
        self.sample_lock = threading.Lock()
        self.events = []
        self.omitted = 0

    def run(self):
        import websocket
        ws = None
        requested = {}
        topics = {x + '@kline_1h' for x in self.symbols}
        try:
            ws = self.connect(w.URL, timeout=10)
            ws.settimeout(.5)
            for symbol in self.symbols:
                if self.stop.is_set():
                    return
                topic = symbol + '@kline_1h'
                req_id = str(uuid.uuid4())
                requested[req_id] = topic
                ws.send(json.dumps({'id': req_id, 'reqType': 'sub', 'dataType': topic}))
                if self.stop.wait(.05):
                    return
            while not self.stop.is_set():
                try:
                    raw = ws.recv()
                    received = h._timestamp(self.clock())
                except websocket.WebSocketTimeoutException:
                    self.timeouts += 1
                    continue
                if self.stop.is_set():
                    break
                if raw is None or raw == '' or raw == b'':
                    raise OSError('closed socket')
                self.frames += 1
                text = w.decode(raw)
                if text == 'Ping':
                    self.ping += 1
                    ws.send('Pong')
                    self.pong += 1
                    continue
                if text == 'Pong':
                    continue
                obj = json.loads(text)
                if not isinstance(obj, dict) or str(obj.get('code', 0)) != '0':
                    raise ValueError('invalid WebSocket response or subscription error')
                req_id = str(obj.get('id', ''))
                if req_id in requested and not obj.get('data') and 'code' in obj:
                    self.acknowledged.add(requested[req_id])
                    if self.acknowledged == topics:
                        self.acked.set()
                    continue
                if obj.get('dataType') not in topics:
                    continue
                event = w.candle_event(text, received, allow_previous=True)
                if event is None:
                    raise ValueError('invalid candle payload')
                symbol, row = event
                if symbol not in self.symbols:
                    raise ValueError('unexpected symbol')
                if row['time'] != h.hour(received):
                    self.late += 1
                    continue
                sample = self.engine.observe(symbol, row, received)
                signal = self.detector.observe(sample)
                if sample is not None:
                    with self.sample_lock:
                        self.samples[(sample.anchor, symbol)] += 1
                        self.first_sample_ms.setdefault((sample.anchor, symbol), sample.observed_ms)
                if signal is not None:
                    if len(self.events) < MAX_SIGNALS:
                        self.events.append(vars(signal).copy())
                    else:
                        self.omitted += 1
        except Exception as exc:
            self.error = f'{type(exc).__name__}: {exc}'[:300]
            self.failed.set()
            self.engine.invalidate_stream(self.symbols)
        finally:
            if ws is not None:
                try:
                    ws.close(timeout=1)
                except Exception as exc:
                    self.error = self.error or f'close: {type(exc).__name__}'
                    self.failed.set()

    def covered(self, anchor):
        with self.sample_lock:
            return all(self.samples[(anchor, x)] >= 2 for x in self.symbols)

    def report(self):
        return dict(symbols=list(self.symbols), acknowledged=sorted(self.acknowledged),
                    error=self.error, frames=self.frames, ping=self.ping, pong=self.pong,
                    late_previous=self.late, receive_timeouts=self.timeouts,
                    samples=[{'anchor': a, 'symbol': x, 'count': c,
                              'first_sample_ms': self.first_sample_ms[(a, x)]}
                             for (a, x), c in sorted(self.samples.items())],
                    signal_events=self.events, signal_events_omitted=self.omitted)


def full_ready(snapshot, symbols):
    return (set(snapshot['ready']) == set(symbols)
            and set(snapshot['fresh_rsi']) == set(symbols)
            and not any(snapshot[x] for x in ('errors', 'pending', 'quarantined'))
            and all(snapshot['evaluated'][x] >= 2 for x in symbols))


def collect(store, symbols, report, *, clock=recovery.now_ms,
            fetch=collection_fetch, connect=None):
    import websocket
    connect = websocket.create_connection if connect is None else connect
    symbols = tuple(symbols)
    groups = u.partition(symbols)
    audit = RecoveryAudit(fetch, clock)
    stop = threading.Event()
    detector = HybridSignals(symbols, clock=clock)
    journal = RepairJournal(store.path.parent)
    delayed = DelayedAudit()
    engine = hybrid.HybridEngine(store, symbols, fetch=audit, clock=clock, workers=8,
                                 record_evidence=journal)
    readers = [Reader(g, engine, detector, stop, connect=connect, clock=clock) for g in groups]
    threads = [threading.Thread(target=r.run, name=f'hybrid-ws-{i}', daemon=True)
               for i, r in enumerate(readers)]
    boundary = None
    before = None
    final = None
    started = time.monotonic()
    next_log = started
    report.update(passed=False, boundary_ms=None, groups=[], checks={},
                  continuity_target_ms=CONTINUITY_TARGET_MS,
                  ws_finality_proven=False, production_ready=False)
    max_quarantined = 0
    try:
        for t in threads:
            t.start()
        while time.monotonic() - started < COLLECT_SECONDS:
            if any(r.failed.is_set() for r in readers):
                raise RuntimeError('WebSocket group failed')
            engine.service()
            snap = engine.snapshot()
            now = h._timestamp(clock())
            max_quarantined = max(max_quarantined, len(snap['quarantined']))
            delayed.consume(engine)
            # Quarantine is per symbol. Keep healthy symbols running; the
            # full_ready gate still refuses any unresolved conflict.
            ready = full_ready(snap, symbols) and all(r.acked.is_set() for r in readers)
            if (boundary is None and ready and snap['anchor'] == h.hour(now)
                    and all(r.covered(snap['anchor']) for r in readers)):
                candidate = snap['anchor'] + h.HOUR
                if candidate - now >= MIN_PRE_MS:
                    boundary = candidate
                    before = snap
                    report['boundary_ms'] = boundary
                    report['before'] = before
                    log(f'ROLLOVER TARGET boundary={boundary}')
            if boundary is not None:
                if now >= boundary + POST_SECONDS * 1000:
                    raise TimeoutError('post-rollover recovery budget exceeded')
                if (now >= boundary + MIN_POST_MS and snap['anchor'] == boundary and ready
                        and all(r.covered(boundary) for r in readers)):
                    final = snap
                    break
            if time.monotonic() >= next_log:
                log(f'PROGRESS ready={len(snap["ready"])}/{len(symbols)} '
                    f'fresh_rsi={len(snap["fresh_rsi"])}/{len(symbols)} boundary={boundary} '
                    f'quarantined={len(snap["quarantined"])} delayed={delayed.count}')
                next_log = time.monotonic() + 30
            stop.wait(.25)
        else:
            raise TimeoutError('collection budget exceeded')
    except Exception as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'[:500]
    finally:
        stop.set()
        for t in threads:
            if t.ident is not None:
                t.join(15)
        if any(t.is_alive() for t in threads):
            # Do not claim a coherent final state while a reader is alive.
            raise RuntimeError('reader shutdown timeout')
        try:
            # Readers are stopped. Flush bounded audit batches before closing.
            while engine.snapshot()['delayed_pending']:
                delayed.consume(engine)
            final = engine.snapshot()
        finally:
            engine.close()
        report['groups'] = [r.report() for r in readers]
        report['signals'] = detector.snapshot()
        report['final'] = final
        report['recovery_requests'] = audit.records()
        report['delayed_audit'] = delayed.report()
        report['max_quarantined'] = max(max_quarantined, len(final['quarantined']))
        report['duration_seconds'] = round(time.monotonic()-started, 3)
        try:
            report['repair_evidence'] = journal.records()
        except (OSError, ValueError) as exc:
            journal.failed = True
            report['repair_evidence_error'] = str(exc)[:300]
        report['repair_journal_ok'] = not journal.failed
        # Keep the durable local journal until workflow artifact upload.
        report['repair_journal_file'] = journal.path.name
    if final is None:
        return False
    counts = report['signals']['counts']
    samples = Counter()
    for r in readers:
        samples.update(r.samples)
    after_calls = Counter()
    for row in report['recovery_requests']:
        if row['anchor'] == boundary:
            after_calls[(row['symbol'], row['limit'])] += row['count'] - row['deferred_before_transport']
    report['post_rollover_requests'] = sum(after_calls.values())
    first = {x: r.first_sample_ms[(boundary, x)] - boundary
             for r in readers for x in r.symbols if (boundary, x) in r.first_sample_ms}
    report['post_rollover_first_sample_ms'] = first
    report['post_rollover_last_symbol_ready_ms'] = max(first.values(), default=None)
    report['rsi_coverage_pct'] = 100 * len(final['fresh_rsi']) / len(symbols)
    report['rollover_symbols'] = (sum(samples[(boundary-h.HOUR, x)] >= 2
                                     and samples[(boundary, x)] >= 2 for x in symbols)
                                  if boundary is not None else 0)
    report['continuity_target_met'] = (len(first) == len(symbols) and
                                      max(first.values(), default=0) <= CONTINUITY_TARGET_MS)
    report['rollover_within_target_count'] = sum(v <= CONTINUITY_TARGET_MS for v in first.values())
    report['post_rollover_first_sample_missing'] = sorted(set(symbols)-set(first))
    report['buffer_loss_count'] = sum(final['buffer_dropped'].values()) + sum(final['delayed_dropped'].values())
    report['exact_incremental_requests'] = after_calls == Counter({(x,3):1 for x in symbols})
    report['observed_live_entries'] = {d: counts[d.lower()+'_entries'] for d in ('LONG','SHORT')}
    report['both_live_directions_observed'] = all(report['observed_live_entries'].values())
    if report.get('error') or before is None or boundary is None:
        return False
    try:
        replay = probe.reference_check(store, final, symbols)
        report['max_replay_delta'] = max(replay.values())
    except Exception as exc:
        report['error'] = f'RSI replay: {type(exc).__name__}: {exc}'[:500]
        return False
    report['checks'] = dict(
        pre_and_post_full=full_ready(before, symbols) and full_ready(final, symbols)
            and before['anchor'] == boundary-h.HOUR and final['anchor'] == boundary,
        all_rollover=report['rollover_symbols'] == len(symbols),
        all_acknowledged=all(r.acked.is_set() for r in readers),
        no_socket_errors=not any(r.failed.is_set() for r in readers),
        heartbeats_balanced=all(r.ping > 0 and r.ping == r.pong for r in readers),
        # Normal path is one three-row fetch. Allow bounded documented repair
        # and fallback instead of requiring an impossible exact count after a
        # genuine conflict. Keep the exact count as a separate report metric.
        bounded_post_requests=(all(n in (3, h.WINDOW_COUNT) for _, n in after_calls)
            and all(1 <= sum(c for (y, _), c in after_calls.items() if y == x) <= 12
                    for x in symbols)
            and all(y in symbols for y, _ in after_calls)
            and (report['exact_incremental_requests'] or bool(final['conflicts'])
                 or any(row['failed_calls'] for row in report['recovery_requests']
                        if row['anchor'] == boundary)
                 or final['recovery_modes'].get('full_fallback',0) > 0)),
        repair_journal_ok=report['repair_journal_ok'],
        no_buffer_loss=report['buffer_loss_count'] == 0 and not final['buffer_pending'],
        delayed_accounted=(delayed.count == sum(final['delayed_evaluated'].values())
                           and not any(final['delayed_errors'].values())
                           and final['delayed_pending'] == 0),
        all_samples_checked=counts['accepted'] == sum(final['evaluated'].values()) == sum(samples.values())
            and counts['invalid'] == 0,
        final_zones_match=all(report['signals']['zones'][x] == s.signal(final['fresh_rsi'][x]['rsi6'])
                              for x in symbols),
        signal_counts_consistent=counts['entries'] == counts['long_entries']+counts['short_entries']
            == sum(len(r.events)+r.omitted for r in readers),
        exact_replay=len(replay) == len(symbols) and max(replay.values()) <= 1e-12)
    report['passed'] = all(report['checks'].values())
    log(f'COLLECT FINAL passed={report["passed"]} rollover={report["rollover_symbols"]}/{len(symbols)} '
        f'rsi={report["rsi_coverage_pct"]:.2f}% post_rest={report["post_rollover_requests"]}')
    return report['passed']


def run(report_path=REPORT, *, history_db=None):
    if history_db is not None and Path(report_path).resolve() == Path(history_db).resolve():
        raise ValueError('report must not overwrite diagnostic history')
    report = {'version': VERSION, 'passed': False, 'production_alerts': False,
              'production_ready': False,
              'qualification': {'reuse_stale_for_collection': True}, 'collection': {}, 'stage': 'qualification'}
    started = time.monotonic()
    before = probe.transport_counts()
    try:
        with ExitStack() as stack:
            if history_db is None:
                folder = stack.enter_context(tempfile.TemporaryDirectory(prefix='alhakimi-market-'))
                db_path = Path(folder) / 'hybrid_market_history.sqlite3'
            else:
                db_path = Path(history_db)
                if db_path.name != 'hybrid_market_history.sqlite3' or db_path.is_symlink():
                    raise ValueError('use a separate diagnostic hybrid_market_history.sqlite3 file')
                db_path.parent.mkdir(parents=True, exist_ok=True)
            if Path(report_path).resolve() == db_path.resolve():
                raise ValueError('report must not overwrite diagnostic history')
            report['history_checkpoint'] = {'persistent': history_db is not None,
                                            'existed_at_start': db_path.exists()}
            store = h.HistoryStore(db_path)
            eligible = qualify(store, report['qualification'])
            if not report['qualification']['passed']:
                raise RuntimeError('incomplete universe qualification')
            report['stage'] = 'collection'
            if not collect(store, eligible, report['collection']):
                raise RuntimeError('full-market hybrid coverage failed')
            report['stage'] = 'universe_recheck'
            short = report['qualification']['short_history']
            report['short_recheck'] = {x: u.qualify_symbol(x) for x in short}
            report['active_at_finish'] = list(u.discover_active())
            if (report['active_at_finish'] != report['qualification']['active']
                    or any(r['status'] != 'short_history' for r in report['short_recheck'].values())):
                raise RuntimeError('universe or short-history eligibility changed; repeat audit')
            report['passed'] = True
            report['stage'] = 'complete'
            report['continuity_target_met'] = report['collection']['continuity_target_met']
            report['production_ready'] = False
            report['both_live_directions_observed'] = report['collection']['both_live_directions_observed']
    except Exception as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'[:500]
    finally:
        after = probe.transport_counts()
        report['rest_metrics'] = {k: after[k]-before[k] for k in before}
        report['duration_seconds'] = round(time.monotonic()-started,3)
        Path(report_path).write_text(json.dumps(report, indent=2, sort_keys=True, allow_nan=False)+'\n', encoding='utf-8')
        log(f'FINAL passed={report["passed"]} stage={report["stage"]} production_alerts=False')
    return report['passed']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--report', type=Path, default=REPORT)
    parser.add_argument('--history-db', type=Path, default=None,
                        help='Optional trusted, audit-only hybrid_market_history.sqlite3 checkpoint')
    args = parser.parse_args()
    return 0 if run(args.report, history_db=args.history_db) else 1


if __name__ == '__main__':
    raise SystemExit(main())
