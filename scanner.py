import concurrent.futures as cf
import hashlib
import hmac
import json
import math
import os
import threading
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from monitor import ScanMonitor
from rest_rate_limiter import AdaptiveRestLimiter, PacingDeferred, retry_after_seconds

REST_INTEGRATION_VERSION = 'V1.6.6.7.4-B'
BASE = 'https://open-api.bingx.com'
HOUR = 3_600_000
TZ = timezone(timedelta(hours=3))
STATE = Path('state.json')
REST_LIMITER = AdaptiveRestLimiter()
REST_MAX_PACING_WAIT = 90.0  # per-attempt local wait budget; never bypass cooldown
CACHE = Path(os.getenv("CANDLE_CACHE", "candle_cache.json"))
CACHE_LOCK = threading.Lock()
HISTORY = {}
PRICES = {}
METRICS = {}
EDIT_SUBMIT = None
EDIT_JOBS = []

def count(name, value=1):
    with CACHE_LOCK:
        METRICS[name] = METRICS.get(name, 0) + value

def timing(name, seconds):
    with CACHE_LOCK:
        METRICS.setdefault(name, []).append(round(max(0, seconds), 6))

TG_NEXT = 0.0


def now_ms():
    return int(time.time() * 1000)


def hour(ms):
    return ms // HOUR * HOUR


def stamp(seconds, ms=True):
    d = datetime.fromtimestamp(seconds, TZ)
    return d.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3] if ms else d.strftime('%Y-%m-%d %H:%M:%S')


def rsi6(prices):
    if len(prices) < 7 or any(not math.isfinite(p) or p <= 0 for p in prices):
        raise ValueError('invalid price history')
    delta = [b - a for a, b in zip(prices, prices[1:])]
    gain = sum(max(d, 0) for d in delta[:6]) / 6
    loss = sum(max(-d, 0) for d in delta[:6]) / 6
    for d in delta[6:]:
        gain = (5 * gain + max(d, 0)) / 6
        loss = (5 * loss + max(-d, 0)) / 6
    if gain == loss == 0:
        return 50.0
    if loss == 0:
        return 100.0
    return 100 * gain / (gain + loss)


def signal(value):
    return 'LONG' if value <= 5 else 'SHORT' if value >= 98 else None


def event(level, message):
    print(f'{datetime.now(TZ).isoformat(timespec="milliseconds")} {level} {message}', flush=True)


def market_progress():
    with CACHE_LOCK:
        counters = {k: METRICS.get(k, 0) for k in (
            'rest_attempts', 'rest_retries', 'rest_rate_limits', 'bulk_hits',
            'incremental_hits', 'full_history_hits', 'bulk_fetch_failed',
            'rest_pacing_deferred_before_transport',
            'rest_pacing_deferred_after_transport')}
    state = REST_LIMITER.snapshot()
    event('INFO', 'MARKET METRICS ' + ' '.join(f'{k.upper()}={v}' for k, v in counters.items())
          + f' REST_INTERVAL={state["interval_seconds"]:.3f}'
          + f' REST_COOLDOWN={state["cooldown_remaining_seconds"]:.3f}'
          + f' REST_DEFERRED={state["deferred"]}'
          + f' REST_QUEUED={state["queued"]}'
          + f' REST_IN_FLIGHT={state["in_flight"]}'
          + f' REST_WAIT_MEAN={state["admission_wait_mean_seconds"]:.3f}')


def track_delivery(monitor, future):
    # Callback runs on completion, without exposing symbol or credentials.
    try:
        status = future.result()
    except Exception:
        status = 'delivery_failed'
    monitor.delivery_result(status)
    counters = monitor.snapshot()['delivery']
    event('INFO', 'DELIVERY ' + ' '.join(f'{k.upper()}={v}' for k, v in sorted(counters.items())))


class RestPacingDeferred(RuntimeError):
    """Admission was deferred locally, with transport history preserved.

    A zero-attempt defer keeps the V1.6.6.7.3 coordinator's existing
    compatibility prefix. A retry defer after transport has actually run
    must not refund a real failed recovery attempt. retry_in_seconds is
    a lower bound, never permission to skip the shared limiter.
    """
    def __init__(self, reason, retry_in_seconds, attempts_started, last):
        self.reason = reason
        self.retry_in_seconds = retry_in_seconds
        self.attempts_started = attempts_started
        self.last = last
        self.before_transport = attempts_started == 0
        prefix = ('REST pacing wait budget exceeded;' if self.before_transport
                  else 'REST transport retry deferred: pacing wait budget exceeded;')
        super().__init__(f'{prefix} last={last}; reason={reason}')


def rest_admission_hint():
    """Non-reserving scheduler hint; never authorizes a network request."""
    return REST_LIMITER.admission_hint()


def bingx(path, **params):
    """V1.6.6.7.4-B: all public REST attempts share one FIFO limiter.

    Keep the legacy caller API and retry budget. The optional bounded entry
    point below permits a coordinator to avoid long local admission waits.
    No REST pacing is applied to WebSocket or Telegram.
    """
    return bingx_with_budget(path, max_wait=REST_MAX_PACING_WAIT, **params)


def bingx_with_budget(path, *, max_wait, **params):
    """Same REST transport, with an explicit per-attempt admission budget.

    A local admission failure never starts transport or increments the
    transport counters. A server Retry-After always remains in force.
    This is not a whole-call timeout: network and retry time are separate.
    """
    url = BASE + path + ('?' + urlencode(params) if params else '')
    last = 'unknown'
    limiter = REST_LIMITER
    for attempt in range(3):
        wait_start = time.monotonic()
        try:
            permit = limiter.acquire(max_wait=max_wait)
        except TimeoutError as exc:
            # Only admission timeouts belong here, never urlopen timeouts.
            reason = exc.reason if isinstance(exc, PacingDeferred) else 'unknown'
            delay = exc.retry_in_seconds if isinstance(exc, PacingDeferred) else 0.0
            count('rest_pacing_deferred')
            count('rest_pacing_deferred_before_transport' if attempt == 0
                  else 'rest_pacing_deferred_after_transport')
            event('WARNING', f'BingX REST pacing deferred endpoint={path}'
                  f' reason={reason} retry_in_seconds={delay:.3f}'
                  f' attempts_started={attempt}')
            raise RestPacingDeferred(reason, delay, attempt, last) from exc
        finally:
            timing('rest_pacing_seconds', time.monotonic()-wait_start)
        outcome = 'failure'
        retry_after = None
        request_start = time.monotonic()
        try:
            count('rest_attempts')
            if attempt:
                count('rest_retries')
                event('WARNING', f'BingX RETRY {attempt+1}/3 endpoint={path}')
            req = Request(url, headers={'User-Agent': 'Alhakimi/1.4'})
            with urlopen(req, timeout=12) as response:
                # Some API limit responses use HTTP 200 rather than 429.
                headers = getattr(response, 'headers', None)
                header = headers.get('Retry-After') if headers is not None else None
                obj = json.load(response)
            if not isinstance(obj, dict):
                raise ValueError('invalid BingX response')
            code = str(obj.get('code'))
            if code == '0':
                if 'data' not in obj:
                    raise ValueError('missing BingX response data')
                outcome = 'success'
                return obj['data']
            last = 'API ' + code
            if code == '100410':
                outcome = 'rate_limit'
                retry_after = retry_after_seconds(header)
                count('rest_rate_limits')
            event('WARNING', f'BingX API code={code if code.isdecimal() else "unknown"} endpoint={path}')
            if code not in ('100410', '100500', '109500'):
                raise RuntimeError(last)
        except HTTPError as e:
            last = f'HTTP {e.code}'
            if e.code == 429:
                outcome = 'rate_limit'
                retry_after = retry_after_seconds(e.headers.get('Retry-After') if e.headers is not None else None)
                count('rest_rate_limits')
            event('WARNING', f'BingX HTTP {e.code} endpoint={path}')
            if e.code != 429 and e.code < 500:
                raise RuntimeError(last) from None
        except (OSError, ValueError) as e:
            last = type(e).__name__
            event('WARNING', f'BingX {last} endpoint={path}')
        finally:
            # Even unexpected exceptions release the permit; apply cooldown
            # before another caller can start after this completion.
            limiter.finish(permit, outcome, retry_after=retry_after)
            timing('rest_request_seconds', time.monotonic()-request_start)
        if attempt < 2 and outcome != 'rate_limit':
            time.sleep(2 ** attempt)
        # Rate limits already impose a shared cooldown; no duplicate sleep.
    raise RuntimeError(last)


def validate_candles(rows, launch_ms, current_ms):
    if not isinstance(rows, list):
        raise ValueError('invalid candle response')
    candles = {}
    for row in rows:
        t = int(row['time'])
        price = str(row['close'])
        if t in candles and candles[t] != price:
            raise ValueError('conflicting candle')
        candles[t] = price
    ordered = sorted(candles.items())
    if not ordered or ordered[-1][0] != hour(current_ms):
        raise ValueError('current candle unavailable')
    if any(t % HOUR for t, _ in ordered) or any(b[0] - a[0] != HOUR for a, b in zip(ordered, ordered[1:])):
        raise ValueError('candle gaps')
    expected = min(100, max(7, (hour(current_ms) - hour(launch_ms)) // HOUR)) if 0 < launch_ms <= current_ms else 100
    if len(ordered) < expected:
        raise ValueError(f'insufficient history: {len(ordered)}/{expected}')
    prices = [float(p) for _, p in ordered]
    value = rsi6(prices)
    return ordered[-1][0], ordered[-1][1], value, len(ordered)


def load_history():
    try:
        obj = json.loads(CACHE.read_text())
        return obj if isinstance(obj, dict) else {}
    except (OSError, ValueError):
        return {}


def save_history():
    tmp = CACHE.with_suffix('.tmp')
    tmp.write_text(json.dumps(HISTORY, separators=(',', ':')))
    tmp.replace(CACHE)


def cached_rows(symbol, current):
    entry = HISTORY.get(symbol, {})
    if not isinstance(entry, dict):
        return []
    rows = entry.get('rows', [])
    if not isinstance(rows, list) or not rows:
        return []
    try:
        times = [int(r['time']) for r in rows]
        prices = [float(r['close']) for r in rows]
        if any(t % HOUR for t in times) or any(b-a != HOUR for a,b in zip(times,times[1:])):
            return []
        if times[-1] >= hour(current) or any(not math.isfinite(p) or p <= 0 for p in prices):
            return []
        return rows[-199:]
    except (KeyError, ValueError, TypeError, OverflowError):
        return []


def from_bulk(symbol, launch, current):
    rows = cached_rows(symbol, current)
    tick = PRICES.get(symbol, {})
    if not rows or int(rows[-1]['time']) != hour(current)-HOUR:
        raise ValueError('cache not current')
    t = int(tick['time'])
    if hour(t) != hour(current) or not 0 <= current-t <= 30_000:
        raise ValueError('stale price')
    return validate_candles(rows + [{'time':hour(t), 'close':str(tick['price'])}], launch, current)


def scan_one(symbol, launch):
    try:
        candle, price, value, n = from_bulk(symbol, launch, now_ms())
        count('bulk_hits')
        return candle, price, value, n, time.time(), time.monotonic()
    except (ValueError, KeyError, TypeError, OverflowError):
        pass
    for attempt in range(2):
        current = now_ms()
        old = cached_rows(symbol, current)
        # Refresh overlap and missing hours only; a failed merge retries full history.
        missing = (hour(current)-int(old[-1]['time']))//HOUR if old else 999
        incremental = bool(old and missing <= 24 and attempt == 0)
        limit = max(3, missing+2) if incremental else 200
        rows = bingx('/openApi/swap/v3/quote/klines', symbol=symbol, interval='1h', limit=limit)
        try:
            if not isinstance(rows, list):
                raise ValueError('invalid rows')
            # Validate duplicate response entries before merging.
            fresh = {}
            for r in rows:
                t = int(r['time'])
                if t in fresh and str(fresh[t]['close']) != str(r['close']):
                    raise ValueError('conflicting fresh candle')
                fresh[t] = r
            if incremental:
                if int(old[-1]['time']) not in fresh:
                    raise ValueError('no overlapping candle')
                merged = {int(r['time']):r for r in old}
                merged.update(fresh)
            else:
                merged = fresh
            rows = [merged[t] for t in sorted(merged)][-200:]
            observed = now_ms()
            candle, price, value, n = validate_candles(rows, launch, observed)
            # A short boundary guard avoids persisting a just-closed candle too early.
            if hour(current) == candle and current-candle >= 10_000:
                closed = [{'time':int(r['time']), 'close':str(r['close'])} for r in rows if int(r['time']) < candle]
                with CACHE_LOCK:
                    HISTORY[symbol] = {'rows':closed[-199:]}
            count('incremental_hits' if incremental else 'full_history_hits')
            return candle, price, value, n, time.time(), time.monotonic()
        except (ValueError, KeyError, TypeError, OverflowError):
            if attempt == 1:
                raise
            time.sleep(1)


def telegram(method, token, payload, candle=None, detected_mono=None):
    global TG_NEXT
    for attempt in range(3):
        time.sleep(max(0, TG_NEXT - time.monotonic()))
        started = time.monotonic()
        if candle is not None and (hour(now_ms()) != candle or started - detected_mono > 60):
            raise TimeoutError('signal expired before sending')
        TG_NEXT = started + 1.1
        req = Request(f'https://api.telegram.org/bot{token}/{method}', data=json.dumps(payload).encode(), headers={'Content-Type': 'application/json'})
        try:
            with urlopen(req, timeout=15) as response:
                obj = json.load(response)
        except HTTPError as e:
            if e.code == 429:
                try:
                    retry = int(json.load(e).get('parameters', {}).get('retry_after', 2))
                except (ValueError, OSError):
                    retry = 2
                TG_NEXT = max(TG_NEXT, time.monotonic() + retry + 1)
                continue
            raise RuntimeError(f'Telegram HTTP {e.code}') from None
        except (OSError, ValueError):
            raise RuntimeError('Telegram response uncertain; no immediate retry') from None
        if not obj.get('ok'):
            raise RuntimeError('Telegram request rejected')
        return obj['result'], started, time.monotonic()
    raise RuntimeError('Telegram rate limit')


def zone_key(token, chat, symbol):
    # Opaque keys keep the public state file free of symbol names and chat IDs.
    return hmac.new(token.encode(), f'zone-v1|{chat}|{symbol}'.encode(), hashlib.sha256).hexdigest()


def load_state():
    if not STATE.exists():
        return {}
    obj = json.loads(STATE.read_text())
    if (not isinstance(obj, dict) or obj.get('version') != 2
            or not isinstance(obj.get('zones'), dict)):
        raise ValueError('incompatible zone state; do not reset without review')
    state = obj['zones']
    if any(not isinstance(k, str) or v not in ('LONG', 'SHORT') for k, v in state.items()):
        raise ValueError('invalid zone state')
    return state


def save_state(state):
    tmp = STATE.with_suffix('.tmp')
    tmp.write_text(json.dumps({'version': 2, 'zones': state}, sort_keys=True, indent=2) + '\n')
    tmp.replace(STATE)


def observe_zone(state, key, direction):
    """Called only for valid observations, by the scan-result thread.

    Persist each transition before handing a new entry to Telegram. Neutral
    observations re-arm the symbol; a direct LONG/SHORT transition also re-arms
    the previous zone. An active zone has no candle or time expiry.
    """
    previous = state.get(key)
    if direction == previous:
        return False
    if direction not in (None, 'LONG', 'SHORT'):
        raise ValueError('invalid zone')
    updated = dict(state)
    if direction is None:
        updated.pop(key, None)
    else:
        updated[key] = direction
    save_state(updated)
    state.clear()
    state.update(updated)
    return direction is not None


def message(symbol, direction, price, value, volume, candle, detected, sent='Pending confirmation', delay='Pending', alert_delay='Pending'):
    mark = '🟢' if direction == 'LONG' else '🔴'
    return (f'BingX (VIP trading coins)\n\nCoin: {symbol}\nTimeframe: 1h\nSignal: {direction} {mark}\nRSI (6): {value:.6f}\n\n'
            f'Price: {price} USDT\nSignal detected: {stamp(detected)}\nTelegram sent: {sent}\nDelay: {delay}\n\n'
            f'Volume: 24h Volume {volume}\nAlert Delay: {alert_delay}\nCandle time: {stamp(candle / 1000, False)}\n\nDeveloper: AlHakimi')


def deliver(token, chat, state, symbol, direction, price, value, volume, candle, detected, detected_mono):
    # Entry deduplication is owned exclusively by the scan-result thread.
    if hour(now_ms()) != candle:
        return 'expired'
    timing('queue_seconds', time.monotonic()-detected_mono)
    args = (symbol, direction, price, value, volume, candle, detected)
    try:
        result, started, confirmed = telegram('sendMessage', token, {'chat_id': chat, 'text': message(*args)}, candle, detected_mono)
    except TimeoutError:
        return 'expired'
    timing('detect_to_request_seconds', started-detected_mono)
    timing('detect_to_confirm_seconds', confirmed-detected_mono)
    timing('telegram_request_seconds', confirmed-started)
    def edit():
        try:
            final = message(*args, sent=stamp(result['date'], False), delay=f'{(confirmed - detected_mono)/60:.5f} minutes', alert_delay=f'{(started - detected_mono)/60:.5f} minutes')
            telegram('editMessageText', token, {'chat_id': chat, 'message_id': result['message_id'], 'text': final})
            return 'edited'
        except (RuntimeError, KeyError, OSError, ValueError, TypeError):
            return 'edit_failed'
    if EDIT_SUBMIT is not None:
        EDIT_JOBS.append(EDIT_SUBMIT(edit))
        return 'sent'
    return 'edit_failed' if edit() == 'edit_failed' else 'sent'


def summarize_metrics():
    result = {}
    for k, v in METRICS.items():
        if isinstance(v, list):
            seq = sorted(v)
            result[k] = {'count':len(seq), 'mean':round(sum(seq)/len(seq),6), 'p95':seq[math.ceil(.95*len(seq))-1], 'max':seq[-1]}
        else:
            result[k] = v
    return result


def main():
    global HISTORY, PRICES, EDIT_SUBMIT, EDIT_JOBS
    METRICS.clear()
    run_start = time.monotonic()
    EDIT_JOBS = []
    mode = os.getenv('MODE', 'audit')
    if mode not in ('audit', 'telegram_test', 'live'):
        raise ValueError('invalid MODE')
    token = os.getenv('TELEGRAM_BOT_TOKEN', '')
    chat = os.getenv('TELEGRAM_CHAT_ID', '')
    if mode != 'audit' and (not token or not chat):
        raise RuntimeError('Telegram secrets missing')
    if mode == 'telegram_test':
        telegram('sendMessage', token, {'chat_id': chat, 'text': 'Alhakimi — Telegram connection test ✅\nTEST ONLY — No trading signal.'})
        print('TELEGRAM TEST PASSED')
        return 0
    contracts = bingx('/openApi/swap/v2/quote/contracts')
    tradfi = bingx('/openApi/swap/v1/quote/tradingSchedule')
    if not isinstance(contracts, list) or not isinstance(tradfi, list):
        raise ValueError('invalid market lists')
    exclude = {r['symbol'] for r in tradfi}
    symbols = {r['symbol']: int(r.get('launchTime') or 0) for r in contracts if str(r.get('status')) == '1' and r.get('currency') == 'USDT' and r['symbol'].endswith('-USDT') and r['symbol'] not in exclude}
    if not symbols:
        raise RuntimeError('no active crypto contracts found')
    tickers = bingx('/openApi/swap/v2/quote/ticker')
    if not isinstance(tickers, list):
        raise ValueError('invalid ticker list')
    volumes = {r['symbol']: r.get('quoteVolume') for r in tickers}
    HISTORY = {k:v for k,v in load_history().items() if k in symbols}
    event('INFO', f'CACHED CONTRACTS={len(HISTORY)} TOTAL={len(symbols)}')
    PRICES = {}
    if HISTORY:
        try:
            prices = bingx('/openApi/swap/v1/ticker/price')
            if isinstance(prices, list):
                PRICES = {r['symbol']:r for r in prices}
        except (RuntimeError, ValueError, KeyError, TypeError):
            count('bulk_fetch_failed')
            event('WARNING', 'BULK PRICE FETCH FAILED; REST fallback')
    state = load_state() if mode == 'live' else {}
    stats = dict(valid=0, failed=0, short_history=0, signals=0, sent=0, duplicate=0, expired=0, edit_failed=0, delivery_failed=0, missing_volume=0, zone_entries=0, zone_exits=0)
    start = time.monotonic()
    print(f'ACTIVE CRYPTO USDT CONTRACTS: {len(symbols)}', flush=True)
    # The scan-result thread owns zone state; Telegram worker owns delivery.
    # Market result processing never waits for Telegram.
    deliveries = []
    monitor = ScanMonitor(len(symbols), mode)
    monitor.start()
    try:
        with cf.ThreadPoolExecutor(max_workers=1, thread_name_prefix='telegram') as sender, \
                cf.ThreadPoolExecutor(max_workers=8, thread_name_prefix='bingx') as pool:
            EDIT_SUBMIT = sender.submit
            # Cached symbols are processed first to avoid waiting behind cold REST work.
            ordered = sorted(symbols, key=lambda s: s not in PRICES or s not in HISTORY)
            futures = {pool.submit(scan_one, s, symbols[s]): s for s in ordered}
            for f in cf.as_completed(futures):
                s = futures[f]
                try:
                    candle, price, value, count, detected, detected_mono = f.result()
                except (RuntimeError, ValueError, KeyError, TypeError) as e:
                    stats['failed'] += 1
                    monitor.result(s, failed=True)
                    event('WARNING', f'FAILED {s}: {type(e).__name__}: {e}' if mode == 'audit' else f'SCAN FAILED: {type(e).__name__}')
                    if (stats['valid'] + stats['failed']) % 25 == 0:
                        market_progress()
                    continue
                stats['valid'] += 1
                stats['short_history'] += int(count < 100)
                direction = signal(value)
                monitor.result(s, rsi=value)
                if (stats['valid'] + stats['failed']) % 25 == 0:
                    market_progress()
                raw = volumes.get(s)
                try:
                    volume = float(raw)
                    if not math.isfinite(volume) or volume < 0:
                        raise ValueError()
                    volume = f'{volume:,.2f} USDT'
                except (TypeError, ValueError):
                    volume = 'N/A'
                    stats['missing_volume'] += 1
                if mode == 'live':
                    key = zone_key(token, chat, s)
                    previous = state.get(key)
                    entered = observe_zone(state, key, direction)
                    if previous is not None and previous != direction:
                        stats['zone_exits'] += 1
                else:
                    entered = False
                if not direction:
                    continue
                stats['signals'] += 1
                if mode == 'live':
                    if not entered:
                        stats['duplicate'] += 1
                        continue
                    stats['zone_entries'] += 1
                    deliveries.append(sender.submit(
                        deliver, token, chat, state, s, direction, price, value,
                        volume, candle, detected, detected_mono))
                    deliveries[-1].add_done_callback(lambda f: track_delivery(monitor, f))
            # Only wait for delivery after all market results have been processed.
            scan_duration = time.monotonic() - start
            print(f'MARKET SCAN COMPLETE: {scan_duration:.2f}s', flush=True)
            monitor.scan_complete()
            market_progress()
            for delivery in cf.as_completed(deliveries):
                try:
                    status = delivery.result()
                    stats[status] += 1
                except (RuntimeError, OSError, ValueError, KeyError, TypeError) as exc:
                    stats['delivery_failed'] += 1
                    print(f'DELIVERY FAILED: {type(exc).__name__}', flush=True)
            for job in EDIT_JOBS:
                edit_status = job.result()
                monitor.delivery_result(edit_status)
                if edit_status == 'edit_failed':
                    stats['edit_failed'] += 1
    finally:
        monitor.close()
        EDIT_SUBMIT = None
    if HISTORY:
        save_history()
    report = {'timestamp':time.time(), 'started_at':time.time()-(time.monotonic()-run_start), 'contracts':len(symbols), 'stats':stats, 'metrics':summarize_metrics(), 'monitor':monitor.snapshot(), 'scan_seconds':round(scan_duration,3), 'total_seconds':round(time.monotonic()-run_start,3)}
    Path('report.json').write_text(json.dumps(report, indent=2))
    print(json.dumps(report['metrics'], indent=2))
    print(json.dumps(stats, indent=2))
    print(f'Coverage: {100 * stats["valid"] / len(symbols):.2f}% | Scan duration: {scan_duration:.2f}s | Total duration: {time.monotonic() - start:.2f}s')
    return int(bool(stats['failed'] or stats['delivery_failed'] or stats['edit_failed'] or stats['expired'] or stats['missing_volume']))


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (RuntimeError, ValueError, OSError, KeyError, TypeError) as exc:
        print(f'FATAL: {type(exc).__name__} — check configuration and API availability')
        if isinstance(exc, RuntimeError) and os.getenv('MODE', 'audit') == 'audit':
            print(str(exc))
        raise SystemExit(1) from None
