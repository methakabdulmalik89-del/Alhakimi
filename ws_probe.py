"""V1.6.6.7.5-B: strict WebSocket candle identity and exact close parsing.
Preserves read-only pilots and their rollover gates.
WS closes are observations only; no field here proves finality.
No Telegram, orders or production state changes.
"""

import argparse
import gzip
import json
import math
import time
import uuid
from pathlib import Path
from decimal import Decimal, InvalidOperation
import candle_history as history
import scanner as s


URL = 'wss://open-api-swap.bingx.com/swap-market'

SYMBOLS = (
    'BTC-USDT',
    'ETH-USDT',
)

SYMBOLS_10 = SYMBOLS + (
    'SOL-USDT',
    'XRP-USDT',
    'BNB-USDT',
    'DOGE-USDT',
    'ADA-USDT',
    'LINK-USDT',
    'AVAX-USDT',
    'DOT-USDT',
)

TRADE = 'BTC-USDT@trade'

ROLLOVER_GRACE_MS = 5000
ROLLOVER_PRE_SECONDS = 120
ROLLOVER_POST_MIN_SECONDS = 180
ROLLOVER_POST_MAX_SECONDS = 300
FRESHNESS_SECONDS = 30

SCALE_PILOT_COUNTS = {
    '50-symbol': 50,
    '100-symbol': 100,
}

PREFLIGHT_REQUIRED_CANDLES = 200
PREFLIGHT_MAX_CANDIDATES = 160
PREFLIGHT_MAX_SECONDS = 600

ROLLOVER_START_TARGET_SECONDS = 155
ROLLOVER_START_MIN_SECONDS = 130
ROLLOVER_START_MAX_WAIT_SECONDS = 900


def log(message):
    print(
        f'{s.stamp(time.time())} WS {message}',
        flush=True,
    )


def rank_scale_candidates(count):
    """Keep the proven ten and rank additional contracts."""

    if count not in (50, 100):
        raise ValueError('unsupported scale pilot size')

    additional = count - len(SYMBOLS_10)

    contracts = s.bingx(
        '/openApi/swap/v2/quote/contracts'
    )

    tradfi = s.bingx(
        '/openApi/swap/v1/quote/tradingSchedule'
    )

    tickers = s.bingx(
        '/openApi/swap/v2/quote/ticker'
    )

    if not all(
        isinstance(x, list)
        for x in (contracts, tradfi, tickers)
    ):
        raise ValueError('invalid market lists')

    exclude = {
        r['symbol']
        for r in tradfi
    }

    active = {
        r['symbol']
        for r in contracts
        if str(r.get('status')) == '1'
        and r.get('currency') == 'USDT'
        and r['symbol'].endswith('-USDT')
        and r['symbol'] not in exclude
    }

    if not set(SYMBOLS_10) <= active:
        raise ValueError(
            'previous pilot contracts are not all active'
        )

    volumes = {}

    for row in tickers:
        symbol = row['symbol']

        if symbol not in active or symbol in SYMBOLS_10:
            continue

        try:
            volume = float(row.get('quoteVolume'))
        except (ValueError, TypeError, OverflowError):
            continue

        if math.isfinite(volume) and volume > 0:
            volumes[symbol] = volume

    candidates = sorted(
        volumes,
        key=lambda x: (-volumes[x], x),
    )

    if len(candidates) < additional:
        raise ValueError(
            f'fewer than {additional} eligible additional contracts'
        )

    return tuple(candidates)


def select_scale_symbols(count):
    """Original ranked selection retained for compatibility."""

    candidates = rank_scale_candidates(count)

    additional = count - len(SYMBOLS_10)

    return SYMBOLS_10 + candidates[:additional]


def select_symbols_50():
    return select_scale_symbols(50)


def select_symbols_100():
    return select_scale_symbols(100)


def preflight_history(symbol):
    """Validate 200 real consecutive REST candles.

    API transport errors propagate and stop selection.
    Insufficient or invalid histories are ineligible.
    """

    for attempt in range(2):

        request_ms = s.now_ms()

        rows = s.bingx(
            '/openApi/swap/v3/quote/klines',
            symbol=symbol,
            interval='1h',
            limit=PREFLIGHT_REQUIRED_CANDLES,
        )

        received_ms = s.now_ms()

        if s.hour(request_ms) != s.hour(received_ms):

            log(
                f'PREFLIGHT HOUR CHANGED '
                f'{symbol} attempt={attempt + 1}'
            )

            continue

        if not isinstance(rows, list):
            raise RuntimeError(
                f'{symbol}: invalid preflight API response'
            )

        history_count = None

        try:

            history_count = len({
                int(row['time'])
                for row in rows
            })

            if history_count != PREFLIGHT_REQUIRED_CANDLES:

                raise ValueError(
                    f'requires {PREFLIGHT_REQUIRED_CANDLES} '
                    f'candles, got {history_count}'
                )

            reference_hour, _, value, count = (
                s.validate_candles(
                    rows,
                    0,
                    received_ms,
                )
            )

            if count != PREFLIGHT_REQUIRED_CANDLES:
                raise ValueError(
                    f'incomplete validated history: {count}'
                )

            if reference_hour != s.hour(received_ms):
                raise ValueError(
                    'preflight reference hour mismatch'
                )

            if not math.isfinite(value) or not 0 <= value <= 100:
                raise ValueError(
                    'invalid preflight RSI6'
                )

            return {
                'status': 'ok',
                'history_count': count,
                'reference_hour': reference_hour,
                'observed_ms': received_ms,
            }

        except (
            ValueError,
            TypeError,
            KeyError,
            OverflowError,
            ZeroDivisionError,
        ) as exc:

            return {
                'status': 'ineligible',
                'history_count': history_count,
                'reference_hour': s.hour(received_ms),
                'observed_ms': received_ms,
                'reason': (
                    f'{type(exc).__name__}: {exc}'
                )[:300],
            }

    raise RuntimeError(
        f'{symbol}: preflight crossed hour twice'
    )


def select_qualified_symbols_100(audit):
    """Select exactly 100 contracts with validated history.

    Mandatory ten cannot be silently replaced.
    Additional ineligible contracts are replaced by
    the next eligible ranked candidates.
    """

    start_mono = time.monotonic()

    audit.update(
        required_symbols=100,
        required_candles=PREFLIGHT_REQUIRED_CANDLES,
        start_ms=s.now_ms(),
        checked=0,
        accepted_count=0,
        rejected_count=0,
        selected=[],
        rejected={},
        results={},
        passed=False,
    )

    selected = []

    try:

        candidates = rank_scale_candidates(100)

        audit['ranked_additional_candidates'] = len(
            candidates
        )

        for symbol in SYMBOLS_10 + candidates:

            if len(selected) == 100:
                break

            if audit['checked'] >= PREFLIGHT_MAX_CANDIDATES:
                raise RuntimeError(
                    'preflight candidate limit reached'
                )

            if (
                time.monotonic() - start_mono
                >= PREFLIGHT_MAX_SECONDS
            ):
                raise RuntimeError(
                    'preflight time limit reached'
                )

            audit['checked'] += 1

            result = preflight_history(symbol)

            audit['results'][symbol] = result

            if result['status'] != 'ok':

                audit['rejected'][symbol] = result
                audit['rejected_count'] += 1

                log(
                    f'PREFLIGHT REJECTED {symbol} '
                    f'candles={result.get("history_count")} '
                    f'reason={result.get("reason")}'
                )

                if symbol in SYMBOLS_10:
                    raise ValueError(
                        f'mandatory contract failed preflight: '
                        f'{symbol}'
                    )

                continue

            selected.append(symbol)

            audit['selected'] = list(selected)
            audit['accepted_count'] = len(selected)

            log(
                f'PREFLIGHT ACCEPTED {symbol} '
                f'candles={result["history_count"]} '
                f'accepted={len(selected)}/100'
            )

        if len(selected) != 100:

            raise ValueError(
                f'only {len(selected)}/100 contracts '
                f'passed history preflight'
            )

        if len(set(selected)) != 100:
            raise ValueError(
                'duplicate preflight symbols'
            )

        if tuple(selected[:10]) != SYMBOLS_10:
            raise ValueError(
                'mandatory ten not preserved'
            )

        audit['passed'] = True

        log(
            f'PREFLIGHT COMPLETE '
            f'checked={audit["checked"]} '
            f'accepted={len(selected)} '
            f'rejected={audit["rejected_count"]}'
        )

        return tuple(selected)

    except Exception as exc:

        audit['error'] = (
            f'{type(exc).__name__}: {exc}'
        )[:500]

        raise

    finally:

        audit['end_ms'] = s.now_ms()

        audit['duration_seconds'] = (
            time.monotonic() - start_mono
        )


def wait_for_rollover_start():
    """Align a 100-symbol session with the next hour.

    No unlimited waiting.
    Collection duration begins only after alignment.
    """

    started = time.monotonic()

    now = s.now_ms()

    boundary = s.hour(now) + s.HOUR

    remaining = (boundary - now) / 1000

    if remaining < ROLLOVER_START_MIN_SECONDS:

        raise RuntimeError(
            'preflight finished too close to the hour; '
            'start the next manual run earlier'
        )

    wait_needed = max(
        0,
        remaining - ROLLOVER_START_TARGET_SECONDS,
    )

    if wait_needed > ROLLOVER_START_MAX_WAIT_SECONDS:

        raise RuntimeError(
            'next rollover is outside the bounded '
            'start window; start closer to the next hour'
        )

    log(
        f'ROLLOVER ALIGNMENT START '
        f'boundary={boundary} '
        f'wait_seconds={wait_needed:.3f}'
    )

    while True:

        now = s.now_ms()

        remaining = (boundary - now) / 1000

        if (
            s.hour(now) != boundary - s.HOUR
            or remaining < ROLLOVER_START_MIN_SECONDS
        ):

            raise RuntimeError(
                'rollover start window missed'
            )

        if remaining <= ROLLOVER_START_TARGET_SECONDS:

            result = {
                'boundary_ms': boundary,
                'aligned_ms': now,
                'seconds_before_boundary': remaining,
                'wait_seconds': (
                    time.monotonic() - started
                ),
                'passed': True,
            }

            log(
                f'ROLLOVER ALIGNMENT COMPLETE '
                f'pre_seconds={remaining:.3f}'
            )

            return result

        elapsed = time.monotonic() - started

        if elapsed >= ROLLOVER_START_MAX_WAIT_SECONDS:

            raise RuntimeError(
                'rollover alignment time limit reached'
            )

        time.sleep(
            min(
                5,
                remaining
                - ROLLOVER_START_TARGET_SECONDS,
                ROLLOVER_START_MAX_WAIT_SECONDS
                - elapsed,
            )
        )


def decode(raw):

    if isinstance(raw, bytes):

        return (
            gzip.decompress(raw)
            if raw.startswith(b'\x1f\x8b')
            else raw
        ).decode('utf-8')

    if not isinstance(raw, str):
        raise ValueError('unexpected frame type')

    return raw


def _unique_json_object(pairs):
    """Reject ambiguous duplicate keys rather than choosing the last value."""
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError('duplicate JSON field')
        obj[key] = value
    return obj


def _exact_json_number(value):
    # Bound conversion of malformed or excessive numeric input.
    if len(value) > 128:
        raise ValueError('JSON decimal too long')
    try:
        return Decimal(value)
    except InvalidOperation as exc:
        raise ValueError('invalid JSON decimal') from exc


def _reject_json_constant(value):
    raise ValueError('non-finite JSON constant')


def candle_event(raw, current, *, allow_previous=False):
    """Normalize a 1h observation, never certify a closed candle.

    Preserve the exact decimal text of close prices, including unquoted JSON
    numbers, before the engine performs its existing Wilder RSI6 calculation.
    Validate identity at every supplied symbol level. The previous-hour grace
    window is diagnostic only; callers must not feed those frames to live RSI.
    Unknown fields (including possible close flags) confer no finality.
    Return the existing (symbol, {'time': ..., 'close': ...}) API unchanged.
    """
    current = history._timestamp(current)
    obj = json.loads(decode(raw), parse_float=_exact_json_number,
                     parse_constant=_reject_json_constant,
                     object_pairs_hook=_unique_json_object)
    if not isinstance(obj, dict):
        raise ValueError('expected JSON object')
    if str(obj.get('code', 0)) != '0':
        raise ValueError('subscription error')
    channel = obj.get('dataType', '')
    data = obj.get('data')
    if not isinstance(channel, str) or not channel.endswith('@kline_1h'):
        return None
    if isinstance(data, dict) and isinstance(data.get('K'), dict):
        symbol = history._symbol(data['s'])
        k = data['K']
        stamp = k['t']
    elif (isinstance(data, list) and len(data) == 1
          and isinstance(data[0], dict)):
        symbol = history._symbol(obj['s'])
        k = data[0]
        stamp = k['T']
    else:
        return None
    if (channel != symbol + '@kline_1h'
            or obj.get('s', symbol) != symbol
            or k.get('s', symbol) != symbol):
        raise ValueError('conflicting candle symbols')
    t = history._timestamp(stamp)
    # Validate exact price with the same rules as confirmed history. Keep the
    # original representation for compatibility; no binary-float round trip.
    history._price(k['c'])
    price = str(k['c'])
    current_hour = history.hour(current)
    late_previous = (allow_previous and t == current_hour - s.HOUR
                     and 0 <= current - current_hour <= ROLLOVER_GRACE_MS)
    if t != current_hour and not late_previous:
        raise ValueError('invalid current candle')
    return symbol, {'time': t, 'close': price}


def fresh_report(seconds, symbols=SYMBOLS):

    return dict(
        valid_updates=dict.fromkeys(symbols, 0),
        candle_frames=dict.fromkeys(symbols, 0),
        acknowledgements={},
        subscriptions={},
        connections=0,
        connection_errors=0,
        disconnects=0,
        frames=0,
        gzip_frames=0,
        ping=0,
        pong=0,
        trade_frames=0,
        subscription_errors=0,
        invalid_updates=0,
        unknown_frames=0,
        receive_timeouts=0,
        samples={},
        rest={},
        rsi6={},
        late_previous_updates=0,
        late_previous_by_symbol=dict.fromkeys(
            symbols,
            0,
        ),
        candle_frames_by_hour={},
        latest_candle_hours={},
        duration_target_seconds=seconds,
        production_alerts=False,
    )


def sample(report, kind, raw):
    """Keep at most three public samples per category."""

    items = report['samples'].setdefault(kind, [])

    if len(items) < 3:

        text = str(raw)[:1200]

        items.append(text)

        log(
            f'SAMPLE {kind}: '
            f'{json.dumps(text, ensure_ascii=True)}'
        )


def handle_frame(
    ws,
    raw,
    report,
    requested,
    latest,
    current,
):

    report['frames'] += 1

    if (
        isinstance(raw, bytes)
        and raw.startswith(b'\x1f\x8b')
    ):
        report['gzip_frames'] += 1

    try:
        text = decode(raw)

    except (
        OSError,
        EOFError,
        UnicodeError,
        ValueError,
    ) as exc:

        report['invalid_updates'] += 1

        sample(
            report,
            'decode_error',
            type(exc).__name__,
        )

        return

    if text == 'Ping':

        report['ping'] += 1

        ws.send('Pong')

        report['pong'] += 1

        return

    if text == 'Pong':

        sample(
            report,
            'pong_response',
            text,
        )

        return

    try:

        obj = json.loads(text)

        if not isinstance(obj, dict):
            raise ValueError('expected JSON object')

        code = str(obj.get('code', 0))
        channel = obj.get('dataType', '')
        req_id = str(obj.get('id', ''))

        if code != '0':

            report['subscription_errors'] += 1

            sample(report, 'api_error', text)

            return

        if (
            req_id in requested
            and not obj.get('data')
            and 'code' in obj
        ):

            topic = requested[req_id]

            report['acknowledgements'][topic] = True

            sample(report, 'ack', text)

            return

        if (
            channel == TRADE
            and isinstance(obj.get('data'), list)
            and obj['data']
        ):

            report['trade_frames'] += 1

            sample(report, 'trade', text)

            return

        if channel in tuple(
            symbol + '@kline_1h'
            for symbol in report['candle_frames']
        ):

            scaled = (
                report.get('pilot')
                in SCALE_PILOT_COUNTS
            )

            result = candle_event(
                text,
                current,
                allow_previous=scaled,
            )

            if result is None:
                raise ValueError(
                    'unexpected candle payload shape'
                )

            symbol, row = result

            if row['time'] != s.hour(current):

                report['late_previous_updates'] += 1

                report[
                    'late_previous_by_symbol'
                ][symbol] += 1

                sample(
                    report,
                    'late_previous',
                    text,
                )

                return

            prior = latest.get(symbol)

            if prior is not None and (
                row['time'] < prior[0]['time']
                or current < prior[1]
            ):
                raise ValueError(
                    'nonmonotonic candle observation'
                )

            report['candle_frames'][symbol] += 1

            if scaled:

                counts = report[
                    'candle_frames_by_hour'
                ].setdefault(
                    str(row['time']),
                    {},
                )

                counts[symbol] = (
                    counts.get(symbol, 0) + 1
                )

                report[
                    'latest_candle_hours'
                ][symbol] = row['time']

            latest[symbol] = (
                row,
                current,
            )

            sample(
                report,
                'candle_' + symbol,
                text,
            )

            return

        report['unknown_frames'] += 1

        sample(report, 'unknown', text)

    except (
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
    ) as exc:

        report['invalid_updates'] += 1

        sample(
            report,
            'invalid',
            f'{type(exc).__name__}: {exc}; {text}',
        )


def rollover_missing(
    report,
    symbols,
    first,
    last,
    latest,
    now,
):
    """Actual WebSocket observations only."""

    by_hour = report.get(
        'candle_frames_by_hour',
        {},
    )

    before = by_hour.get(str(first), {})
    after = by_hour.get(str(last), {})

    return {

        'previous_hour_missing': [
            x for x in symbols
            if before.get(x, 0) < 2
        ],

        'current_hour_missing': [
            x for x in symbols
            if after.get(x, 0) < 2
        ],

        'current_hour_stale': [
            x for x in symbols
            if x not in latest
            or latest[x][0]['time'] != last
            or not (
                0 <= now - latest[x][1]
                <= FRESHNESS_SECONDS * 1000
            )
        ],
    }


class CollectionWindow:
    """Bounded dynamic extension on original connection."""

    def __init__(
        self,
        seconds,
        report,
        start_wall,
        start_mono,
    ):

        self.report = report

        self.symbols = tuple(
            report['candle_frames']
        )

        self.scaled = (
            report.get('pilot')
            in SCALE_PILOT_COUNTS
        )

        self.first = s.hour(start_wall)

        self.boundary = self.first + s.HOUR

        self.boundary_mono = (
            start_mono
            + (self.boundary - start_wall) / 1000
        )

        self.deadline = start_mono + seconds

        self.extended = False

        self.min_end = (
            self.boundary_mono
            + ROLLOVER_POST_MIN_SECONDS
        )

        self.max_end = (
            self.boundary_mono
            + ROLLOVER_POST_MAX_SECONDS
        )

    def remaining(
        self,
        now_wall,
        now_mono,
        latest,
    ):

        if not self.scaled:
            return max(
                0,
                self.deadline - now_mono,
            )

        if s.hour(now_wall) > self.boundary:
            return 0

        if (
            not self.extended
            and s.hour(now_wall) == self.boundary
        ):

            self.extended = True

            self.report[
                'rollover_window_extended'
            ] = True

            log(
                'ROLLOVER WINDOW EXTENDED: '
                'min=180s max=300s after boundary'
            )

        if not self.extended:

            return max(
                0,
                self.deadline - now_mono,
            )

        missing = rollover_missing(
            self.report,
            self.symbols,
            self.first,
            self.boundary,
            latest,
            now_wall,
        )

        self.report[
            'rollover_missing'
        ] = missing

        if now_mono >= self.max_end:

            self.report[
                'rollover_stop_reason'
            ] = 'post_window_cap'

            return 0

        if (
            now_mono >= self.min_end
            and now_wall >= (
                self.boundary
                + ROLLOVER_POST_MIN_SECONDS * 1000
            )
            and not any(missing.values())
        ):

            self.report[
                'rollover_stop_reason'
            ] = 'coverage_complete'

            return 0

        return max(
            0,
            self.max_end - now_mono,
        )


def collect(seconds, report):

    import websocket

    latest = {}

    start_wall = report.get(
        'collection_start_ms'
    )

    if start_wall is None:
        start_wall = s.now_ms()

    start_mono = time.monotonic()

    window = CollectionWindow(
        seconds,
        report,
        start_wall,
        start_mono,
    )

    def remaining():

        if 'collection_end_ms' in report:
            return 0

        wall = s.now_ms()
        mono = time.monotonic()

        left = window.remaining(
            wall,
            mono,
            latest,
        )

        if not left:

            report['collection_end_ms'] = wall

            report['collection_seconds'] = (
                mono - start_mono
            )

        return left

    next_progress = start_mono + 10

    topics = [
        symbol + '@kline_1h'
        for symbol in report['candle_frames']
    ] + [TRADE]

    while (left := remaining()) > 0:

        ws = None

        try:

            ws = websocket.create_connection(
                URL,
                timeout=min(
                    10,
                    max(.1, left),
                ),
            )

            report['connections'] += 1

            log('CONNECTED ' + URL)

            requested = {}

            for topic in topics:

                req_id = str(uuid.uuid4())

                requested[req_id] = topic

                ws.send(
                    json.dumps({
                        'id': req_id,
                        'reqType': 'sub',
                        'dataType': topic,
                    })
                )

                report['subscriptions'][topic] = (
                    report['subscriptions'].get(
                        topic,
                        0,
                    ) + 1
                )

                log(
                    'SUBMITTED '
                    + topic
                    + ' id='
                    + req_id
                )

                if len(topics) in (51, 101):
                    time.sleep(0.05)

            while (left := remaining()) > 0:

                ws.settimeout(
                    min(
                        5,
                        max(.1, left),
                    )
                )

                try:
                    raw = ws.recv()

                except websocket.WebSocketTimeoutException:

                    report['receive_timeouts'] += 1

                else:

                    if raw is None or raw == '' or raw == b'':
                        raise OSError('closed stream')

                    handle_frame(
                        ws,
                        raw,
                        report,
                        requested,
                        latest,
                        s.now_ms(),
                    )

                if time.monotonic() >= next_progress:

                    log(
                        f"PROGRESS frames={report['frames']} "
                        f"candles={report['candle_frames']} "
                        f"trades={report['trade_frames']} "
                        f"ping={report['ping']} "
                        f"acks={len(report['acknowledgements'])} "
                        f"invalid={report['invalid_updates']} "
                        f"late_previous="
                        f"{report['late_previous_updates']}"
                    )

                    next_progress = (
                        time.monotonic() + 10
                    )

        except (
            OSError,
            websocket.WebSocketException,
        ) as exc:

            key = (
                'connection_errors'
                if ws is None
                else 'disconnects'
            )

            report[key] += 1

            sample(
                report,
                key,
                f'{type(exc).__name__}: {exc}',
            )

            time.sleep(
                min(
                    2,
                    remaining(),
                )
            )

        finally:

            if ws is not None:

                try:
                    ws.close(timeout=1)

                except (
                    OSError,
                    websocket.WebSocketException,
                ) as exc:

                    sample(
                        report,
                        'close_error',
                        type(exc).__name__,
                    )

    return latest


def anchored_history(
    symbol,
    row,
    observed,
):
    """Fetch the 199 closed hours preceding the WS candle."""

    anchor = row['time']

    if anchor != s.hour(observed):
        raise ValueError(
            'WS reference hour mismatch'
        )

    first = anchor - 199 * s.HOUR

    params = dict(
        symbol=symbol,
        interval='1h',
        limit=200,
    )

    def window(rows):

        if not isinstance(rows, list):
            raise ValueError(
                'invalid candle response'
            )

        return sorted(
            (
                r for r in rows
                if first <= int(r['time']) < anchor
            ),
            key=lambda r: int(r['time']),
        )

    history = window(
        s.bingx(
            '/openApi/swap/v3/quote/klines',
            **params,
            endTime=anchor - 1,
        )
    )

    recovery = False

    if len({
        int(r['time'])
        for r in history
    }) < 199:

        elapsed = max(
            0,
            (s.hour(s.now_ms()) - anchor) // s.HOUR,
        )

        limit = min(
            1440,
            200 + max(2, elapsed + 1),
        )

        recovery = True

        log(
            f'HISTORY RECOVERY {symbol} '
            f'anchor={anchor} limit={limit}'
        )

        history = window(
            s.bingx(
                '/openApi/swap/v3/quote/klines',
                symbol=symbol,
                interval='1h',
                limit=limit,
            )
        )

    return history, recovery


def validate_rest(latest, report):
    """Only actual received WS candles can pass RSI."""

    for symbol in report['valid_updates']:

        try:

            if symbol not in latest:

                rows = s.bingx(
                    '/openApi/swap/v3/quote/klines',
                    symbol=symbol,
                    interval='1h',
                    limit=200,
                )

                s.validate_candles(
                    rows,
                    0,
                    s.now_ms(),
                )

                report['rest'][symbol] = {
                    'status': 'ok',
                    'rsi_validation': 'no_ws_candle',
                }

                log(
                    f'REST OK {symbol}; '
                    'no WS candle to validate'
                )

                continue

            row, observed = latest[symbol]

            scaled = (
                report.get('pilot')
                in SCALE_PILOT_COUNTS
            )

            if scaled:

                history, recovery = anchored_history(
                    symbol,
                    row,
                    observed,
                )

            else:

                rows = s.bingx(
                    '/openApi/swap/v3/quote/klines',
                    symbol=symbol,
                    interval='1h',
                    limit=200,
                )

                history = sorted(
                    (
                        r for r in rows
                        if int(r['time']) < row['time']
                    ),
                    key=lambda r: int(r['time']),
                )[-199:]

            _, _, value, count = s.validate_candles(
                history + [row],
                0,
                observed,
            )

            if (
                report.get('pilot')
                in SCALE_PILOT_COUNTS
                and count != 200
            ):

                raise ValueError(
                    f"{report['pilot']} pilot "
                    f"requires 200 candles, got {count}"
                )

            report['rest'][symbol] = {
                'status': 'ok',
                'history_count': count,
            }

            if scaled:

                report['rest'][symbol].update(
                    reference_hour=row['time'],
                    history_recovery=recovery,
                )

            report['rsi6'][symbol] = value

            report['valid_updates'][symbol] = 1

            log(
                f'RSI VALIDATED {symbol} '
                f'RSI6={value:.6f} candles={count}'
            )

        except (
            RuntimeError,
            OSError,
            ValueError,
            TypeError,
            KeyError,
            OverflowError,
        ) as exc:

            report['rest'][symbol] = {
                'status': 'failed',
                'error': (
                    f'{type(exc).__name__}: {exc}'
                )[:300],
            }

            log(
                f'REST/RSI FAILED {symbol}: '
                f'{type(exc).__name__}: {exc}'
            )


def hour_transition_checks(report, symbols):
    """Strict current-hour streaming and REST checks."""

    start = report.get('collection_start_ms')

    end = report.get('collection_end_ms')

    valid_times = (
        type(start) is int
        and type(end) is int
        and 0 <= start <= end
    )

    first = (
        s.hour(start)
        if valid_times
        else None
    )

    last = (
        s.hour(end)
        if valid_times
        else None
    )

    expected_hours = (
        [first]
        if first == last
        else [first, last]
    ) if valid_times else []

    span_ok = (
        valid_times
        and last - first in (0, s.HOUR)
    )

    by_hour = report.get(
        'candle_frames_by_hour',
        {},
    )

    current_hours = report.get(
        'latest_candle_hours',
        {},
    )

    hour_streaming = (
        span_ok
        and set(by_hour) == {
            str(h)
            for h in expected_hours
        }
        and all(
            all(
                by_hour.get(
                    str(h),
                    {},
                ).get(x, 0) >= 2
                for x in symbols
            )
            for h in expected_hours
        )
    )

    current_coverage = (
        span_ok
        and all(
            current_hours.get(x) == last
            for x in symbols
        )
    )

    reference_coverage = (
        span_ok
        and all(
            report['rest'].get(
                x,
                {},
            ).get('reference_hour') == last
            for x in symbols
        )
    )

    consistent = (
        span_ok
        and report.get('same_hour')
        is (first == last)
    )

    report['rollover_observed'] = bool(
        span_ok and first != last
    )

    report['rollover_symbols'] = sum(
        by_hour.get(
            str(first),
            {},
        ).get(x, 0) >= 2

        and by_hour.get(
            str(last),
            {},
        ).get(x, 0) >= 2

        and current_hours.get(x) == last

        for x in symbols

    ) if report['rollover_observed'] else 0

    missing = {

        'previous_hour_missing': [
            x for x in symbols
            if by_hour.get(
                str(first),
                {},
            ).get(x, 0) < 2
        ],

        'current_hour_missing': [
            x for x in symbols
            if by_hour.get(
                str(last),
                {},
            ).get(x, 0) < 2
        ],

        'current_hour_stale': [
            x for x in symbols
            if current_hours.get(x) != last

            or not (
                0 <= report.get(
                    'last_update_age_seconds',
                    {},
                ).get(
                    x,
                    float('inf'),
                ) <= FRESHNESS_SECONDS
            )
        ],
    }

    if report['rollover_observed']:

        report['rollover_missing'] = missing

        report['rollover_pre_seconds'] = (
            last - start
        ) / 1000

        report['rollover_post_seconds'] = (
            end - last
        ) / 1000

    return {

        'hour_span_ok': bool(consistent),

        'rollover_pre_window_ok': bool(
            span_ok and (
                first == last
                or last - start
                >= ROLLOVER_PRE_SECONDS * 1000
            )
        ),

        'rollover_post_window_ok': bool(
            span_ok and (
                first == last
                or end - last
                >= ROLLOVER_POST_MIN_SECONDS * 1000
            )
        ),

        'per_hour_streaming': bool(
            hour_streaming
        ),

        'all_symbols_current_hour': bool(
            current_coverage
        ),

        'all_rsi_current_hour': bool(
            reference_coverage
        ),
    }


def scale_gate(report):
    """Strict coverage, freshness and transport gates."""

    scaled = (
        report.get('pilot')
        in SCALE_PILOT_COUNTS
    )

    symbols = (
        tuple(report['candle_frames'])
        if scaled
        else SYMBOLS_10
    )

    topics = [
        symbol + '@kline_1h'
        for symbol in symbols
    ] + [TRADE]

    checks = {

        'all_acknowledged': all(
            report['acknowledgements'].get(t) is True
            for t in topics
        ),

        'all_symbols_streaming': all(
            report['candle_frames'].get(x, 0) >= 2
            for x in symbols
        ),

        'all_symbols_fresh': all(
            0 <= report[
                'last_update_age_seconds'
            ].get(
                x,
                float('inf'),
            ) <= FRESHNESS_SECONDS
            for x in symbols
        ),

        'all_rsi_validated': all(
            report['valid_updates'].get(x) == 1
            and isinstance(
                report['rsi6'].get(x),
                (int, float),
            )
            and 0 <= report['rsi6'][x] <= 100
            for x in symbols
        ),

        'heartbeat_ok': (
            report['ping'] > 0
            and report['ping'] == report['pong']
        ),

        'trade_control_ok': (
            report['trade_frames'] > 0
        ),

        'single_connection': (
            report['connections'] == 1
        ),

        'duration_ok': (
            report.get(
                'collection_seconds',
                0,
            ) >= report['duration_target_seconds']
        ),

        'no_errors': not any(
            report.get(k)
            for k in (
                'invalid_updates',
                'subscription_errors',
                'disconnects',
                'connection_errors',
                'fatal',
            )
        ),
    }

    if not scaled:

        checks['same_hour'] = (
            report.get('same_hour') is True
        )

    if scaled:

        checks.update(
            hour_transition_checks(
                report,
                symbols,
            )
        )

        checks['expected_symbol_set'] = (
            len(symbols)
            == SCALE_PILOT_COUNTS[report['pilot']]

            and set(SYMBOLS_10) <= set(symbols)

            and set(report['valid_updates'])
            == set(symbols)
        )

        checks['full_history'] = all(
            report['rest'].get(
                x,
                {},
            ).get('history_count') == 200
            for x in symbols
        )

    if report.get('require_rollover'):

        checks['actual_rollover_required'] = (
            report.get('rollover_observed') is True
        )

        checks['full_rollover_coverage'] = (
            report.get('rollover_symbols')
            == len(symbols)
        )

        checks['aligned_boundary_matched'] = (
            report.get(
                'rollover_alignment',
                {},
            ).get('passed') is True

            and type(
                report.get('collection_end_ms')
            ) is int

            and s.hour(
                report['collection_end_ms']
            ) == report.get(
                'rollover_alignment',
                {},
            ).get('boundary_ms')
        )

        preflight = report.get('preflight', {})

        checks['preflight_passed'] = (

            preflight.get('passed') is True

            and preflight.get('accepted_count')
            == len(symbols)

            and tuple(preflight.get('selected', []))
            == symbols

            and all(
                preflight.get(
                    'results',
                    {},
                ).get(
                    x,
                    {},
                ).get('status') == 'ok'

                and preflight.get(
                    'results',
                    {},
                ).get(
                    x,
                    {},
                ).get('history_count') == 200

                for x in symbols
            )
        )

    report['scale_checks'] = checks

    return all(checks.values())


def run(
    seconds=60,
    symbols=SYMBOLS,
    *,
    preflight=None,
    alignment=None,
    require_rollover=False,
):

    symbols = tuple(symbols)

    scaled = (
        len(symbols) in (50, 100)
        and len(set(symbols)) == len(symbols)
        and symbols[:10] == SYMBOLS_10
    )

    if (
        symbols not in (SYMBOLS, SYMBOLS_10)
        and not scaled
    ):
        raise ValueError(
            'unsupported pilot symbol set'
        )

    if require_rollover and not scaled:
        raise ValueError(
            'rollover requires a scale pilot'
        )

    multi = symbols != SYMBOLS

    report = fresh_report(
        seconds,
        symbols,
    )

    latest = {}

    if preflight is not None:
        report['preflight'] = preflight

    if alignment is not None:
        report['rollover_alignment'] = alignment

    if require_rollover:
        report['require_rollover'] = True

    if multi:

        report.update(
            pilot=f'{len(symbols)}-symbol',
            last_update_age_seconds={},
            same_hour=False,
            collection_seconds=0,
            scale_checks={},
        )

    try:

        log(
            f'DIAGNOSTIC START; '
            f'symbols={len(symbols)}; '
            'WebSocket first, REST validation second'
        )

        start_wall = s.now_ms()

        start_mono = time.monotonic()

        if multi:

            report[
                'collection_start_ms'
            ] = start_wall

        if require_rollover:

            boundary = (
                alignment or {}
            ).get('boundary_ms')

            if (
                type(boundary) is not int

                or boundary != (
                    s.hour(start_wall) + s.HOUR
                )

                or boundary - start_wall
                < ROLLOVER_PRE_SECONDS * 1000
            ):

                raise RuntimeError(
                    'rollover start alignment invalid'
                )

        latest = collect(
            seconds,
            report,
        )

        if multi:

            end_wall = report.get(
                'collection_end_ms',
                s.now_ms(),
            )

            report['collection_end_ms'] = end_wall

            log(
                f'COLLECTION END '
                f'start_ms={start_wall} '
                f'end_ms={end_wall} '
                f'late_previous='
                f'{report["late_previous_updates"]}'
            )

            report['collection_seconds'] = (
                report.get('collection_seconds')
                or time.monotonic() - start_mono
            )

            report['same_hour'] = (
                s.hour(start_wall)
                == s.hour(end_wall)
            )

            report['last_update_age_seconds'] = {
                symbol: (end_wall - observed) / 1000
                for symbol, (_, observed)
                in latest.items()
            }

        report['rest_start_ms'] = s.now_ms()

        log(
            f"REST START ms="
            f"{report['rest_start_ms']}"
        )

        validate_rest(
            latest,
            report,
        )

        report['rest_end_ms'] = s.now_ms()

        log(
            f"REST END ms="
            f"{report['rest_end_ms']}"
        )

    except Exception as exc:

        report['fatal'] = (
            f'{type(exc).__name__}: {exc}'
        )[:500]

        log('FATAL ' + report['fatal'])

    finally:

        report['rest_metrics'] = (
            s.summarize_metrics()
        )

        report['passed'] = (

            scale_gate(report)

            if multi

            else bool(
                all(
                    report['valid_updates'].values()
                )
                and not any(
                    report.get(k)
                    for k in (
                        'invalid_updates',
                        'subscription_errors',
                        'disconnects',
                        'connection_errors',
                        'fatal',
                    )
                )
            )
        )

        if scaled:

            report['rollover_passed'] = bool(
                report.get('rollover_observed')
                and report['passed']
            )

            log(
                f"ROLLOVER observed="
                f"{report.get('rollover_observed')} "
                f"symbols="
                f"{report.get('rollover_symbols')}"
                f"/{len(symbols)} "
                f"passed={report['rollover_passed']}"
            )

        if multi:

            report['ws_coverage_pct'] = (
                100 * sum(
                    n > 0
                    for n in report[
                        'candle_frames'
                    ].values()
                ) / len(symbols)
            )

            report['rsi_coverage_pct'] = (
                100 * sum(
                    n == 1
                    for n in report[
                        'valid_updates'
                    ].values()
                ) / len(symbols)
            )

        Path('ws_report.json').write_text(
            json.dumps(
                report,
                indent=2,
            ),
            encoding='utf-8',
        )

        print(
            json.dumps(
                report,
                indent=2,
            ),
            flush=True,
        )

    return int(not report['passed'])


def write_selection_failure(
    count,
    exc,
    preflight=None,
    alignment=None,
):

    report = {
        'pilot': f'{count}-symbol',
        'passed': False,
        'rollover_passed': False,
        'production_alerts': False,
        'selection_error': (
            f'{type(exc).__name__}: {exc}'
        )[:500],
        'rest_metrics': s.summarize_metrics(),
    }

    if preflight is not None:
        report['preflight'] = preflight

    if alignment is not None:
        report['rollover_alignment'] = alignment

    Path('ws_report.json').write_text(
        json.dumps(
            report,
            indent=2,
        ),
        encoding='utf-8',
    )

    print(
        json.dumps(
            report,
            indent=2,
        ),
        flush=True,
    )


if __name__ == '__main__':

    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        '--symbols',
        type=int,
        choices=(2, 10, 50, 100),
        default=2,
    )

    args = parser.parse_args()

    if args.symbols == 100:

        preflight = {}

        alignment = None

        try:

            log(
                'PREFLIGHT START '
                'strict 100-symbol qualification'
            )

            symbols = select_qualified_symbols_100(
                preflight
            )

            log(
                'SELECTED ' + ','.join(symbols)
            )

            alignment = wait_for_rollover_start()

        except (
            RuntimeError,
            OSError,
            ValueError,
            TypeError,
            KeyError,
            OverflowError,
        ) as exc:

            write_selection_failure(
                100,
                exc,
                preflight=preflight,
                alignment=alignment,
            )

            raise SystemExit(1)

        raise SystemExit(
            run(
                180,
                symbols,
                preflight=preflight,
                alignment=alignment,
                require_rollover=True,
            )
        )

    if args.symbols == 50:

        try:

            symbols = select_symbols_50()

        except (
            RuntimeError,
            OSError,
            ValueError,
            TypeError,
            KeyError,
        ) as exc:

            write_selection_failure(
                50,
                exc,
            )

            raise SystemExit(1)

        log(
            'SELECTED ' + ','.join(symbols)
        )

        raise SystemExit(
            run(
                180,
                symbols,
            )
        )

    raise SystemExit(
        run(120, SYMBOLS_10)
        if args.symbols == 10
        else run()
    )
