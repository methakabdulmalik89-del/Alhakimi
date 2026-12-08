"""V1.5.8.5.1: read-only full active USDT perpetual universe qualification."""
import math
import time

import scanner as s

CONTRACTS = '/openApi/swap/v2/quote/contracts'
TRADFI = '/openApi/swap/v1/quote/tradingSchedule'
KLINES = '/openApi/swap/v3/quote/klines'
HISTORY_COUNT = 200
GROUP_SIZE = 100  # tested capacity, not an exchange limit
MAX_QUALIFICATION_SECONDS = 1800
DEFERRED_RETRY_ROUNDS = 2
DEFERRED_RETRY_DELAY_SECONDS = 15
STATUSES = ('eligible', 'short_history', 'unresolved')


def discover_active():
    """Snapshot the same market universe as the existing REST scanner."""
    contracts = s.bingx(CONTRACTS)
    tradfi = s.bingx(TRADFI)
    if not isinstance(contracts, list) or not isinstance(tradfi, list):
        raise ValueError('invalid market lists')
    if not contracts:
        raise ValueError('empty contract list')
    excluded = {row['symbol'] for row in tradfi}
    active = set()
    for row in contracts:
        symbol = row['symbol']
        if not isinstance(symbol, str) or not symbol:
            raise ValueError('invalid contract symbol')
        if (str(row.get('status')) == '1'
                and row.get('currency') == 'USDT'
                and symbol.endswith('-USDT')
                and symbol not in excluded):
            active.add(symbol)
    if not active:
        raise ValueError('no active crypto USDT perpetual contracts')
    return tuple(sorted(active))


def inspect_history(rows, observed_ms):
    """Classify real continuous history; never fabricate missing rows."""
    if not isinstance(rows, list) or not rows:
        raise ValueError('empty or invalid candle response')
    candles = {}
    for row in rows:
        raw = row['time']
        if type(raw) is not int and not (
                isinstance(raw, str) and raw.isascii() and raw.isdigit()):
            raise ValueError('invalid candle timestamp')
        stamp = int(raw)
        price = str(row['close'])
        value = float(price)
        if stamp < 0 or stamp % s.HOUR or not math.isfinite(value) or value <= 0:
            raise ValueError('invalid candle timestamp or price')
        if stamp in candles and candles[stamp] != price:
            raise ValueError('conflicting duplicate candle')
        candles[stamp] = price
    anchor = s.hour(observed_ms)
    times = sorted(candles)
    if times[-1] != anchor:
        raise ValueError('current candle unavailable or future candle returned')
    times = times[-HISTORY_COUNT:]
    if any(b - a != s.HOUR for a, b in zip(times, times[1:])):
        raise ValueError('candle gaps')
    count = len(times)
    if count < HISTORY_COUNT:
        return {'status': 'short_history', 'history_count': count,
                'reference_hour': anchor}
    window = [{'time': t, 'close': candles[t]} for t in times]
    reference, _, value, count = s.validate_candles(window, 0, observed_ms)
    if reference != anchor or count != HISTORY_COUNT or not (
            math.isfinite(value) and 0 <= value <= 100):
        raise ValueError('invalid validated history or RSI6')
    return {'status': 'eligible', 'history_count': count,
            'reference_hour': reference}


def qualify_symbol(symbol):
    """Confirm short history twice; API failures are unresolved, not exclusions."""
    attempts = []
    for _ in range(2):
        started = s.now_ms()
        try:
            rows = s.bingx(KLINES, symbol=symbol, interval='1h', limit=HISTORY_COUNT)
            observed = s.now_ms()
            if s.hour(started) != s.hour(observed):
                raise ValueError('hour changed during request')
            result = inspect_history(rows, observed)
            attempts.append(result)
            if result['status'] == 'eligible':
                return dict(result, attempts=attempts)
        except (RuntimeError, OSError, ValueError, TypeError, KeyError,
                OverflowError, ZeroDivisionError) as exc:
            attempts.append({'status': 'unresolved',
                             'reason': f'{type(exc).__name__}: {exc}'[:300]})
    if len(attempts) == 2 and all(a['status'] == 'short_history' for a in attempts):
        return dict(attempts[-1], attempts=attempts)
    return {'status': 'unresolved', 'attempts': attempts}


def partition(symbols):
    """Deterministic disjoint groups, with no fixed total-symbol cap."""
    symbols = tuple(symbols)
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError('empty or duplicate eligible symbols')
    return tuple(symbols[i:i + GROUP_SIZE] for i in range(0, len(symbols), GROUP_SIZE))


def qualify_universe():
    """Return a complete auditable inventory; fail closed on uncertainty."""
    started = time.monotonic()
    report = {'version': 'V1.5.8.5.1', 'production_alerts': False,
              'required_candles': HISTORY_COUNT, 'start_ms': s.now_ms(),
              'active': [], 'eligible': [], 'short_history': [],
              'unresolved': [], 'unchecked': [], 'results': {},
              'groups': [], 'passed': False,
              'deferred_retries': {}, 'deferred_rounds': 0}
    try:
        report['active'] = list(discover_active())
        report['unchecked'] = list(report['active'])
        print(f'UNIVERSE ACTIVE={len(report["active"])}', flush=True)
        for symbol in report['active']:
            if time.monotonic() - started >= MAX_QUALIFICATION_SECONDS:
                raise RuntimeError('qualification time budget exceeded')
            result = qualify_symbol(symbol)
            if result.get('status') not in STATUSES:
                raise ValueError('invalid qualification status')
            report['results'][symbol] = result
            report[result['status']].append(symbol)
            report['unchecked'].remove(symbol)
            if result['status'] != 'eligible' or len(report['results']) % 25 == 0:
                print(f'UNIVERSE {symbol} status={result["status"]} '
                      f'checked={len(report["results"])}/{len(report["active"])}',
                      flush=True)
        # Retry only unresolved contracts after the initial market sweep.
        # Short-history exclusions already require two valid observations.
        # The same deadline applies to the initial and deferred passes.
        for round_number in range(1, DEFERRED_RETRY_ROUNDS + 1):
            pending = tuple(report['unresolved'])
            if not pending:
                break
            remaining = MAX_QUALIFICATION_SECONDS - (time.monotonic() - started)
            if remaining <= DEFERRED_RETRY_DELAY_SECONDS:
                raise RuntimeError('qualification time budget exhausted before deferred retry')
            print(f'UNIVERSE DEFERRED START round={round_number} '
                  f'pending={len(pending)}', flush=True)
            time.sleep(DEFERRED_RETRY_DELAY_SECONDS)
            report['deferred_rounds'] = round_number
            for symbol in pending:
                if time.monotonic() - started >= MAX_QUALIFICATION_SECONDS:
                    raise RuntimeError('qualification time budget exceeded during deferred retry')
                previous = report['results'][symbol]
                result = qualify_symbol(symbol)
                status = result.get('status')
                if status not in STATUSES:
                    raise ValueError('invalid deferred qualification status')
                report['deferred_retries'].setdefault(symbol, []).append({
                    'round': round_number,
                    'previous': previous,
                    'result': result,
                })
                report['results'][symbol] = result
                if status != 'unresolved':
                    report['unresolved'].remove(symbol)
                    report[status].append(symbol)
                print(f'UNIVERSE DEFERRED {symbol} round={round_number} '
                      f'status={status}', flush=True)
            print(f'UNIVERSE DEFERRED END round={round_number} '
                  f'unresolved={len(report["unresolved"])}', flush=True)

        # Keep ordering deterministic even after a deferred recovery.
        for status in STATUSES:
            report[status].sort()

        if time.monotonic() - started >= MAX_QUALIFICATION_SECONDS:
            raise RuntimeError('qualification time budget exceeded before final inventory')

        # Check for listings/delistings while the snapshot was being qualified.
        report['active_at_end'] = list(discover_active())
        if time.monotonic() - started >= MAX_QUALIFICATION_SECONDS:
            raise RuntimeError('qualification time budget exceeded after final inventory')
        report['universe_changed'] = report['active_at_end'] != report['active']
        report['added'] = sorted(set(report['active_at_end']) - set(report['active']))
        report['removed'] = sorted(set(report['active']) - set(report['active_at_end']))
        accounted = report['eligible'] + report['short_history'] + report['unresolved']
        report['accounting_ok'] = (len(accounted) == len(set(accounted))
                                   and set(accounted) == set(report['active']))
        if report['eligible']:
            report['groups'] = [list(g) for g in partition(report['eligible'])]
        report['passed'] = bool(report['eligible'] and report['accounting_ok']
                                and not report['unchecked'] and not report['unresolved']
                                and not report['universe_changed'])
    except (RuntimeError, OSError, ValueError, TypeError, KeyError, OverflowError) as exc:
        report['fatal'] = f'{type(exc).__name__}: {exc}'[:500]
    finally:
        report['end_ms'] = s.now_ms()
        report['duration_seconds'] = time.monotonic() - started
        for key in ('active', 'eligible', 'short_history', 'unresolved', 'unchecked'):
            report[key + '_count'] = len(report[key])
        print(f'UNIVERSE COMPLETE active={report["active_count"]} '
              f'eligible={report["eligible_count"]} short={report["short_history_count"]} '
              f'unresolved={report["unresolved_count"]} '
              f'unchecked={report["unchecked_count"]} passed={report["passed"]}', flush=True)
    return report
