"""V1.6.1: isolated, validated storage for confirmed 1h REST closes.

No network, WebSocket, Telegram or production-state access. A trusted caller
must supply a successful BingX REST response and its actual request times.
Only closed candles are persisted; the live candle is never persisted.
"""
import hashlib
import hmac
import json
import math
import re
import sqlite3
from contextlib import contextmanager
from decimal import Decimal, InvalidOperation
from pathlib import Path

HOUR = 3_600_000
CLOSED_COUNT = 199
WINDOW_COUNT = CLOSED_COUNT + 1
CLOSE_GUARD_MS = 10_000
SCHEMA_VERSION = 1
DEFAULT_PATH = 'hybrid_history.sqlite3'
_SYMBOL = re.compile(r'[A-Z0-9][A-Z0-9._-]{0,79}-USDT\Z')


class HistoryError(ValueError):
    """Invalid, inconsistent or unusable history; fail closed."""


def _timestamp(value):
    if type(value) is int:
        result = value
    elif isinstance(value, str) and value.isascii() and value.isdigit() and len(value) <= 19:
        result = int(value)
    else:
        raise HistoryError('invalid timestamp')
    if not 0 <= result <= 9_223_372_036_854_775_807:
        raise HistoryError('timestamp out of range')
    return result


def hour(ms):
    return _timestamp(ms) // HOUR * HOUR


def _symbol(value):
    if not isinstance(value, str) or not _SYMBOL.fullmatch(value):
        raise HistoryError('invalid USDT symbol')
    return value


def _price(value):
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise HistoryError('invalid close price')
    raw = str(value)
    if len(raw) > 128 or not re.fullmatch(r'[+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?', raw):
        raise HistoryError('invalid close price')
    try:
        exact = Decimal(raw)
        numeric = float(exact)
    except (InvalidOperation, OverflowError, ValueError) as exc:
        raise HistoryError('invalid close price') from exc
    if not math.isfinite(numeric) or numeric <= 0 or exact <= 0:
        raise HistoryError('invalid close price')
    # Canonical exact decimal, without Decimal.normalize() context rounding.
    digits = exact.as_tuple().digits
    exponent = exact.as_tuple().exponent
    end = len(digits)
    while end > 1 and digits[end - 1] == 0:
        end -= 1
        exponent += 1
    return str(Decimal((0, digits[:end], exponent)))


def _window(rows, count, last_hour):
    if not isinstance(rows, (list, tuple)) or len(rows) != count:
        raise HistoryError(f'exactly {count} candles required')
    ordered = {}
    for row in rows:
        if not isinstance(row, dict) or 'time' not in row or 'close' not in row:
            raise HistoryError('invalid candle row')
        stamp = _timestamp(row['time'])
        if stamp % HOUR or stamp in ordered:
            raise HistoryError('unaligned or duplicate candle')
        ordered[stamp] = _price(row['close'])
    stamps = sorted(ordered)
    if stamps[-1] != last_hour or any(b-a != HOUR for a,b in zip(stamps, stamps[1:])):
        raise HistoryError('missing, stale or future candle')
    return [{'time': stamp, 'close': ordered[stamp]} for stamp in stamps]


def confirmed_rest_history(rows, started_ms, observed_ms):
    """Extract 199 closed rows from a complete, fresh 200-row REST response."""
    started = _timestamp(started_ms)
    observed = _timestamp(observed_ms)
    anchor = hour(observed)
    if started > observed or hour(started) != anchor:
        raise HistoryError('REST request crossed hour or clock regressed')
    if started - anchor < CLOSE_GUARD_MS:
        raise HistoryError('REST request started inside close guard')
    window = _window(rows, WINDOW_COUNT, anchor)
    return window[:-1], anchor, observed


def _payload(symbol, anchor, observed, rows):
    return json.dumps({'symbol': symbol, 'anchor': anchor, 'observed_ms': observed,
                       'rows': rows, 'source': 'bingx_rest_1h'},
                      sort_keys=True, separators=(',', ':'), allow_nan=False)


def _digest(payload):
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


class HistoryStore:
    """SQLite transactions serialize writes; invalid databases are not reset."""
    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path)
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            version = db.execute('PRAGMA user_version').fetchone()[0]
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
            if version == 0 and not tables:
                db.execute('CREATE TABLE history (symbol TEXT PRIMARY KEY, '
                           'payload TEXT NOT NULL, digest TEXT NOT NULL)')
                db.execute(f'PRAGMA user_version={SCHEMA_VERSION}')
            elif version != SCHEMA_VERSION or tables != {'history'}:
                raise HistoryError('unsupported history database schema')
            columns = [row[1] for row in db.execute('PRAGMA table_info(history)')]
            if columns != ['symbol', 'payload', 'digest']:
                raise HistoryError('invalid history database schema')
            if db.execute('PRAGMA quick_check').fetchall() != [('ok',)]:
                raise HistoryError('history database integrity check failed')

    @contextmanager
    def _connection(self):
        db = sqlite3.connect(str(self.path), timeout=10)
        try:
            db.execute('PRAGMA synchronous=FULL')
            with db:
                yield db
        finally:
            db.close()

    @staticmethod
    def _decode(symbol, record):
        payload, digest = record
        if not isinstance(payload, str) or not isinstance(digest, str) or not hmac.compare_digest(_digest(payload), digest):
            raise HistoryError('history checksum mismatch')
        try:
            obj = json.loads(payload)
            if not isinstance(obj, dict) or obj.get('symbol') != symbol or obj.get('source') != 'bingx_rest_1h':
                raise HistoryError('history identity mismatch')
            anchor = _timestamp(obj['anchor'])
            observed = _timestamp(obj['observed_ms'])
            if anchor != hour(anchor) or hour(observed) != anchor or observed-anchor < CLOSE_GUARD_MS:
                raise HistoryError('invalid history anchor')
            rows = _window(obj['rows'], CLOSED_COUNT, anchor-HOUR)
            if _payload(symbol, anchor, observed, rows) != payload:
                raise HistoryError('noncanonical history payload')
            return {'symbol': symbol, 'anchor': anchor, 'observed_ms': observed, 'rows': rows}
        except (KeyError, TypeError, json.JSONDecodeError) as exc:
            raise HistoryError('invalid history payload') from exc

    def save_rest(self, symbol, rows, started_ms, observed_ms):
        """Atomically replace one symbol from validated REST; reject rollback/conflicts."""
        symbol = _symbol(symbol)
        closed, anchor, observed = confirmed_rest_history(rows, started_ms, observed_ms)
        payload = _payload(symbol, anchor, observed, closed)
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            old = db.execute('SELECT payload,digest FROM history WHERE symbol=?', (symbol,)).fetchone()
            if old is not None:
                prior = self._decode(symbol, old)
                if anchor < prior['anchor'] or observed < prior['observed_ms']:
                    raise HistoryError('history rollback rejected')
                prev = {r['time']: r['close'] for r in prior['rows']}
                if any(r['time'] in prev and prev[r['time']] != r['close'] for r in closed):
                    raise HistoryError('confirmed history conflict; reconciliation required')
                if old[0] == payload:
                    return False
            db.execute('INSERT INTO history(symbol,payload,digest) VALUES(?,?,?) '
                       'ON CONFLICT(symbol) DO UPDATE SET payload=excluded.payload,digest=excluded.digest',
                       (symbol, payload, _digest(payload)))
        return True

    def load(self, symbol, observed_ms):
        """Return validated history and missing-hour count; stale is not ready."""
        symbol = _symbol(symbol)
        observed = _timestamp(observed_ms)
        with self._connection() as db:
            record = db.execute('SELECT payload,digest FROM history WHERE symbol=?', (symbol,)).fetchone()
        if record is None:
            return None
        snapshot = self._decode(symbol, record)
        anchor = hour(observed)
        if anchor < snapshot['anchor'] or observed < snapshot['observed_ms']:
            raise HistoryError('stored history is from the future')
        missing = (anchor-snapshot['anchor']) // HOUR
        return dict(snapshot, missing_hours=missing, ready=(missing == 0))

    def ready_rows(self, symbol, observed_ms):
        """Return exactly 199 closed candles, or refuse to supply unsafe history."""
        snapshot = self.load(symbol, observed_ms)
        if snapshot is None or not snapshot['ready']:
            raise HistoryError('missing or stale history; recovery required')
        return snapshot['rows']
