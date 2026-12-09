"""V1.6.6.7.1: confirmed 1h history and isolated rollover candidates.

No network or Telegram access. Preserve the v1 REST-only database format.
WebSocket candidates are shadow data, never trusted history. A trusted caller
must supply actual REST request times and normalized exchange data. The new
candidate/verification APIs are not wired into the live engine in this step.
"""
import hashlib
import hmac
import json
import math
import re
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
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



@dataclass(frozen=True)
class CloseDifference:
    time: int
    previous: str
    received: str


class HistoryConflict(HistoryError):
    """Exact, inspectable conflict; existing confirmed history stays intact."""
    def __init__(self, symbol, differences, *, previous_anchor, received_anchor):
        self.symbol = symbol
        self.differences = tuple(differences)
        self.previous_anchor = previous_anchor
        self.received_anchor = received_anchor
        first = self.differences[0]
        super().__init__('confirmed history conflict; reconciliation required: '
                         f'{symbol} time={first.time} old={first.previous} '
                         f'new={first.received} total={len(self.differences)}')

    def as_dict(self):
        return {'symbol': self.symbol, 'previous_anchor': self.previous_anchor,
                'received_anchor': self.received_anchor,
                'differences': [vars(x).copy() for x in self.differences]}


class CandidateMismatch(HistoryError):
    """A shadow WebSocket close disagrees with REST; never promote it."""
    def __init__(self, symbol, stamp, candidate, confirmed):
        self.symbol = symbol
        self.difference = CloseDifference(stamp, candidate, confirmed)
        super().__init__(f'WS candidate mismatch: {symbol} time={stamp} '
                         f'ws={candidate} rest={confirmed}')


@dataclass(frozen=True)
class RolloverCandidate:
    """Unconfirmed 199-close window for shadow comparison only."""
    symbol: str
    anchor: int
    observed_ms: int
    base_digest: str
    rows: tuple
    source: str = 'bingx_ws_candidate_1h'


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



def close_differences(previous, received):
    """Compare exact canonical closes on shared timestamps (no tolerance)."""
    def indexed(rows):
        if not isinstance(rows, (tuple, list)):
            raise HistoryError('invalid comparison rows')
        out = {}
        for row in rows:
            if not isinstance(row, dict) or 'time' not in row or 'close' not in row:
                raise HistoryError('invalid comparison row')
            stamp = _timestamp(row['time'])
            if stamp % HOUR or stamp in out:
                raise HistoryError('unaligned or duplicate comparison candle')
            out[stamp] = _price(row['close'])
        return out
    old, new = indexed(previous), indexed(received)
    return tuple(CloseDifference(t, old[t], new[t])
                 for t in sorted(old.keys() & new.keys()) if old[t] != new[t])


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
        return self._save_closed(symbol, closed, anchor, observed)

    def _save_closed(self, symbol, closed, anchor, observed, *, expected_digest=None):
        # Private: only REST-validated callers may write confirmed data.
        payload = _payload(symbol, anchor, observed, closed)
        with self._connection() as db:
            db.execute('BEGIN IMMEDIATE')
            old = db.execute('SELECT payload,digest FROM history WHERE symbol=?', (symbol,)).fetchone()
            if expected_digest is not None and (old is None or old[1] != expected_digest):
                raise HistoryError('rollover base changed; rebuild candidate')
            if old is not None:
                prior = self._decode(symbol, old)
                if anchor < prior['anchor'] or observed < prior['observed_ms']:
                    raise HistoryError('history rollback rejected')
                differences = close_differences(prior['rows'], closed)
                if differences:
                    raise HistoryConflict(symbol, differences, previous_anchor=prior['anchor'],
                                          received_anchor=anchor)
                if old[0] == payload:
                    return False
            db.execute('INSERT INTO history(symbol,payload,digest) VALUES(?,?,?) '
                       'ON CONFLICT(symbol) DO UPDATE SET payload=excluded.payload,digest=excluded.digest',
                       (symbol, payload, _digest(payload)))
        return True

    def inspect_rest(self, symbol, rows, started_ms, observed_ms):
        """Read-only evidence for reconciliation. Does not authorize replacement."""
        symbol = _symbol(symbol)
        closed, anchor, observed = confirmed_rest_history(rows, started_ms, observed_ms)
        prior = self.load(symbol, observed)
        differences = () if prior is None else close_differences(prior['rows'], closed)
        return {'symbol': symbol, 'anchor': anchor, 'observed_ms': observed,
                'previous_anchor': None if prior is None else prior['anchor'],
                'differences': [vars(x).copy() for x in differences]}

    def prepare_rollover(self, symbol, ws_row, observed_ms):
        """Build a shadow candidate for the immediately previous hour only.

        ws_row is normalized by the trusted reader. No finality is inferred
        from its timestamp, the arrival of the next candle, or the caller.
        No write, no readiness change, no production authorization.
        """
        symbol = _symbol(symbol)
        observed = _timestamp(observed_ms)
        anchor = hour(observed)
        prior = self.load(symbol, observed)
        if prior is None or prior['missing_hours'] != 1:
            raise HistoryError('candidate requires exactly one missing closed candle')
        closed = _window([ws_row], 1, anchor-HOUR)[0]
        rows = _window(prior['rows'][1:] + [closed], CLOSED_COUNT, anchor-HOUR)
        digest = _digest(_payload(symbol, prior['anchor'], prior['observed_ms'], prior['rows']))
        return RolloverCandidate(symbol, anchor, observed, digest,
                                 tuple((r['time'], r['close']) for r in rows))

    def confirm_rollover_rest(self, candidate, rows, started_ms, observed_ms):
        """Compare a candidate to a fresh 3-row REST response and commit safely.

        Response: one previously confirmed overlap, one newly closed candle,
        and the current live candle. Never persist the live candle. A mismatch
        rejects the candidate; normal REST recovery remains available. This
        method still needs one logical REST request and is not a WS-only path.
        """
        if not isinstance(candidate, RolloverCandidate) or candidate.source != 'bingx_ws_candidate_1h':
            raise HistoryError('invalid rollover candidate')
        symbol = _symbol(candidate.symbol)
        started, observed = _timestamp(started_ms), _timestamp(observed_ms)
        anchor = hour(observed)
        if (started > observed or hour(started) != anchor or
                anchor != candidate.anchor or hour(candidate.observed_ms) != anchor or
                candidate.observed_ms > observed or started-anchor < CLOSE_GUARD_MS):
            raise HistoryError('invalid rollover REST timing')
        fresh = _window(rows, 3, anchor)
        prior = self.load(symbol, observed)
        if prior is None or prior['missing_hours'] != 1:
            raise HistoryError('rollover base missing or changed')
        digest = _digest(_payload(symbol, prior['anchor'], prior['observed_ms'], prior['rows']))
        if digest != candidate.base_digest:
            raise HistoryError('rollover base changed; rebuild candidate')
        differences = close_differences(prior['rows'], fresh[:-1])
        if differences:
            raise HistoryConflict(symbol, differences, previous_anchor=prior['anchor'],
                                  received_anchor=anchor)
        try:
            shadow = _window([{'time': t, 'close': c} for t, c in candidate.rows],
                             CLOSED_COUNT, anchor-HOUR)
        except (TypeError, ValueError) as exc:
            raise HistoryError('invalid candidate rows') from exc
        # Reconstruct independently from confirmed history and REST, never
        # persist the candidate's own values even if they look valid.
        expected = _window(prior['rows'][1:] + [fresh[-2]], CLOSED_COUNT, anchor-HOUR)
        if shadow[:-1] != expected[:-1]:
            raise HistoryError('candidate changed confirmed history')
        if shadow[-1] != expected[-1]:
            raise CandidateMismatch(symbol, anchor-HOUR, shadow[-1]['close'], expected[-1]['close'])
        return self._save_closed(symbol, expected, anchor, observed, expected_digest=digest)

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
