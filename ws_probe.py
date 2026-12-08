"""Read-only REST + WebSocket pilot; no Telegram or production alerts."""
import gzip
import json
import math
import time
from pathlib import Path
import scanner as s

URL = 'wss://open-api-swap.bingx.com/swap-market'
SYMBOLS = ('BTC-USDT', 'ETH-USDT')


def decode(raw):
    if isinstance(raw, bytes):
        raw = gzip.decompress(raw).decode() if raw.startswith(b'\x1f\x8b') else raw.decode()
    return raw


def candle_event(raw, current):
    obj = json.loads(decode(raw))
    if obj.get('code', 0) != 0:
        raise ValueError('subscription error')
    channel = obj.get('dataType', '')
    data = obj.get('data')
    if not channel.endswith('@kline_1h') or not isinstance(data, dict) or 'K' not in data:
        return None
    symbol = data['s']
    k = data['K']
    t, price = int(k['t']), str(k['c'])
    if channel != symbol+'@kline_1h' or t != s.hour(current) or not math.isfinite(float(price)) or float(price) <= 0:
        raise ValueError('invalid current candle')
    return symbol, {'time':t, 'close':price}


def run(seconds=60):
    import websocket
    bases = {}
    for symbol in SYMBOLS:
        rows = s.bingx('/openApi/swap/v3/quote/klines', symbol=symbol, interval='1h', limit=200)
        s.validate_candles(rows, 0, s.now_ms())
        bases[symbol] = sorted(rows,key=lambda r:int(r['time']))[:-1]
    counts = dict.fromkeys(SYMBOLS, 0)
    invalid = disconnects = 0
    deadline = time.monotonic()+seconds
    while time.monotonic() < deadline:
        ws = None
        try:
            ws = websocket.create_connection(URL, timeout=10)
            for i,symbol in enumerate(SYMBOLS):
                ws.send(json.dumps({'id':str(i+1),'reqType':'sub','dataType':symbol+'@kline_1h'}))
            while time.monotonic() < deadline:
                ws.settimeout(min(5,max(.1,deadline-time.monotonic())))
                try:
                    raw = decode(ws.recv())
                except websocket.WebSocketTimeoutException:
                    continue
                if raw == 'Ping':
                    ws.send('Pong'); continue
                if not raw:
                    raise OSError('closed stream')
                try:
                    current = s.now_ms()
                    event = candle_event(raw,current)
                    if event is None: continue
                    symbol,row = event
                    if symbol not in bases: continue
                    s.validate_candles(bases[symbol]+[row],0,current)
                    counts[symbol] += 1
                except (ValueError, KeyError, TypeError):
                    invalid += 1
        except (OSError, websocket.WebSocketException):
            disconnects += 1
            time.sleep(min(2,max(0,deadline-time.monotonic())))
        finally:
            if ws is not None:
                ws.close()
    report = {'valid_updates':counts,'invalid_updates':invalid,'disconnects':disconnects,'duration_target_seconds':seconds,'production_alerts':False}
    Path('ws_report.json').write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))
    return int(not all(counts.values()) or invalid or disconnects)

if __name__ == '__main__':
    raise SystemExit(run())
