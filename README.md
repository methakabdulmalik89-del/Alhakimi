# Alhakimi V1.4 — BingX RSI-6 VIP scanner

Manual GitHub deployment; no automatic schedule is enabled. No order execution.

## Fixed specification
USDT perpetual crypto contracts, 1h current candle, Wilder RSI length 6,
LONG <= 5, SHORT >= 98, Yemen UTC+3. One alert per observed zone entry, independent of candle time. LONG re-arms on RSI > 5; SHORT re-arms on RSI < 98. A direct switch between zones also triggers the new direction. The first live observation in an extreme zone counts as an entry. Only successful live observations update zone state; audit and failed reads leave it unchanged.
Telegram messages keep the V1.1 layout. Send requests and scanner run independently.

## Files and manual installation
Create a new repository named `Alhakimi`, default branch `main`.
Copy the files at their exact paths (including `.github/workflows/`). Do not commit
Telegram credentials, caches or generated reports. Add repository Actions secrets
`TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` before using Telegram modes.
The bot must have permission to post in the VIP channel. Use a dedicated test
channel first. The state mechanism commits HMAC symbol/channel keys and active zone labels
to main; push permission is required. The public state reveals opaque keys and
zone labels, not symbol names or Telegram credentials. Zone state is saved locally
before enqueueing an alert, with no time expiry. A failed/expired alert consumes
that entry until a valid exit and re-entry; this favors avoiding duplicate alerts.
The workflow pushes state after the run; a runner crash or failed push can cause
a duplicate on restart. Changing bot credentials or channel changes state keys.
Legacy V1.2 state is rejected rather than silently reset; this new repository
should not yet have a state file. This is not exactly-once delivery.

## Run in this order
1. Actions > Alhakimi Scanner > Run workflow > audit. Repeat after the first
   successful run, preferably in the same hour, to measure warm-cache benefit.
2. Run `ws_probe` (read-only BTC/ETH pilot, no Telegram alerts). It uses REST
   historical candles and current 1h WebSocket events. A pilot crossing an hour
   boundary fails validation until new REST history is available; rerun away
   from the boundary. It does not drive the production alert path.
3. Run `telegram_test` with test channel credentials.
4. Run `live` manually only after acceptance of audit results. No scheduled
   live run is configured. Messages initially show pending timing fields and
   are edited after Telegram confirms; pending send jobs can precede edits.
5. Run the separate continuity audit only after ordinary audit success. It is
   read-only, uses five sequential 5h sessions and produces a continuity report.
   It reserves the same concurrency group as live runs; do not launch another
   scanner workflow while it runs. It checks span >=24h, full coverage for each
   run, and gap between scan sessions <=900s. It measures periodic REST scan
   continuity, not uninterrupted WebSocket or actual Telegram delivery.

## Optimization and limits
- Cold load: fetch up to 200 1h candles per contract. Reuse up to 199 closed
  candles with an exact previous-hour boundary and a bulk latest trade price
  in the current hour no more than 30s old. Missing/stale price uses REST.
- On hour transitions, refresh missing candles plus overlap; invalid merge
  retries full history. Cache is non-secret market data, persisted via Actions
  cache. A cold run may be slower than V1.1: pacing is conservatively 1.05s per
  market request, based on endpoint docs. Cache speed gains depend on actual
  market data, freshness and successful restores. No claim of API parity yet.
- `report.json` records REST attempts, bulk/incremental/full hits, coverage,
  queue delay, detect-to-request/confirmation and Telegram request times (mean,
  p95, max when observed). Missing metrics mean no observations, not zero delay.
  Times measure API confirmation, not delivery to a subscriber's phone.
- Actual alert send stays single-worker with conservative rate limiting. Edits
  are queued behind already queued sends. A signal expires after 60s or a
  candle rollover, and failed/expired alerts fail the run rather than being
  silently counted as delivered. Slow requests can still cause missed alerts. An exit and re-entry between observations cannot be detected by the periodic REST scanner.
- WS pilot is isolated; full-market streaming, fallback and equivalence must
  pass live tests before it can replace production REST-based scanning.
- GitHub-hosted jobs are limited to 6 hours; the 25h audit is split into five
  jobs and can contain real runner handover gaps. No guarantee of 24/7 service.
- No paid service or trading API keys are required.

## Advanced logging and monitoring (V1.4)
- `monitor.py` provides thread-safe progress counters and a heartbeat every
  15 seconds during market scanning or pending delivery. Progress is also
  logged every 25 completed contracts and at scan completion.
- Logs include Yemen timestamps, scanned/remaining counts, successful and
  failed scans, progress, estimated remaining time and LONG/SHORT counts.
  Progress includes failed scans; coverage counts only successful scans.
- Audit mode logs individual symbols and RSI-6 readings. Live monitoring
  omits individual symbol names and RSI readings; aggregate counts remain
  visible. This repository and its Actions logs/reports are public.
- A warning is emitted after 60 seconds without scan progress, checked by
  the heartbeat. It is diagnostic only and does not restart the scanner.
- Market metrics include REST attempts, retries, rate-limit events and
  bulk/incremental/full-history hits. REST request timing is summarized in
  `report.json`, which also contains the final `monitor` snapshot.
- Delivery counters report completed send attempts and edit outcomes;
  queue and API timing metrics are available when actual samples exist.
- Monitoring does not change RSI settings, zone re-entry rules, request
  pacing or the separate Telegram worker. Python output is unbuffered
  in the scanner workflow. Logging overhead must be measured on GitHub.

## V1.3 live audit baseline
| Metric | Cold history | Hour rollover | Same-hour warm cache |
| --- | ---: | ---: | ---: |
| Contracts scanned successfully | 545 | 545 | 545 |
| Coverage | 100% | 100% | 100% |
| Failed scans | 0 | 0 | 0 |
| REST attempts | 551 | 559 | 4 |
| Market scan seconds | 632.40 | 717.53 | 0.12 |

These are V1.3 audit results, not V1.4 measurements. The third run used
545 bulk price hits; its complete GitHub job took 18 seconds. Market scan
seconds are not end-to-end monitoring latency. RSI parity with BingX,
Telegram delivery, live zone persistence and continuity remain unverified.

## Local checks
`python -m unittest -v` (42 tests, including 12 monitoring tests), `python -m compileall -q .`.
`pip install -r requirements.txt` is needed only for `python ws_probe.py`.
Unit tests use mocks. V1.4 live audit and Telegram/24h validation remain pending.

## API references
- https://github.com/BingX-API/api-ai-skills/blob/main/skills/swap-market/api-reference.md
- https://github.com/BingX-API/api-ai-skills/blob/main/skills/swap-ws-market/api-reference.md
- https://docs.github.com/en/actions/reference/limits
- https://core.telegram.org/bots/api
