# Strategy Change Log

## 2026-07-08 13:25:33 +03:00

Initial strategy log file. Old entries must be preserved; future strategy changes should be appended as new dated sections.

Current live/paper strategy summary:

- Core idea: compare MEXC futures price against Binance futures price and trade the lag/inefficiency on MEXC while zero fee is available.
- Working symbols: `GRAM`, `ASTER`, `TAO`, `BCH`.
- Priority order: `GRAM`, `ASTER`, `TAO`, `BCH`.
- Direction:
  - Open `LONG` on MEXC when Binance executable price is sufficiently above MEXC executable price.
  - Open `SHORT` on MEXC when MEXC executable price is sufficiently above Binance executable price.
- Entry uses executable prices:
  - `LONG`: compare Binance `bid` against MEXC `ask`.
  - `SHORT`: compare MEXC `bid` against Binance `ask`.
- Entry thresholds:
  - `GRAM`: `0.03%`
  - `ASTER`: `0.03%`
  - `TAO`: `0.08%`
  - `BCH`: `0.10%`
- `GRAM` tick-size handling:
  - MEXC tick: `0.0001`
  - Binance tick: `0.001`
  - For signal comparison and convergence checks, `GRAM` prices are normalized to the common tick `0.001`.
  - Example: MEXC `1.7345` and Binance `1.735` are treated as the same comparable price level.
  - Actual MEXC order execution still uses the precise MEXC bid/ask.
- Convergence exit:
  - Close when absolute normalized deviation is below `0.02%`.
  - The live bot also checks executable exit and avoids closing convergence exits that are below the configured minimum PnL threshold.
- Position timeouts:
  - `TAO`: `35s`
  - `GRAM`: `15s`
  - `BCH`: `60s`
  - `ASTER`: `75s`
- Risk/session controls:
  - Leverage target: `50x`
  - Base margin: `50%` of equity, capped by settings.
  - Fee kill-switch: stop live trading if any non-zero MEXC fee is detected.
  - Session order limit: `12000`
  - Hourly order limit: `360`
  - Per-symbol signal cooldown: `20s`

## 2026-07-08 13:33:24 +03:00

Convergence exit adjusted after observing an active `GRAM` position where MEXC and Binance prices had already matched on the shared `0.001` comparison tick.

Change:

- `REAL_MIN_CONVERGENCE_PNL_PCT` changed from `0.0` to `-0.02`.
- The bot may now close a convergence exit even if executable exit PnL is slightly negative, down to `-0.02%`.
- Reason: with different bid/ask and tick sizes, a position can be converged on the normalized Binance/MEXC price grid while still showing a tiny executable loss. Holding such a position after tick-equal convergence is not aligned with the strategy.
- Larger adverse moves are still handled by `gram-soft`, `soft-stop`, and `fast-stop`.

## 2026-07-08 13:50:28 +03:00

Convergence changed from generic ticker/mid comparison to side-aware executable orderbook comparison.

Reason:

- For an active `SHORT`, the relevant MEXC exit price is MEXC `ask`, because the bot buys back to close.
- For an active `LONG`, the relevant MEXC exit price is MEXC `bid`, because the bot sells to close.
- Screenshots showed `GRAM` prices visually converged on the shared `0.001` tick while MEXC bid/ask were lower than Binance bid/ask. For a `SHORT`, this means the MEXC overpricing edge is gone or reversed, so the bot should not wait for generic last/mid equality.

New convergence price rules:

- `LONG`: convergence is ready when normalized `MEXC bid` is within `0.02%` of, or above, normalized `Binance bid`.
- `SHORT`: convergence is ready when normalized `MEXC ask` is within `0.02%` of, or below, normalized `Binance ask`.
- `GRAM` still uses the shared comparison tick `0.001`.
- The executable PnL guard still allows convergence only if PnL is not worse than `-0.02%`.

## 2026-07-08 15:41:24 +03:00

Manual ban queue clearing added.

Change:

- Added a manual control to clear temporary strategy bans without resetting accounts or deleting trade history.
- Live real trading can clear `real` auto-bans.
- Paper2 can clear optimizer auto-bans.
- Paper3 can clear stop-cooldowns.
- This does not change entry thresholds, convergence logic, open positions, balances, or historical trades.
- Purpose: allow manual operator review and recovery when a symbol/side ban is no longer useful, while preserving the underlying automatic risk controls.

## 2026-07-08 15:47:45 +03:00

Manual ban clearing now suppresses immediate re-ban for the same reason.

Reason:

- Clearing the live ban queue alone was not enough, because the optimizer immediately recalculated bans from the same recent trade history.
- Example: `GRAM:LONG` with `recent pnl -1.09` could be cleared and then recreated again on the next cache/trading cycle.

Change:

- When a live or Paper2 ban is manually cleared, the bot remembers the cleared `symbol:side` and exact ban reason for the standard ban window.
- During that window, the same `symbol:side` will not be auto-banned again for the exact same reason.
- A different reason can still create a new ban.
- Paper3 cooldown clearing remains a direct cooldown reset, because Paper3 cooldowns are event-based and are not recalculated from historical stats every cycle.

## 2026-07-08 15:55:24 +03:00

Binance bid/ask fallback added for live entry and convergence.

Reason:

- Live logs showed `SKIP GRAM: Binance bid/ask unavailable`.
- Binance REST `bookTicker` confirms `GRAMUSDT` has active bid/ask, so the issue is a temporary empty/stale websocket book cache rather than a wrong symbol.

Change:

- The bot still prefers Binance websocket `bookTicker` for speed.
- If websocket bid/ask is missing, live trading now falls back to Binance REST `/fapi/v1/ticker/bookTicker`.
- The fallback updates the same Binance book cache used by entry and convergence checks.
- Entry and convergence formulas are unchanged; only the data source fallback changed.

## 2026-07-08 16:02:00 +03:00

Binance REST bid/ask fallback reverted. Market data must be WebSocket-only.

Reason:

- Project requirement: the trading bot should use WebSocket market data only.
- REST fallback for Binance `bookTicker` was removed even though it solved temporary empty cache skips, because it violates the WebSocket-only strategy rule.

Change:

- Live entry now uses only Binance websocket `bookTicker` cache.
- Live convergence now uses only Binance websocket `bookTicker` cache.
- If Binance bid/ask is unavailable in the websocket cache, the bot skips the entry instead of using REST.
- Next improvement should focus on websocket reliability, subscription checks, reconnects, and cache diagnostics, not REST fallback.

## 2026-07-08 19:42:31 +03:00

GRAM executable tick-edge entry filter added. Superseded at `2026-07-08 19:59:27 +03:00` by the stricter two-tick rule below.

Scope:

- This change applies only to `GRAM`.
- Other symbols keep their existing entry thresholds and behavior.
- `GRAM` still uses the shared comparison tick `0.001` for Binance/MEXC signal checks.

Reason:

- A visible two-tick difference between exchange ask prices does not always mean two ticks of executable profit.
- For real entry quality, the strategy must compare the prices the bot can actually trade:
  - `SHORT`: sell on MEXC at `MEXC bid`, compare against Binance `ask`.
  - `LONG`: buy on MEXC at `MEXC ask`, compare against Binance `bid`.

New GRAM entry rule:

- `SHORT` is allowed only when `MEXC bid - Binance ask >= 0.001`.
- `LONG` is allowed only when `Binance bid - MEXC ask >= 0.001`.
- If the executable edge is below `0.001`, the bot skips the GRAM entry even if the older percent threshold is satisfied.

SHORT example:

```text
MEXC:    ask 1.569 | bid 1.568
Binance: ask 1.567 | bid 1.566

SHORT edge = MEXC bid - Binance ask
           = 1.568 - 1.567
           = 0.001
```

This entry is allowed. The visible difference between `MEXC ask 1.569` and `Binance ask 1.567` is `0.002`, but the executable edge is `0.001`, because the short enters by selling at MEXC `bid`, not MEXC `ask`.

LONG example:

```text
MEXC:    ask 1.567 | bid 1.566
Binance: ask 1.569 | bid 1.568

LONG edge = Binance bid - MEXC ask
          = 1.568 - 1.567
          = 0.001
```

This entry is allowed. The long enters by buying at MEXC `ask`, so Binance `bid` must be at least one shared GRAM tick higher than the executable MEXC entry price.

## 2026-07-08 19:59:27 +03:00

GRAM executable tick-edge entry filter tightened from one shared tick to two shared ticks.

Scope:

- This change applies only to `GRAM`.
- Other symbols keep their existing entry thresholds and behavior.
- `GRAM` still uses the shared comparison tick `0.001`; the minimum executable edge is now `0.002`.

New active GRAM entry rule:

- `SHORT` is allowed only when `MEXC bid - Binance ask >= 0.002`.
- `LONG` is allowed only when `Binance bid - MEXC ask >= 0.002`.
- If the executable edge is below `0.002`, the bot skips the GRAM entry even if the older percent threshold is satisfied.

SHORT example:

```text
MEXC:    ask 1.570 | bid 1.569
Binance: ask 1.567 | bid 1.566

SHORT edge = MEXC bid - Binance ask
           = 1.569 - 1.567
           = 0.002
```

This entry is allowed under the stricter rule. The bot enters short by selling at MEXC `bid`, so the executable MEXC bid must be at least two shared GRAM ticks above Binance `ask`.

LONG example:

```text
MEXC:    ask 1.567 | bid 1.566
Binance: ask 1.570 | bid 1.569

LONG edge = Binance bid - MEXC ask
          = 1.569 - 1.567
          = 0.002
```

This entry is allowed under the stricter rule. The bot enters long by buying at MEXC `ask`, so Binance `bid` must be at least two shared GRAM ticks above the executable MEXC entry price.

## 2026-07-08 21:04:45 +03:00

Auto-ban recalculation limited to the current program run.

Reason:

- Manual ban clearing removed active bans, but the optimizer could recreate the same ban from old trade history on the next cycle.
- Example: `[LIVE][BAN] GRAM:LONG for 45m: recent pnl -1.09` could return even when no new position had opened after the clear/restart.

Change:

- On program start, the bot records the startup time.
- Live auto-bans now use only real trades closed after the current program start.
- Paper2 auto-bans now use only Paper2 trades closed after the current program start.
- Old historical trades can still be shown in history and used elsewhere, but they no longer recreate auto-bans after a restart.

## 2026-07-08 23:22:58 +03:00

Binance bookTicker diagnostics and live-loop speed improvements added.

Diagnostics:

- Binance WebSocket connect logs now state whether `GRAMUSDT` is present in the subscribed `bookTicker` stream URL.
- When a GRAM entry is skipped because Binance bid/ask is unavailable, the log now includes:
  - age of the last `GRAMUSDT` bookTicker update,
  - total Binance bookTicker cache size,
  - whether `GRAMUSDT` is in the current stream URL,
  - last Binance reconnect time and reason.
- `/api/debug/market` exposes the same market debug state for dashboard/debug checks.

Speed changes:

- Live trading checks only selected trading coins plus open/pending positions instead of sorting/checking the whole market.
- If selected trading coins exist while live trading is enabled, market data is limited to selected/open/pending coins.
- GRAM is prioritized first in the live signal pass and in spread refresh priority.
- Live auto-ban recalculation is throttled to once every 10 seconds.
- MEXC tick size and max leverage are cached to reduce repeated contract/leverage lookups.
- Account data uses a short cache instead of being fetched on every cache loop.

## 2026-07-09 01:30:45 +03:00

Live market-data path switched to WebSocket-only.

Reason:

- Live entries should react to the freshest executable market data.
- REST fallback is useful for dashboard display, but it is slower and can mix stale/approximate data into live signal decisions.
- MEXC futures WebSocket supports `sub.depth` with `push.depth` updates, so MEXC bid/ask, spread, and depth quantity can be kept in a local WS cache.

Change:

- Live trading now passes WS-only MEXC/Binance price caches into the trading loop.
- Live entry orderbook checks use only fresh MEXC WS depth; if WS depth is missing/stale, the signal is skipped.
- Live convergence and executable PnL checks use only fresh MEXC WS depth plus Binance WS `bookTicker`.
- MEXC WS now subscribes to both `sub.ticker` and `sub.depth` for active symbols.
- Dashboard can still refresh/display REST fallback data, but that fallback is separated from live entry decisions.
- `/api/debug/market` now exposes both Binance `GRAMUSDT` bookTicker and MEXC `GRAM_USDT` depth freshness.

## 2026-07-09 14:25:00 +03:00

MEXC WebSocket depth parsing corrected.

Reason:

- Live logs showed impossible MEXC spreads during normal-looking orderbooks, for example `GRAM: spread 40.703% > 0.09%`.
- The screenshot showed GRAM near `1.6005 / 1.6006`, so the real visible spread was close to one tick, not tens of percent.
- The bot was treating the first received WS depth row as the best ask/bid. WebSocket depth rows can arrive unsorted, so the first row is not guaranteed to be the top of book.

Change:

- MEXC WS asks are now sorted ascending before selecting best ask.
- MEXC WS bids are now sorted descending before selecting best bid.
- Invalid or zero price/quantity levels are ignored.
- Crossed or malformed books are ignored instead of being used for live entry checks.

## 2026-07-09 14:35:00 +03:00

MEXC live top-of-book source corrected.

Reason:

- `push.depth` is an incremental depth channel, not a complete ready-to-use orderbook snapshot.
- Using a single `push.depth` message as the whole orderbook can produce fake spreads or missing books.
- MEXC `push.ticker` provides `bid1` and `ask1`, which are the live best bid/ask values needed for executable entry checks.

Change:

- Live MEXC best bid/ask/spread now comes from WebSocket `push.ticker` fields `bid1` and `ask1`.
- `push.depth` no longer overwrites top-of-book bid/ask/spread.
- `push.depth` is kept only as optional liquidity/quantity context when available.
- MEXC WS top freshness uses a 2 second window to match the ticker update cadence.

## 2026-07-09 15:00:00 +03:00

MEXC WS availability and volume handling corrected.

Reason:

- Live logs still showed frequent `orderbook unavailable` skips.
- MEXC `push.ticker` can be sparse for some symbols, so a 2 second top-of-book freshness window was too strict.
- Live `push.depth` rows are incremental and should not reduce or block order size by themselves.
- MEXC depth rows are `[price, volume, orders]`; volume is the second value.

Change:

- MEXC WS top-of-book freshness window increased to 6 seconds.
- Live entries no longer resize or reject orders based only on partial `push.depth` quantity.
- MEXC depth quantity parsing uses the second row value as volume.
- The final pre-submit guard still blocks any order below the MEXC minimum notional.

## 2026-07-09 15:10:00 +03:00

GRAM stale holding time reduced.

Change:

- `GRAM` live stale timeout changed from `45s` to `15s`.
- Other symbols keep their existing stale timeout values.

Idea under review, not implemented:

- A break-even protection rule could close a position only after it first becomes profitable and then returns to the entry zone.
- Mathematically this needs per-position state, for example `max_profit_seen_pct`.
- Example rule: once profit reaches at least `+0.03%`, arm break-even protection; if profit later falls back to `0.00%` or slightly below after fees/slippage buffer, close.
- A safer version would use a buffer: arm at `+0.04%`, close on rollback to `+0.005%` or `0%`, so tiny noise does not close immediately.
- This was documented only and not added to code yet.

## 2026-07-09 16:20:00 +03:00

MEXC private WebSocket added for live account updates.

Change:

- The bot now logs in to MEXC private WebSocket with the existing WEB token.
- Private WS subscribes to `order`, `order.deal`, `position`, and `asset` updates for active symbols.
- Fresh private WS position cache is used before REST when the bot needs an open position for close/stop logic.
- Dashboard debug now exposes private WS login state, last update timestamps, and cache sizes.

Note:

- Experimental WS order-submit method was tested only with invalid no-trade payloads; MEXC responded `Not support method`.
- Therefore submit/close commands still use the existing web-private submit endpoint, while fills/positions/order updates are now tracked through private WebSocket.

## 2026-07-09 16:40:00 +03:00

Live close position lookup fixed.

Reason:

- Logs showed `convergence` and `stale` exits were detected for `GRAM`, but close was skipped with an empty `get_open_positions` response.
- The close path was filtering MEXC open positions with `GRAM` instead of `GRAM_USDT` after the private WS speed-up.

Change:

- Close logic now checks the private WS position cache first.
- If the WS cache is empty, it asks MEXC for `GRAM_USDT`.
- If that filtered request is still empty, it falls back to the full open-position list and matches the symbol locally.

## 2026-07-10 12:20:00 +03:00

Live HFT arbitrage logic rebuilt around raw executable spreads and native exchange tick sizes.

Supersedes:

- The old shared-tick comparison for `GRAM`.
- The old normalized convergence logic.
- The old percent-threshold live entry logic for executable spread decisions.
- The old per-symbol stale timeout exit logic in live trading.

Hard rule:

- Prices from Binance and MEXC must not be rounded, normalized, or converted to a shared comparison tick for live entry/exit decisions.
- Each exchange keeps its own native tick size.
- For `GRAM`, Binance tick size is `0.001` and MEXC tick size is `0.0001`.
- Live spread calculations use raw floating-point bid/ask values from the WebSocket/orderbook caches.
- `_comparison_price` is now a raw float passthrough, not a shared-tick normalizer.

Initialization:

- Binance tick size is loaded from Binance futures market parameters via `exchangeInfo`.
- Minimum absolute entry spread is dynamic:

```text
Min_Spread_Entry = 2 * Binance_Tick_Size
```

- For `GRAM`, this means:

```text
Min_Spread_Entry = 2 * 0.001 = 0.0020
```

- Exit decay factor:

```text
Exit_Decay_Factor = 0.20
```

Entry rules:

- Live entry uses only executable cross-side bid/ask spreads.
- `LONG` signal:

```text
raw_long_delta = Binance_Bid - MEXC_Ask
enter LONG on MEXC when raw_long_delta >= Min_Spread_Entry
```

- `SHORT` signal:

```text
raw_short_delta = MEXC_Bid - Binance_Ask
enter SHORT on MEXC when raw_short_delta >= Min_Spread_Entry
```

- Entry order is sent as a MEXC market order.
- On successful submit, the bot stores the exact raw entry spread:

```text
initial_spread = raw_delta
target_exit_spread = initial_spread * Exit_Decay_Factor
```

Exit rules:

- Each position uses its own stored `initial_spread`.
- Target residual spread:

```text
Target_Exit_Spread = initial_spread * 0.20
```

- `LONG` exit monitor:

```text
current_spread = Binance_Bid - MEXC_Bid
exit LONG when current_spread <= Target_Exit_Spread
```

- `SHORT` exit monitor:

```text
current_spread = MEXC_Ask - Binance_Ask
exit SHORT when current_spread <= Target_Exit_Spread
```

- Convergence close reason saved to the database is short (`convergence`); detailed raw spread and target values remain in logs.

Emergency protection:

- Maximum live holding time is now `7` seconds.
- If a position is active for `>= 7` seconds, the bot ignores convergence state and forces a market exit.
- This emergency timeout is also enforced by the fast guard.

Post-close scan pause:

- After every successful full position close, the bot pauses market scanning for a randomized human-like timeout:

```python
await asyncio.sleep(random.randint(15, 20))
```

- During this pause, new entry scanning is blocked.

Operational protection:

- If MEXC rejects an entry with code `10014` (`position-opening frequency temporarily limited`), live trading is paused until a manual Start command.
- `closed_trades.reason` is expanded to `VARCHAR(160)`, and `save_trade` truncates reason strings defensively before inserting, so long diagnostic close reasons cannot break trade persistence.

Verification:

- Syntax check passed:

```text
python -m py_compile web_dashboard.py db.py exchange\binance.py
```

## 2026-07-10 12:45:00 +03:00

Live runtime hardening against asyncio backpressure and half-open WebSocket connections.

Event loop protection:

- File logging is now queue-based.
- Trading code can still call the existing `print` wrapper, but the call only enqueues the log record; disk writes are handled by a separate logging listener thread.
- Real trade persistence no longer blocks the live async loop:
  - close records are still matched against MEXC history,
  - `_save_real_close` runs via a background task/thread,
  - PostgreSQL `save_trade` and CSV export are no longer awaited by the live trading loop.

WebSocket heartbeat:

- Market WebSockets use explicit ping/pong instead of passive socket assumptions.
- Heartbeat interval:

```text
WS_HEARTBEAT_INTERVAL = 5s
```

- Pong timeout:

```text
WS_PONG_TIMEOUT = 2s
```

- If pong is not received in time, the connection is broken and the client reconnects.

Half-open and frozen-cache protection:

- Binance market stream uses manual heartbeat with `ping_interval=None`.
- MEXC market stream uses manual heartbeat with `ping_interval=None`.
- MEXC private stream also uses the same ping/pong timeout.
- If a selected symbol has no fresh local top-of-book update for more than:

```text
WS_STALE_SYMBOL_TIMEOUT = 5s
```

then the bot:

- clears the local cache for that exchange,
- treats the WebSocket as dead,
- forces reconnect.

Market-data stream load reduction:

- Binance live market data remains individual futures `{symbol}@bookTicker`.
- MEXC live market data now uses individual per-contract `sub.ticker` subscriptions for every selected working symbol.
- `WS_STALE_SYMBOL_TIMEOUT` is currently `5s`; this avoids reconnect storms when an exchange stream is alive but individual symbols are quiet.
- MEXC `sub.depth` is no longer subscribed for live entry data, reducing queue pressure and avoiding old incremental depth messages affecting execution decisions.
- MEXC heartbeat uses application-level JSON ping:

```json
{"method": "ping"}
```

- The bot expects `channel: "pong"` and reconnects if it is not observed within the pong timeout.

Process separation note:

- The immediate hardening removes blocking disk/DB work from the live async path and protects stale WS caches.
- A separate process entrypoint now exists: `live_trading_core.py`.
- `live_trading_core.py` starts the live updater, market WebSockets, fast guard, and trading loop without starting Uvicorn or serving the dashboard.
- The dashboard process is dashboard-only by default and does not start the live trading core unless `DASHBOARD_START_CORE=true` is explicitly set.
- Normal separated startup:

```text
python live_trading_core.py
python web_dashboard.py
```

- The live core publishes ready-to-display dashboard state into Redis under `cryptobot:live_state`.
- The dashboard `/api/live` endpoint reads that Redis state instead of reading live in-memory trading globals.
- Dashboard start/stop buttons manage `live_trading_core.py` as an external subprocess:
  - start: `python live_trading_core.py`
  - stop: terminate the process from the stored `live_trading_core.pid`
- The dashboard no longer calls live trading functions directly in normal separated mode.
- Redis is configured through `REDIS_URL`; this project uses `redis://localhost:6381/0` to avoid the standard port used by other projects.

## 2026-07-10 13:20:00 +03:00

Dashboard/core responsibility split completed.

`live_trading_core.py`:

- Owns all live trading responsibilities.
- Holds Binance and MEXC WebSocket clients.
- Maintains market caches and position state.
- Calculates executable spreads and entry/exit signals.
- Sends and closes MEXC orders.
- Publishes ready dashboard state into Redis.

`web_dashboard.py`:

- Is now a lightweight FastAPI UI process.
- Does not import Binance/MEXC clients.
- Does not open exchange WebSockets.
- Does not calculate trading signals.
- Does not submit or close exchange orders.
- Reads live status from Redis key `cryptobot:live_state`.
- Starts `live_trading_core.py` only as an external subprocess.
- Stops the core by terminating the PID stored in `live_trading_core.pid`.
- Keeps only read-only display endpoints, configuration file endpoints, and disabled placeholders for controls that belong to the core.

## 2026-07-10 13:35:00 +03:00

Redis publish crash and autonomous-core behavior fixed.

Fixes:

- Redis state publishing no longer crashes when top-of-book data has no `bid_qty` / `ask_qty`.
- Dashboard coin rows now use safe quantity fallback:
  - `bid_qty`,
  - then `bid_qty_2`,
  - otherwise `null`.
- Same fallback is used for `ask_qty`.
- This prevents `KeyError: 'bid_qty'` from stopping the async market/cache loop before prices reach Redis.

Core lifecycle:

- `live_trading_core.py` no longer autostarts trading by default.
- Dashboard start button starts the core subprocess with `LIVE_CORE_AUTOSTART=true`.
- Dashboard pause button sends a Redis command `pause`; the core keeps running but stops opening/closing strategy-driven trades.
- Dashboard resume/start button sends `resume` if the core process already exists, or starts `live_trading_core.py` if it is not running.
- Dashboard hard stop / emergency stop terminates the process by `live_trading_core.pid`.
- The core is not tied to the dashboard event loop or dashboard process lifetime.
- If the dashboard process itself shuts down normally, it performs cleanup and terminates the core process by `live_trading_core.pid`.
- Pause/Resume are trading-state commands; dashboard process shutdown is a hard cleanup for all child processes.
# Entry liquidity and anti-spam guard

- Real entries use FOK limit orders at the current executable best MEXC price.
- Requested size is capped by balance-based sizing, the configured risk cap, and 65% of the fresh best-level MEXC depth.
- If the resulting order value is below the MEXC minimum of 5 USDT, no submit request is sent.
- Each symbol and direction gets one submit attempt per divergence episode. After any response or network error, the signal must first fall below 50% of its trigger before another attempt is armed.
- All submit attempts, including rejected attempts, count toward the global limit of 8 attempts per minute.
