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
