# Current live strategy

## Data flow

- Binance Futures book-ticker and five-level depth, plus MEXC Futures ticker and
  incremental depth, arrive through WebSocket streams.
- Entry decisions use executable bid/ask prices, not last prices.
- The live signal dispatcher reacts within a 20 ms polling budget; network order
  latency is measured separately from signal dispatch latency.
- MEXC private WebSocket updates orders, fills, positions, and account balance.
- Private REST is reserved for bootstrap and recovery; the dashboard reads the local/Redis state.
- Market data must be fresh before it can trigger an entry.
- The one-second live loop is WebSocket-only; REST ticker fallback is not used for trading decisions.

## Entry

- LONG edge: `Binance bid - MEXC ask`.
- SHORT edge: `MEXC bid - Binance ask`.
- A rolling per-symbol distribution calculates mean, standard deviation, dynamic
  threshold, and Z-Score from executable cross-exchange edges.
- The dynamic threshold expands with volatility. A signal must exceed the configured
  Z-Score and survive two consecutive Binance depth packets.
- Toxic-flow confirmation requires a sweep through at least two reference-book levels
  and sufficient real visible depth before an entry is eligible.
- The configured spread checks, risk limits, and order budget must pass.
- Target notional is derived from account equity and capped by configured margin risk.
- Final contracts are capped at 65% of fresh visible MEXC depth and rounded down.
- The preflight simulates a multi-level VWAP. The signal is rejected when estimated
  slippage consumes too much of the expected edge.
- Orders below the MEXC minimum value of 5 USDT are skipped without a submit request.
- Real entries use FOK limit orders capped at the worst price consumed by the
  preflight depth simulation.
- Private trading requests use a persistent `curl_cffi` Chrome 120 session, WEB token,
  browser headers, and optional `MEXC_COOKIE`/`MEXC_SESSION_COOKIE` cookies.

## Anti-spam guard

- Only one entry request may be in flight for a symbol and direction.
- One submit attempt is allowed per divergence episode, whether it succeeds, is rejected, or fails at the network layer.
- A rejected signal is rearmed only after its edge falls below 50% of the trigger and later crosses the trigger again.
- Entry and exit submit attempts share one exchange-wide limiter: currently 4 attempts per minute and 60 successful orders per hour.
- A failed automatic close is retried no sooner than 5 seconds later for the same symbol.
- MEXC code 10014 pauses every submit for 60 seconds and blocks new entries for 15 minutes; protective closes may resume after the short cooldown.

## Exit and persistence

- Every successful entry is immediately protected by a limit close order at the
  reference-exchange target. If protection cannot be placed, the entry is flattened.
- Open positions are monitored from private WebSocket state and executable market prices.
- Convergence and protective exit rules cancel the outstanding TP before a market close.
- A hard time-stop, clamped to 3-5 seconds and configured to 4 seconds by default,
  cancels the TP and market-closes the position even when fresh market data is missing.
- Completed real trades are stored in PostgreSQL.
- Paper history and paper configuration are kept only under `logs_paper_bot/`.

## Paper Trading parity

- The primary Paper Trading mode consumes the same confirmed live signals and the
  same fresh executable Binance/MEXC books as Real Trading.
- Entries are simulated with the visible multi-level MEXC VWAP and the same depth,
  slippage, minimum-order, leverage, and risk limits as a real entry.
- Entry, protective-TP, and market-close REST requests remain pending for a random
  0.3-0.5 seconds without blocking the price stream. A pending FOK entry is then
  filled or rejected against the latest MEXC book, so movement during latency is
  reflected in execution.
- Protective TP fills use the maker rate; convergence and time-stop market exits
  consume the opposite side of the visible book and use the taker rate.
- Contract size, rounded volume, entry/exit fees, liquidation checks, and net PnL
  are reflected in the paper balance. Open positions survive a core restart.
- Paper2 and Paper3 remain separate experimental strategies.

## Runtime

- `web_dashboard.py` is the dashboard/process controller.
- `live_trading_core.py` contains the active strategy and data-processing loop.
- `settings.json` and `trading_coins.json` contain the active runtime configuration.
