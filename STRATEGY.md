# Current live strategy

## Data flow

- Binance Futures and MEXC Futures market data arrive through WebSocket streams.
- Entry decisions use executable bid/ask prices, not last prices.
- MEXC private WebSocket updates orders, fills, positions, and account balance.
- Private REST is reserved for bootstrap and recovery; the dashboard reads the local/Redis state.
- Market data must be fresh before it can trigger an entry.
- The one-second live loop is WebSocket-only; REST ticker fallback is not used for trading decisions.

## Entry

- LONG edge: `Binance bid - MEXC ask`.
- SHORT edge: `MEXC bid - Binance ask`.
- The configured symbol threshold, spread checks, risk limits, and order budget must pass.
- Target notional is derived from account equity and capped by configured margin risk.
- Final contracts are capped at 65% of the fresh MEXC best-level executable depth and rounded down.
- Orders below the MEXC minimum value of 5 USDT are skipped without a submit request.
- Real entries use FOK limit orders at the current best executable MEXC price.

## Anti-spam guard

- Only one entry request may be in flight for a symbol and direction.
- One submit attempt is allowed per divergence episode, whether it succeeds, is rejected, or fails at the network layer.
- A rejected signal is rearmed only after its edge falls below 50% of the trigger and later crosses the trigger again.
- Entry and exit submit attempts share one exchange-wide limiter: currently 4 attempts per minute and 60 successful orders per hour.
- A failed automatic close is retried no sooner than 5 seconds later for the same symbol.
- MEXC code 10014 pauses every submit for 60 seconds and blocks new entries for 15 minutes; protective closes may resume after the short cooldown.

## Exit and persistence

- Open positions are monitored from private WebSocket state and executable market prices.
- Convergence and protective exit rules close positions with reduce/close semantics.
- Completed real trades are stored in PostgreSQL.
- Paper history and paper configuration are kept only under `logs_paper_bot/`.

## Runtime

- `web_dashboard.py` is the dashboard/process controller.
- `live_trading_core.py` contains the active strategy and data-processing loop.
- `settings.json` and `trading_coins.json` contain the active runtime configuration.
