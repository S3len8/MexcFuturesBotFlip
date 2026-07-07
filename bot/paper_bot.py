import os
import asyncio
import time
import functools
from datetime import datetime
from dotenv import load_dotenv

from api.coins import COINS, binance_symbol, mexc_symbol
from api.mexc import get_ticker as mexc_get_ticker, get_ticker_async as mexc_get_ticker_async
from bot.paper_trading import PaperAccount, MARGIN_PER_TRADE, LEVERAGE, INITIAL_BALANCE
from exchange.binance import fetch_prices_async as fetch_binance_prices_async
from utils.logging_config import get_logger, log_print

logger = get_logger(__name__)
print = functools.partial(log_print, logger)

load_dotenv()

BINANCE_API = "https://fapi.binance.com"
ENTRY_THRESHOLDS = {
    "GRAM": 0.0003,
    "ASTER": 0.0003,
    "TAO": 0.0008,
    "BCH": 0.0007,
}
DEFAULT_ENTRY_THRESHOLD = 0.001
POLL_INTERVAL = 1.5
CLOSE_THRESHOLD = 0.0002
MAX_OPEN_POSITIONS = 2

account = PaperAccount()
_prev_prices: dict[str, dict] = {}


def fetch_binance_prices() -> dict:
    return asyncio.run(fetch_binance_prices_async([c for c in COINS]))


async def fetch_binance_prices_async_for_coins() -> dict:
    return await fetch_binance_prices_async([c for c in COINS])


def fetch_mexc_prices() -> dict:
    result = {}
    for coin in COINS:
        try:
            ticker = mexc_get_ticker(mexc_symbol(coin))
            result[coin] = float(ticker["data"]["lastPrice"])
        except Exception:
            pass
    return result


async def fetch_mexc_prices_async_for_coins() -> dict:
    async def _fetch_one(coin):
        try:
            ticker = await mexc_get_ticker_async(mexc_symbol(coin))
            return coin, float(ticker["data"]["lastPrice"])
        except Exception:
            return coin, None

    pairs = await asyncio.gather(*(_fetch_one(coin) for coin in COINS))
    return {coin: price for coin, price in pairs if price is not None}


def render_dashboard(mexc_prices: dict, binance_prices: dict):
    os.system("cls" if os.name == "nt" else "clear")

    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print(f"{'='*70}")
    print(f"  PAPER TRADING DASHBOARD  |  {now}")
    print(f"{'='*70}")
    print(f"  Balance: ${account.balance:<8.2f}  |  "
          f"Equity: ${account.equity:<8.2f}  |  "
          f"Margin used: ${account.margin_used:<5.2f}  |  "
          f"Available: ${account.available_margin:<5.2f}")
    print(f"  Trades: {account.total_trades}  |  "
          f"Wins: {account.wins}  |  "
          f"Losses: {account.losses}  |  "
          f"Winrate: {(account.wins/account.total_trades*100) if account.total_trades else 0:.1f}%")
    print(f"  Config: ${MARGIN_PER_TRADE} margin | {LEVERAGE}x leverage | "
          f"thresholds: GRAM/ASTER=0.03% TAO=0.08% BCH=0.07% other=0.1%")
    print(f"{'='*70}")
    print(f"  {'Symbol':<8} {'Binance':<12} {'MEXC':<12} {'Dev%':<8} {'Pos':<8}")
    print(f"  {'-'*48}")

    for coin in COINS:
        b = binance_prices.get(binance_symbol(coin))
        m = mexc_prices.get(coin)
        if not b or not m:
            continue
        dev = (b - m) / m * 100
        pos = ""
        if coin in account.open_positions:
            p = account.open_positions[coin]
            pos = f"{p.side} {p.margin}$"
        print(f"  {coin:<8} {b:<12.4f} {m:<12.4f} {dev:<+8.4f} {pos:<8}")

    print(f"{'='*70}")

    if account.open_positions:
        print(f"  OPEN POSITIONS:")
        now = time.time()
        for sym, pos in account.open_positions.items():
            cur = mexc_prices.get(sym, 0)
            if pos.side == "LONG":
                upnl = pos.margin * pos.leverage * (cur - pos.entry_price) / pos.entry_price
            else:
                upnl = pos.margin * pos.leverage * (pos.entry_price - cur) / pos.entry_price
            change = (cur - pos.entry_price) / pos.entry_price * 100
            age = now - pos.open_time
            stale_tag = f" STALE{age:.0f}s" if age > 10 else ""
            print(f"    {sym:<8} {pos.side:<6} entry={pos.entry_price:<10.4f} "
                  f"cur={cur:<10.4f} change={change:<+6.2f}% P&L={upnl:<+7.2f}${stale_tag}")

    if account.trade_history:
        print(f"{'='*70}")
        print(f"  LAST TRADES:")
        print(f"  {'Symbol':<8} {'Side':<6} {'Entry':<12} {'Exit':<12} {'P&L':<10} {'Reason':<15}")
        print(f"  {'-'*63}")
        for t in account.trade_history[-10:]:
            et = datetime.fromtimestamp(t.close_time).strftime("%H:%M") if t.close_time else ""
            print(f"  {t.symbol:<8} {t.side:<6} {t.entry_price:<12.4f} "
                  f"{t.exit_price or 0:<12.4f} {t.pnl:<+9.2f}$ {t.reason:<15}")


def check_and_close_positions(mexc_prices: dict, binance_prices: dict):
    for coin in list(account.open_positions.keys()):
        b = binance_prices.get(binance_symbol(coin))
        m = mexc_prices.get(coin)
        if not b or not m:
            continue
        dev = abs((b - m) / m)
        if dev < CLOSE_THRESHOLD:
            account.close_position(coin, m, "convergence")


def check_and_open_positions(mexc_prices: dict, binance_prices: dict):
    for coin in COINS:
        if len(account.open_positions) >= MAX_OPEN_POSITIONS:
            break
        b = binance_prices.get(binance_symbol(coin))
        m = mexc_prices.get(coin)
        if not b or not m:
            continue
        if coin in account.open_positions:
            continue
        if account.available_margin < MARGIN_PER_TRADE:
            continue

        threshold = ENTRY_THRESHOLDS.get(coin.upper(), DEFAULT_ENTRY_THRESHOLD)
        deviation = (b - m) / m
        if deviation >= threshold:
            account.open_long(coin, m)
        elif deviation <= -threshold:
            account.open_short(coin, m)


def run():
    asyncio.run(run_async())


async def run_async():
    print(f"{'='*70}")
    print("  PAPER TRADING BOT")
    print(f"  Starting balance: ${INITIAL_BALANCE}")
    print(f"  Margin per trade: ${MARGIN_PER_TRADE}")
    print(f"  Leverage: {LEVERAGE}x")
    print("  Thresholds: GRAM/ASTER=0.03% TAO=0.08% BCH=0.07% other=0.1%")
    print(f"  Close threshold: {CLOSE_THRESHOLD*100}%")
    print(f"  Coins: {len(COINS)}")
    print(f"{'='*70}")
    print("  Starting in 3 seconds...")
    await asyncio.sleep(3)

    while True:
        try:
            binance_prices, mexc_prices = await asyncio.gather(
                fetch_binance_prices_async_for_coins(),
                fetch_mexc_prices_async_for_coins(),
            )

            account.update_prices(mexc_prices)
            account.close_stale_positions(mexc_prices)
            account.close_tp_sl(mexc_prices)
            check_and_close_positions(mexc_prices, binance_prices)
            check_and_open_positions(mexc_prices, binance_prices)

            render_dashboard(mexc_prices, binance_prices)
            await asyncio.sleep(POLL_INTERVAL)

        except KeyboardInterrupt:
            print("\n[STOP] Bot stopped")
            account.save()
            break
        except Exception as e:
            print(f"[ERROR] {e}")
            await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run()
