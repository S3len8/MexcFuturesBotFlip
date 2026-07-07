import os
import asyncio
import time
import functools
from pathlib import Path
from datetime import datetime

from api.mexc import get_ticker, get_ticker_async, get_zero_fee_symbols, get_zero_fee_symbols_async, MEXC_DEMO
from exchange.binance import fetch_prices_async as fetch_binance_prices_async
from utils.logging_config import get_logger, log_print

logger = get_logger(__name__)
print = functools.partial(log_print, logger)

BINANCE_API = "https://fapi.binance.com"
POLL_INTERVAL = 1.5

NON_CRYPTO = {
    "SPX500", "NAS100", "JP225", "US30",
    "USOIL", "UKOIL", "NGAS", "HK50", "XLE", "SOXX", "EWJ", "EWY",
    "COPPER", "ALUMINUM", "ZINC", "NICKEL", "LEAD", "XPD", "XPT",
}


def is_crypto(name: str) -> bool:
    u = name.upper()
    if u.endswith("STOCK"):
        return False
    if u in NON_CRYPTO:
        return False
    return True


SYMBOL_MAP = {"TONCOIN": "GRAM"}

def _canonical(name: str) -> str:
    return SYMBOL_MAP.get(name, name)

def load_coins():
    raw = get_zero_fee_symbols()
    all_coins = sorted([s.replace("_USDT", "") for s in raw], key=lambda x: x)
    return [c for c in all_coins if is_crypto(c)]


async def load_coins_async():
    raw = await get_zero_fee_symbols_async()
    all_coins = sorted([s.replace("_USDT", "") for s in raw], key=lambda x: x)
    return [c for c in all_coins if is_crypto(c)]


def fetch_binance_prices(symbols: list[str]) -> dict:
    return asyncio.run(fetch_binance_prices_async(symbols))


def fetch_mexc_prices(symbols: list[str]) -> dict:
    result = {}
    for coin in symbols:
        try:
            ticker = get_ticker(f"{coin}_USDT")
            result[coin] = float(ticker["data"]["lastPrice"])
        except Exception:
            pass
    return result


async def fetch_mexc_prices_async(symbols: list[str]) -> dict:
    async def _fetch_one(coin):
        try:
            ticker = await get_ticker_async(f"{coin}_USDT")
            return coin, float(ticker["data"]["lastPrice"])
        except Exception:
            return coin, None

    pairs = await asyncio.gather(*(_fetch_one(coin) for coin in symbols))
    return {coin: price for coin, price in pairs if price is not None}


def render(mexc: dict, binance: dict, coins: list[str]):
    os.system("cls" if os.name == "nt" else "clear")
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    mode = "DEMO" if MEXC_DEMO else "LIVE"
    print(f"{'='*70}")
    print(f"  MEXC ZERO-FEE SCANNER ({mode})  |  {now}")
    print(f"{'='*70}")
    print(f"  Всього 0-комісійних крипто-монет: {len(coins)}")
    print(f"{'='*70}")
    print(f"  {'Монета':<10} {'Binance':<14} {'MEXC':<14} {'Різниця %':<10}")
    print(f"  {'-'*48}")

    for coin in coins:
        b = binance.get(f"{_canonical(coin)}USDT")
        m = mexc.get(coin)
        if not b or not m:
            continue
        dev = (b - m) / m * 100
        print(f"  {_canonical(coin):<10} {b:<14.4f} {m:<14.4f} {dev:<+10.4f}")

    print(f"{'='*70}")
    print(f"  Торгівля через веб-дашборд: http://localhost:5000")
    print(f"{'='*70}")


def run():
    asyncio.run(run_async())


async def run_async():
    mode = "DEMO" if MEXC_DEMO else "LIVE"
    print(f"{'='*50}")
    print(f"  MEXC ZERO-FEE SCANNER ({mode})")
    print(f"  Завантажую 0-комісійні USDT монети...")

    try:
        coins = await load_coins_async()
    except Exception as e:
        print(f"  Помилка: {e}")
        return

    print(f"  Знайдено {len(coins)} крипто-монет")
    if coins:
        for chunk in [coins[i:i+6] for i in range(0, len(coins), 6)]:
            print(f"    {', '.join(chunk)}")
    print(f"{'='*50}")
    print(f"  Торгівля вимкнена. Увімкни через дашборд: http://localhost:5000")
    print(f"{'='*50}")
    await asyncio.sleep(2)

    while True:
        try:
            Path("bot_heartbeat.txt").touch()
            if Path("stop_signal.txt").exists():
                print("\n[STOP] Отримано сигнал зупинки")
                Path("stop_signal.txt").unlink(missing_ok=True)
                break

            mexc, binance = await asyncio.gather(
                fetch_mexc_prices_async(coins),
                fetch_binance_prices_async(coins),
            )
            render(mexc, binance, coins)
            await asyncio.sleep(POLL_INTERVAL)
        except KeyboardInterrupt:
            print("\n[STOP] Сканер зупинено")
            break
        except Exception as e:
            print(f"[ERROR] {e}")
            await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run()
