import os
import time
import functools
from pathlib import Path
from datetime import datetime

from exchange.binance import fetch_prices as fetch_binance_prices
from exchange.mexc import MEXC_DEMO
from scanner.zero_fee import load_coins, fetch_mexc_prices, _canonical
from utils.logging_config import get_logger, log_print

logger = get_logger(__name__)
print = functools.partial(log_print, logger)

POLL_INTERVAL = 1.5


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
        print(f"  {coin:<10} {b:<14.4f} {m:<14.4f} {dev:<+10.4f}")

    print(f"{'='*70}")
    print(f"  Торгівля через веб-дашборд: http://localhost:5000")
    print(f"{'='*70}")


def run():
    mode = "DEMO" if MEXC_DEMO else "LIVE"
    print(f"{'='*50}")
    print(f"  MEXC ZERO-FEE SCANNER ({mode})")
    print(f"  Завантажую 0-комісійні USDT монети...")

    try:
        coins = load_coins()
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
    time.sleep(2)

    while True:
        try:
            Path("bot_heartbeat.txt").touch()
            if Path("stop_signal.txt").exists():
                print("\n[STOP] Отримано сигнал зупинки")
                Path("stop_signal.txt").unlink(missing_ok=True)
                break

            mexc = fetch_mexc_prices(coins)
            binance = fetch_binance_prices(coins)
            render(mexc, binance, coins)
            time.sleep(POLL_INTERVAL)
        except KeyboardInterrupt:
            print("\n[STOP] Сканер зупинено")
            break
        except Exception as e:
            print(f"[ERROR] {e}")
            time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run()
