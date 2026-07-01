import os
import time
import requests
from pathlib import Path
from datetime import datetime

from api.mexc import get_ticker, get_zero_fee_symbols, MEXC_DEMO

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


def fetch_binance_prices(symbols: list[str]) -> dict:
    joined = ",".join([f"{s}USDT" for s in symbols])
    r = requests.get(f"{BINANCE_API}/fapi/v1/ticker/price",
                     params={"symbols": f"[{joined}]"})
    r.raise_for_status()
    return {item["symbol"]: float(item["price"]) for item in r.json()}


def fetch_mexc_prices(symbols: list[str]) -> dict:
    result = {}
    for coin in symbols:
        try:
            ticker = get_ticker(f"{coin}_USDT")
            result[coin] = float(ticker["data"]["lastPrice"])
        except Exception:
            pass
    return result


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
