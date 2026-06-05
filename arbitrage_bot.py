import time
import json
import requests
from datetime import datetime

from mexc_client import (get_ticker, submit_order, close_position,
                          get_open_positions, get_account_asset,
                          calc_volume, set_leverage, BASE_URL, MEXC_DEMO)
from coins import COINS, binance_symbol, mexc_symbol

BINANCE_API = "https://fapi.binance.com"
DEV_THRESHOLD = 0.001  # 0.1%
POLL_INTERVAL = 1.5    # seconds
TRADE_USDT = 10        # USDT per trade
MAX_OPEN_PER_SIDE = 1  # max concurrent positions per direction
LEVERAGE = 10          # leverage for all positions

_previous = {}  # {coin: {"binance": float, "mexc": float}}
_positions = {}  # {coin: {"side": int, "positionId": int, ...}}
_last_mexc_price: dict[str, float] = {}
_last_mexc_change: dict[str, float] = {}
STALE_TIMEOUT = 15
CLOSE_THRESHOLD = 0.0002


def fetch_binance_prices() -> dict:
    symbols = [binance_symbol(c) for c in COINS]
    joined = ",".join(symbols)
    r = requests.get(f"{BINANCE_API}/fapi/v1/ticker/price", params={"symbols": f"[{joined}]"})
    r.raise_for_status()
    data = r.json()
    return {item["symbol"]: float(item["price"]) for item in data}


def fetch_mexc_prices() -> dict:
    result = {}
    for coin in COINS:
        try:
            ticker = get_ticker(mexc_symbol(coin))
            result[coin] = float(ticker["data"]["lastPrice"])
        except Exception:
            pass
    return result


def load_positions():
    global _positions
    _positions = {}
    try:
        data = get_open_positions()
        if data.get("success") and data.get("data"):
            for pos in data["data"]:
                sym = pos["symbol"].replace("_USDT", "")
                if float(pos.get("holdVol", 0)) > 0:
                    _positions[sym] = {
                        "side": pos["positionType"],
                        "positionId": pos["positionId"],
                        "vol": float(pos["holdVol"]),
                        "entryPrice": float(pos.get("openPrice", 0)),
                    }
    except Exception as e:
        print(f"[POSITIONS] Помилка завантаження: {e}")


def close_all_positions():
    """Для демо — закриває всі позиції перед стартом."""
    load_positions()
    if not _positions:
        return
    print(f"[CLEANUP] Закриваю {len(_positions)} старих позицій...")
    for sym, pos in _positions.items():
        try:
            price = fetch_mexc_prices().get(sym, 0)
            close_side = 4 if pos["side"] == 1 else 2
            close_position(
                symbol=mexc_symbol(sym),
                side=close_side,
                vol=pos["vol"],
                price=price,
                position_id=pos["positionId"],
            )
            print(f"[CLEANUP] Закрито {sym}")
            time.sleep(0.3)
        except Exception as e:
            print(f"[CLEANUP] Помилка {sym}: {e}")
    _positions.clear()


def enter_long(coin: str, price: float):
    vol = calc_volume(mexc_symbol(coin), TRADE_USDT, price)
    print(f"[LONG] {coin} | ціна={price:.4f} | vol={vol}")
    try:
        set_leverage(mexc_symbol(coin), LEVERAGE)
        resp = submit_order(symbol=mexc_symbol(coin), side=1, vol=vol, price=price, leverage=LEVERAGE)
        if resp.get("success"):
            print(f"[LONG] {coin} — ордер виконано")
        else:
            print(f"[LONG] {coin} — пропущено: {resp.get('message', resp)}")
    except Exception as e:
        print(f"[LONG] {coin} — пропущено: {e}")


def enter_short(coin: str, price: float):
    vol = calc_volume(mexc_symbol(coin), TRADE_USDT, price)
    print(f"[SHORT] {coin} | ціна={price:.4f} | vol={vol}")
    try:
        set_leverage(mexc_symbol(coin), LEVERAGE)
        resp = submit_order(symbol=mexc_symbol(coin), side=3, vol=vol, price=price, leverage=LEVERAGE)
        if resp.get("success"):
            print(f"[SHORT] {coin} — ордер виконано")
        else:
            print(f"[SHORT] {coin} — пропущено: {resp.get('message', resp)}")
    except Exception as e:
        print(f"[SHORT] {coin} — пропущено: {e}")


def run():
    mode = "DEMO" if MEXC_DEMO else "LIVE"
    print(f"{'='*50}")
    print(f"  ARBITRAGE BOT ({mode})")
    print(f"  Монет: {len(COINS)}")
    print(f"  Поріг: {DEV_THRESHOLD*100}%")
    print(f"  Об'єм: {TRADE_USDT} USDT")
    print(f"  Інтервал: {POLL_INTERVAL}c")
    print(f"{'='*50}")

    close_all_positions()
    load_positions()

    while True:
        try:
            now = datetime.now().strftime("%H:%M:%S")
            binance_prices = fetch_binance_prices()
            mexc_prices = fetch_mexc_prices()

            now_ts = time.time()

            # track MEXC price changes for stale detection
            for coin, price in mexc_prices.items():
                if coin not in _last_mexc_price or _last_mexc_price[coin] != price:
                    _last_mexc_change[coin] = now_ts
                _last_mexc_price[coin] = price

            for coin in COINS:
                b_sym = binance_symbol(coin)
                m_sym = mexc_symbol(coin)
                b_price = binance_prices.get(b_sym)
                m_price = mexc_prices.get(coin)
                if not b_price or not m_price:
                    continue

                deviation = (b_price - m_price) / m_price

                if coin not in _previous:
                    _previous[coin] = {"binance": b_price, "mexc": m_price}
                    continue

                # close on convergence
                if coin in _positions and abs(deviation) < CLOSE_THRESHOLD:
                    pos = _positions[coin]
                    close_side = 4 if pos["side"] == 1 else 2
                    try:
                        close_position(mexc_symbol(coin), close_side, pos["vol"], m_price, pos["positionId"])
                        print(f"[{now}] {coin} convergence → CLOSE")
                    except Exception as e:
                        print(f"[{now}] {coin} close error: {e}")

                # close on stale MEXC price
                if coin in _positions:
                    last_chg = _last_mexc_change.get(coin, 0)
                    if now_ts - last_chg > STALE_TIMEOUT:
                        pos = _positions[coin]
                        close_side = 4 if pos["side"] == 1 else 2
                        try:
                            close_position(mexc_symbol(coin), close_side, pos["vol"], m_price, pos["positionId"])
                            print(f"[{now}] {coin} stale {int(now_ts-last_chg)}s → CLOSE")
                        except Exception as e:
                            print(f"[{now}] {coin} close error: {e}")

                prev_b = _previous[coin]["binance"]
                prev_m = _previous[coin]["mexc"]

                if abs(deviation) >= DEV_THRESHOLD:
                    already_open = coin in _positions

                    if deviation > 0 and not already_open:
                        print(f"[{now}] {coin} Binance вище на {deviation*100:.2f}% → LONG")
                        enter_long(coin, m_price)
                    elif deviation < 0 and not already_open:
                        print(f"[{now}] {coin} Binance нижче на {abs(deviation)*100:.2f}% → SHORT")
                        enter_short(coin, m_price)

                _previous[coin] = {"binance": b_price, "mexc": m_price}

            load_positions()
            time.sleep(POLL_INTERVAL)

        except KeyboardInterrupt:
            print("\n[STOP] Бот зупинено")
            break
        except Exception as e:
            print(f"[ERROR] {e}")
            time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run()
