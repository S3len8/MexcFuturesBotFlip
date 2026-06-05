import os
import time
import threading
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
import uvicorn
import requests

from api.mexc import (get_ticker, get_open_positions, get_account_asset,
                       get_zero_fee_symbols, get_orderbook_summary,
                       close_position, submit_order, set_leverage,
                       calc_volume, is_auth_configured, MEXC_DEMO)
import db

BINANCE_API = "https://fapi.binance.com"
POLL_INTERVAL = 2.0
DEV_THRESHOLD = 0.001
CLOSE_THRESHOLD = 0.0002
STALE_TIMEOUT = 15
TRADE_USDT = 10
LEVERAGE = 10
MAX_SPREAD_PCT = 0.5
SPREAD_REFRESH_INTERVAL = 10

TRADING_COINS_FILE = Path(__file__).parent / "trading_coins.json"


def load_trading_coins() -> list[str]:
    try:
        if TRADING_COINS_FILE.exists():
            import json
            data = json.loads(TRADING_COINS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return [c.upper() for c in data]
    except Exception:
        pass
    return []


def save_trading_coins(coins: list[str]):
    import json
    TRADING_COINS_FILE.write_text(
        json.dumps([c.upper() for c in coins], indent=2, ensure_ascii=False),
        encoding="utf-8",
    )


_trading_coins = load_trading_coins()


NON_CRYPTO = {
    "SPX500", "NAS100", "JP225", "US30",
    "USOIL", "UKOIL", "NGAS", "HK50", "XLE", "SOXX", "EWJ", "EWY",
    "COPPER", "ALUMINUM", "ZINC", "NICKEL", "LEAD", "XPD", "XPT",
}


def load_coins():
    raw = get_zero_fee_symbols()
    all_coins = sorted([s.replace("_USDT", "") for s in raw], key=lambda x: x)
    return [c for c in all_coins if not c.upper().endswith("STOCK") and c.upper() not in NON_CRYPTO]


_trading_enabled = False
_trade_stats = {"total": 0, "wins": 0, "losses": 0}
_position_open_time: dict[str, float] = {}
_price_history: dict[str, deque] = {}
MAX_HISTORY = 1800  # 1 hour at 2s

_spreads: dict[str, float] = {}
_spread_cycle = 0

_cache = {
    "bot_status": "stopped",
    "trading": False,
    "account": {"equity": 0, "balance": 0, "available": 0, "day_pnl": 0},
    "positions": [],
    "total_pnl": 0,
    "total_trades": 0,
    "wins": 0,
    "coins": [],
    "mexc_prices": {},
    "updated_at": "",
}
_updater_thread: threading.Thread | None = None


def fetch_binance_prices(symbols: list[str]) -> dict:
    if not symbols:
        return {}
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


def run_trading(mexc: dict, binance: dict, coins: list[str]):
    global _trade_stats, _position_open_time, _spreads
    now_ts = time.time()

    for coin in coins:
        m_price = mexc.get(coin)
        b_price = binance.get(f"{coin}USDT")
        if not m_price or not b_price:
            continue

        deviation = (b_price - m_price) / m_price
        in_pos, pos_data = _find_position(coin)

        # Exit: convergence
        if in_pos and abs(deviation) < CLOSE_THRESHOLD:
            _do_close(coin, m_price, "convergence")

        # Exit: stale
        if in_pos:
            ot = _position_open_time.get(coin, 0)
            if ot and now_ts - ot > STALE_TIMEOUT:
                _do_close(coin, m_price, f"stale {int(now_ts - ot)}s")

        # Entry (skip if coin not in whitelist)
        if abs(deviation) >= DEV_THRESHOLD and not in_pos:
            if _trading_coins and coin.upper() not in _trading_coins:
                continue
            # Check spread before entering
            ob = _spreads.get(coin)
            if ob is None:
                ob = get_orderbook_summary(f"{coin}_USDT")
                if ob is not None:
                    _spreads[coin] = ob
            spread_pct = ob.get("spread_pct", 999) if ob else None
            if spread_pct is not None and spread_pct > MAX_SPREAD_PCT:
                print(f"[TRADE] SKIP {coin}: спред {spread_pct:.2f}% > {MAX_SPREAD_PCT}%")
                continue

            sym = f"{coin}_USDT"
            vol = calc_volume(sym, TRADE_USDT, m_price)
            try:
                set_leverage(sym, LEVERAGE)
                side = 1 if deviation > 0 else 3
                label = "LONG" if deviation > 0 else "SHORT"
                resp = submit_order(sym, side, vol, m_price, leverage=LEVERAGE)
                if resp.get("success"):
                    _position_open_time[coin] = time.time()
                    print(f"[TRADE] ENTER {label} {coin} @ {m_price:.4f}")
            except Exception as e:
                print(f"[TRADE] {coin} error: {e}")

    # Cleanup stale open_time entries
    current_open = {p["symbol"] for p in _cache.get("positions", []) if p.get("status") == "open"}
    for sym in list(_position_open_time.keys()):
        if sym not in current_open:
            del _position_open_time[sym]


def _find_position(coin: str):
    for p in _cache.get("positions", []):
        if p["symbol"] == coin and p.get("status") == "open":
            return True, p
    return False, None


def _do_close(coin: str, price: float, reason: str):
    global _trade_stats
    try:
        raw = get_open_positions()
        if not (raw.get("success") and raw.get("data")):
            return
        for p in raw["data"]:
            if p["symbol"].replace("_USDT", "") == coin and float(p.get("holdVol", 0)) > 0:
                close_side = 4 if p.get("positionType") == 1 else 2
                side_str = "LONG" if p.get("positionType") == 1 else "SHORT"
                entry_price = float(p.get("holdAvgPrice", 0))
                volume = float(p.get("holdVol", 0))
                pnl = float(p.get("unrealized", 0))
                pnl_percent = ((price - entry_price) / entry_price * 100) if side_str == "LONG" else ((entry_price - price) / entry_price * 100)
                opened_ts = _position_open_time.get(coin, 0)

                close_position(
                    symbol=p["symbol"],
                    side=close_side,
                    vol=volume,
                    price=price,
                    position_id=p["positionId"],
                )

                _trade_stats["total"] += 1
                if pnl >= 0:
                    _trade_stats["wins"] += 1
                else:
                    _trade_stats["losses"] += 1
                print(f"[TRADE] CLOSE {coin} — {reason} PnL={pnl:+.2f}")

                db.save_trade(
                    symbol=coin,
                    side=side_str,
                    entry_price=entry_price,
                    exit_price=price,
                    volume=volume,
                    pnl=pnl,
                    pnl_percent=pnl_percent,
                    reason=reason,
                    opened_at=opened_ts,
                )
                break
    except Exception as e:
        print(f"[TRADE] CLOSE {coin} error: {e}")


def update_cache():
    global _cache
    coins = []
    _coins_loaded = False

    while True:
        try:
            if not _coins_loaded:
                try:
                    coins = load_coins()
                    _coins_loaded = True
                    print(f"[CACHE] Завантажено {len(coins)} 0-комісійних монет")
                except Exception as e:
                    print(f"[CACHE] Помилка завантаження монет: {e}")
            mexc_prices = fetch_mexc_prices(coins)
            binance_prices = fetch_binance_prices(coins)

            # Bot heartbeat
            bot_running = False
            hb = Path("bot_heartbeat.txt")
            if hb.exists():
                try:
                    bot_running = time.time() - hb.stat().st_mtime < 10
                except Exception:
                    pass

            # MEXC account
            account = {"equity": 0, "balance": 0, "available": 0, "day_pnl": 0}
            try:
                asset = get_account_asset()
                if asset.get("success"):
                    d = asset["data"]
                    account["equity"] = float(d.get("equity", 0))
                    account["balance"] = float(d.get("cashBalance", 0))
                    account["available"] = float(d.get("availableBalance", 0))
                    account["day_pnl"] = float(d.get("unrealized", 0))
            except Exception:
                pass

            # MEXC positions
            positions_data = []
            total_pnl = 0.0
            try:
                pos = get_open_positions()
                if pos.get("success") and pos.get("data"):
                    for p in pos["data"]:
                        if float(p.get("holdVol", 0)) <= 0:
                            continue
                        sym = p["symbol"].replace("_USDT", "")
                        entry = float(p.get("holdAvgPrice", 0))
                        cur = mexc_prices.get(sym, 0) or float(p.get("markPrice", 0))
                        side = "LONG" if p.get("positionType") == 1 else "SHORT"
                        pnl_percent = ((cur - entry) / entry * 100) if side == "LONG" else ((entry - cur) / entry * 100)
                        pnl_usd = float(p.get("unrealized", 0))
                        total_pnl += pnl_usd
                        ot = _position_open_time.get(sym, 0)
                        positions_data.append({
                            "symbol": sym,
                            "side": side,
                            "status": "open",
                            "entry_price": entry,
                            "current_price": cur,
                            "pnl": round(pnl_usd, 2),
                            "pnl_percent": round(pnl_percent, 2),
                            "open_time": datetime.fromtimestamp(ot).strftime("%H:%M:%S") if ot else "",
                            "age": round(time.time() - ot) if ot else 0,
                            "volume": float(p.get("holdVol", 0)),
                        })
            except Exception:
                pass

            # Coins comparison + price history
            coins_data = []
            for coin in coins:
                b = binance_prices.get(f"{coin}USDT")
                m = mexc_prices.get(coin)
                deviation = round(((b or 0) - (m or 0)) / (m or 1) * 100, 3) if b and m else 0
                in_pos = any(p["symbol"] == coin for p in positions_data)
                ob = _spreads.get(coin)
                coins_data.append({
                    "symbol": coin,
                    "binance": round(b, 4) if b else None,
                    "mexc": round(m, 4) if m else None,
                    "deviation": deviation,
                    "in_position": in_pos,
                    "bid": ob["bid"] if ob else None,
                    "ask": ob["ask"] if ob else None,
                    "spread_pct": ob["spread_pct"] if ob else None,
                    "spread_amount": ob["spread_amount"] if ob else None,
                    "bid_qty": ob["bid_qty"] if ob else None,
                    "ask_qty": ob["ask_qty"] if ob else None,
                })
                if b and m:
                    if coin not in _price_history:
                        _price_history[coin] = deque(maxlen=MAX_HISTORY)
                    _price_history[coin].append({
                        "ts": time.time(),
                        "binance": b,
                        "mexc": m,
                        "deviation": deviation,
                    })

            # Batch refresh spreads (20 coins per cycle, all coins every ~10 cycles)
            global _spread_cycle
            _spread_cycle += 1
            if coins:
                n = len(coins)
                start = (_spread_cycle * 20) % n
                batch = [coins[(start + i) % n] for i in range(min(20, n))]
                for c in batch:
                    try:
                        ob = get_orderbook_summary(f"{c}_USDT")
                        if ob is not None:
                            _spreads[c] = ob
                    except Exception:
                        pass

            # Run trading if enabled
            if _trading_enabled:
                run_trading(mexc_prices, binance_prices, coins)

            _cache = {
                "bot_status": "running" if bot_running else "stopped",
                "trading": _trading_enabled,
                "account": account,
                "positions": positions_data,
                "total_pnl": round(total_pnl, 2),
                "total_trades": _trade_stats["total"],
                "wins": _trade_stats["wins"],
                "losses": _trade_stats["losses"],
                "coins": coins_data,
                "mexc_prices": mexc_prices,
                "trading_coins": _trading_coins,
                "updated_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
            }

        except Exception as e:
            print(f"[CACHE] {e}")
        time.sleep(POLL_INTERVAL)


app = FastAPI(title="CryptoBot v2.0")

_HERE = Path(__file__).parent
_LIVE_HTML = (_HERE / "templates" / "live_dashboard.html").read_text(encoding="utf-8")


@app.on_event("startup")
def start_updater():
    global _updater_thread
    try:
        db.init_db()
    except Exception as e:
        print(f"[DB] Не вдалось під'єднатись до PostgreSQL: {e}. Історія угод недоступна.")
    if _updater_thread and _updater_thread.is_alive():
        return
    _updater_thread = threading.Thread(target=update_cache, daemon=True)
    _updater_thread.start()


@app.get("/")
async def index():
    return Response(_LIVE_HTML, media_type="text/html")


@app.get("/api/live")
async def api_live():
    return JSONResponse(_cache)


@app.post("/api/emergency_stop")
async def emergency_stop():
    global _trading_enabled
    _trading_enabled = False
    return JSONResponse({"success": True, "message": "Торгівлю зупинено"})


@app.post("/api/trading/start")
async def trading_start():
    global _trading_enabled
    if not is_auth_configured():
        return JSONResponse({"success": False, "error": "WEB токен або API ключі не налаштовані. Перевір .env"})
    _trading_enabled = True
    print("[DASHBOARD] Торгівлю запущено з дашборду")
    return JSONResponse({"success": True, "message": "Торгівлю запущено"})


@app.post("/api/trading/stop")
async def trading_stop():
    global _trading_enabled
    _trading_enabled = False
    print("[DASHBOARD] Торгівлю зупинено з дашборду")
    return JSONResponse({"success": True, "message": "Торгівлю зупинено"})


CLOSE_THRESHOLD_PCT = 0.02


@app.get("/api/coin_history/{symbol}")
async def coin_history(symbol: str):
    symbol = symbol.upper()
    history = list(_price_history.get(symbol, []))
    if not history:
        return JSONResponse({"symbol": symbol, "history": [], "stats": {}})

    cutoff = time.time() - 3600
    recent = [h for h in history if h["ts"] >= cutoff]

    convergences = 0
    prev_diverged = True
    for h in recent:
        diverged = abs(h["deviation"]) >= CLOSE_THRESHOLD_PCT
        if not diverged and prev_diverged:
            convergences += 1
        prev_diverged = diverged

    max_dev = max((abs(h["deviation"]) for h in recent), default=0)
    avg_interval = round(3600 / convergences, 1) if convergences > 0 else 0

    return JSONResponse({
        "symbol": symbol,
        "history": history[-900:],
        "stats": {
            "convergences": convergences,
            "avg_interval": avg_interval,
            "max_deviation": round(max_dev, 3),
            "current_deviation": round(history[-1]["deviation"], 3),
        },
    })


@app.post("/api/close_position")
async def api_close_position(req: Request):
    body = await req.json()
    symbol = body.get("symbol", "")
    if not symbol:
        return JSONResponse({"success": False, "error": "symbol required"})
    try:
        pos_list = get_open_positions()
        if not pos_list.get("success"):
            return JSONResponse({"success": False, "error": "Cannot fetch positions"})
        for p in pos_list.get("data", []):
            sym = p["symbol"].replace("_USDT", "")
            if sym == symbol and float(p.get("holdVol", 0)) > 0:
                close_side = 4 if p.get("positionType") == 1 else 2
                close_position(
                    symbol=p["symbol"],
                    side=close_side,
                    vol=float(p["holdVol"]),
                    price=float(p.get("markPrice", 0)),
                    position_id=p["positionId"],
                )
                return JSONResponse({"success": True, "message": f"{symbol} closed"})
        return JSONResponse({"success": False, "error": "Position not found"})
    except Exception as e:
        return JSONResponse({"success": False, "error": str(e)})


@app.get("/api/trade_history")
async def api_trade_history(limit: int = 100):
    trades = db.get_trade_history(limit=min(limit, 500))
    return JSONResponse(trades)


@app.get("/api/trading_coins")
async def api_get_trading_coins():
    return JSONResponse({"coins": _trading_coins})


@app.post("/api/trading_coins")
async def api_set_trading_coins(req: Request):
    global _trading_coins
    body = await req.json()
    coins = [c.upper().strip() for c in body.get("coins", []) if c.strip()]
    _trading_coins = coins
    save_trading_coins(coins)
    print(f"[CONFIG] Торгові монети оновлено: {len(coins)} шт.")
    return JSONResponse({"success": True, "coins": _trading_coins})


if __name__ == "__main__":
    print("CryptoBot v2.0 Live Dashboard: http://localhost:5000")
    uvicorn.run("web_dashboard:app", host="0.0.0.0", port=5000, log_level="warning", reload=True)
