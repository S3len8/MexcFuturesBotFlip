import os
import time
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from fastapi import FastAPI
from fastapi.responses import JSONResponse, Response
import uvicorn
import requests

from coins import COINS, binance_symbol, mexc_symbol
from paper_trading import PaperAccount, MARGIN_PER_TRADE, LEVERAGE
from mexc_client import (get_ticker as mx_ticker,
                          get_open_positions as mx_positions,
                          get_account_asset as mx_asset)

BINANCE_API = "https://fapi.binance.com"
DEV_THRESHOLD = 0.001
CLOSE_THRESHOLD = 0.0002
POLL_INTERVAL = 2.0

paper = PaperAccount()
cache = {"paper": {}, "mexc": {}, "coins": [], "time": ""}
_updater_thread: threading.Thread | None = None


def fetch_binance_prices() -> dict:
    symbols = [binance_symbol(c) for c in COINS]
    r = requests.get(f"{BINANCE_API}/fapi/v1/ticker/price",
                     params={"symbols": f"[{','.join(symbols)}]"})
    r.raise_for_status()
    return {item["symbol"]: float(item["price"]) for item in r.json()}


def fetch_mexc_prices() -> dict:
    result = {}
    for coin in COINS:
        try:
            t = mx_ticker(mexc_symbol(coin))
            result[coin] = float(t["data"]["lastPrice"])
        except Exception:
            pass
    return result


def check_close(mexc: dict, binance: dict):
    for coin in list(paper.open_positions.keys()):
        b = binance.get(binance_symbol(coin))
        m = mexc.get(coin)
        if not b or not m:
            continue
        if abs((b - m) / m) < CLOSE_THRESHOLD:
            paper.close_position(coin, m, "convergence")


def check_open(mexc: dict, binance: dict):
    for coin in COINS:
        b = binance.get(binance_symbol(coin))
        m = mexc.get(coin)
        if not b or not m:
            continue
        if coin in paper.open_positions:
            continue
        if paper.available_margin < MARGIN_PER_TRADE:
            continue
        dev = (b - m) / m
        if dev >= DEV_THRESHOLD:
            paper.open_long(coin, m)
        elif dev <= -DEV_THRESHOLD:
            paper.open_short(coin, m)


def update_cache():
    global cache
    while True:
        try:
            binance_prices = fetch_binance_prices()
            mexc_prices = fetch_mexc_prices()

            paper.update_prices(mexc_prices)
            paper.close_stale_positions(mexc_prices)
            check_close(mexc_prices, binance_prices)
            check_open(mexc_prices, binance_prices)

            now_ts = time.time()
            positions_data = {}
            for sym, pos in paper.open_positions.items():
                stale_secs = now_ts - pos.open_time
                positions_data[sym] = {
                    "side": pos.side, "entry_price": pos.entry_price,
                    "margin": pos.margin, "leverage": pos.leverage,
                    "volume": pos.volume, "stale_secs": round(stale_secs),
                }

            trades_data = []
            for t in paper.trade_history[-50:]:
                trades_data.append({
                    "symbol": t.symbol, "side": t.side,
                    "entry_price": t.entry_price, "exit_price": t.exit_price,
                    "pnl": round(t.pnl, 2) if t.pnl else 0,
                    "margin": t.margin, "reason": t.reason,
                    "close_time": t.close_time,
                })

            cache["paper"] = {
                "balance": round(paper.balance, 2),
                "equity": round(paper.equity, 2),
                "margin_used": round(paper.margin_used, 2),
                "available_margin": round(paper.available_margin, 2),
                "total_trades": paper.total_trades,
                "wins": paper.wins,
                "losses": paper.losses,
                "open_positions": positions_data,
                "trades": trades_data,
                "mexc_prices": {c: p for c, p in mexc_prices.items()},
            }

            mexc_mode = "DEMO" if os.getenv("MEXC_DEMO", "false").lower() == "true" else "LIVE"
            mexc_data = {"mode": mexc_mode, "positions": [], "cash_balance": 0, "equity": 0, "available": 0}
            try:
                asset = mx_asset()
                if asset.get("success"):
                    d = asset["data"]
                    mexc_data["cash_balance"] = float(d.get("cashBalance", 0))
                    mexc_data["equity"] = float(d.get("equity", 0))
                    mexc_data["available"] = float(d.get("availableBalance", 0))
            except Exception:
                pass
            try:
                pos = mx_positions()
                if pos.get("success") and pos.get("data"):
                    mexc_data["positions"] = [
                        {
                            "symbol": p["symbol"],
                            "positionType": p.get("positionType"),
                            "holdVol": p.get("holdVol"),
                            "holdAvgPrice": float(p.get("holdAvgPrice", 0)),
                            "liquidatePrice": float(p.get("liquidatePrice", 0)),
                            "unrealized": float(p.get("unrealized", 0)),
                            "oim": float(p.get("oim", 0)),
                            "leverage": p.get("leverage"),
                        }
                        for p in pos["data"] if float(p.get("holdVol", 0)) > 0
                    ]
            except Exception:
                pass
            cache["mexc"] = mexc_data

            coins_data = []
            for i, coin in enumerate(COINS, 1):
                b = binance_prices.get(binance_symbol(coin))
                m = mexc_prices.get(coin)
                deviation = round(((b or 0) - (m or 0)) / (m or 1) * 100, 3) if b and m else 0
                paper_side = paper.open_positions[coin].side if coin in paper.open_positions else None
                coins_data.append({
                    "idx": i, "symbol": coin,
                    "binance": round(b, 4) if b else None,
                    "mexc": round(m, 4) if m else None,
                    "deviation": deviation,
                    "paper_side": paper_side,
                })
            cache["coins"] = coins_data
            cache["time"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
            cache["threshold"] = round(DEV_THRESHOLD * 100, 1)

        except Exception as e:
            print(f"[CACHE] {e}")
        time.sleep(POLL_INTERVAL)


app = FastAPI(title="Arbitrage Dashboard")

_HERE = Path(__file__).parent
_HTML_CONTENT = (_HERE / "templates" / "dashboard.html").read_text(encoding="utf-8")


@app.on_event("startup")
def start_updater():
    global _updater_thread
    if _updater_thread and _updater_thread.is_alive():
        return
    _updater_thread = threading.Thread(target=update_cache, daemon=True)
    _updater_thread.start()


@app.get("/")
async def index():
    return Response(_HTML_CONTENT, media_type="text/html")


@app.get("/api/data")
async def api_data():
    return JSONResponse(cache)


if __name__ == "__main__":
    print("Dashboard: http://localhost:5000")
    uvicorn.run("web_dashboard:app", host="0.0.0.0", port=5000, log_level="warning", reload=True)
