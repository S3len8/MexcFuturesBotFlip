import time
import json
import threading
import functools
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
import uvicorn
import requests

from api.mexc import (get_ticker, get_open_positions, get_account_asset,
                       get_zero_fee_symbols, get_orderbook_summary,
                       get_all_tickers,
                       close_position, submit_order, set_leverage,
                       calc_volume, get_max_leverage, has_api_keys,
                       is_auth_configured, MEXC_DEMO)
import db

BINANCE_API = "https://fapi.binance.com"
POLL_INTERVAL = 2.0
DEV_THRESHOLD = 0.001
CLOSE_THRESHOLD = 0.0002
STALE_TIMEOUT = 15
MAX_SPREAD_PCT = 0.5
SPREAD_REFRESH_INTERVAL = 10

TRADING_COINS_FILE = Path(__file__).parent / "trading_coins.json"
SETTINGS_FILE = Path(__file__).parent / "settings.json"


def _load_json(path: Path, default):
    try:
        if path.exists():
            import json
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return default


def _save_json(path: Path, data):
    import json
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


def load_trading_coins() -> list[str]:
    data = _load_json(TRADING_COINS_FILE, [])
    if isinstance(data, list):
        return [c.upper() for c in data]
    return []


def save_trading_coins(coins: list[str]):
    _save_json(TRADING_COINS_FILE, [c.upper() for c in coins])


DEFAULT_SETTINGS = {
    "margin_fraction": 0.25,
    "target_leverage": 50,
    "max_trades_per_day": 100,
}


def load_settings() -> dict:
    data = _load_json(SETTINGS_FILE, {})
    merged = dict(DEFAULT_SETTINGS)
    merged.update(data)
    return merged


def save_settings(s: dict):
    merged = dict(DEFAULT_SETTINGS)
    merged.update(s)
    _save_json(SETTINGS_FILE, merged)


_trading_coins = load_trading_coins()
_settings = load_settings()
_daily_trades = 0
_daily_trades_date = datetime.now(timezone.utc).date()


NON_CRYPTO = {
    "SPX500", "NAS100", "JP225", "US30",
    "USOIL", "UKOIL", "NGAS", "HK50", "XLE", "SOXX", "EWJ", "EWY",
    "COPPER", "ALUMINUM", "ZINC", "NICKEL", "LEAD", "XPD", "XPT",
}


SYMBOL_MAP = {"TONCOIN": "TON"}
MEXC_NAME = {v: k for k, v in SYMBOL_MAP.items()}

def _canonical(name: str) -> str:
    return SYMBOL_MAP.get(name, name)

def _mexc_name(name: str) -> str:
    return MEXC_NAME.get(name, name)

def load_coins():
    raw = get_zero_fee_symbols()
    all_coins = sorted([s.replace("_USDT", "") for s in raw], key=lambda x: x)
    return [c for c in all_coins if not c.upper().endswith("STOCK") and c.upper() not in NON_CRYPTO]


def setup_leverage_for_coins():
    target = _settings.get("target_leverage", 50)
    coins = []
    try:
        coins = load_coins()
    except Exception:
        print("[LEV] Не вдалося завантажити монети")
        return
    ok = 0
    fail = 0
    for coin in coins:
        try:
            sym = f"{coin}_USDT"
            max_lev = get_max_leverage(sym)
            lev = min(target, max_lev)
            if lev < 1:
                lev = 1
            resp = set_leverage(sym, lev)
            if resp.get("success"):
                ok += 1
            else:
                msg = resp.get('msg', resp.get('message', 'невідомо'))
                if fail < 5:
                    print(f"[LEV] FAIL {sym}: {msg}")
                fail += 1
        except Exception as e:
            if fail < 5:
                print(f"[LEV] ERROR {coin}: {e}")
            fail += 1
        time.sleep(1.1)
    print(f"[LEV] Плече встановлено: {ok} OK, {fail} FAIL (ціль={target}x)")


_leverage_setup_done = False
_leverage_setup_lock = threading.Lock()

def _bg_setup_leverage():
    global _leverage_setup_done
    if _leverage_setup_done:
        return
    if not _leverage_setup_lock.acquire(blocking=False):
        return
    try:
        setup_leverage_for_coins()
        _leverage_setup_done = True
    finally:
        _leverage_setup_lock.release()

_position_entry: dict[str, dict] = {}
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
    syms = [f"{_canonical(s)}USDT" for s in symbols]
    try:
        r = requests.get(f"{BINANCE_API}/fapi/v1/ticker/price",
                         params={"symbols": json.dumps(syms)}, timeout=10)
        r.raise_for_status()
        return {item["symbol"]: float(item["price"]) for item in r.json()}
    except Exception:
        return {}


_mexc_ticker_fallback = False
_mexc_ticker_logged = False

def fetch_mexc_prices(symbols: list[str]) -> dict:
    global _mexc_ticker_fallback, _mexc_ticker_logged
    if not _mexc_ticker_fallback:
        try:
            all_prices = get_all_tickers()
            found = len([c for c in symbols if c in all_prices])
            if not _mexc_ticker_logged:
                print(f"[TICKER] Batch отримав {len(all_prices)} всього, {found} з {len(symbols)} наших монет")
                _mexc_ticker_logged = True
            if found > 0:
                return {c: all_prices[c] for c in symbols if c in all_prices}
            print("[TICKER] Batch повернув 0 співпадінь — перемикаюсь на fallback")
        except Exception as e:
            print(f"[TICKER] Batch помилка: {e} — перемикаюсь на fallback")
            _mexc_ticker_fallback = True
    # fallback: concurrent per-symbol requests (з таймаутом 5с на символ)
    result = {}
    with ThreadPoolExecutor(max_workers=30) as pool:
        def _fetch_one(c):
            try:
                return c, float(get_ticker(f"{c}_USDT")["data"]["lastPrice"])
            except Exception:
                return c, None
        fut = {pool.submit(_fetch_one, c): c for c in symbols}
        for f in as_completed(fut):
            try:
                _, price = f.result(timeout=6)
                if price is not None:
                    result[fut[f]] = price
            except Exception:
                pass
    if not _mexc_ticker_logged:
        print(f"[TICKER] Fallback отримав {len(result)} цін з {len(symbols)}")
        _mexc_ticker_logged = True
    return result


def run_trading(mexc: dict, binance: dict, coins: list[str], pos_set: set[str], account: dict):
    global _trade_stats, _position_open_time, _spreads, _daily_trades, _daily_trades_date
    now_ts = time.time()

    # Daily trade limit
    today = datetime.now(timezone.utc).date()
    if today != _daily_trades_date:
        _daily_trades = 0
        _daily_trades_date = today

    s = _settings
    margin_fraction = s.get("margin_fraction", 0.25)
    target_leverage = s.get("target_leverage", 50)
    max_trades = s.get("max_trades_per_day", 100)

    missing_prices = 0
    for coin in coins:
        m_price = mexc.get(coin)
        b_price = binance.get(f"{_canonical(coin)}USDT")
        if not m_price or not b_price:
            missing_prices += 1
            continue

        deviation = (b_price - m_price) / m_price
        dev_pct = deviation * 100
        in_pos = coin in pos_set

        if in_pos:
            ot = _position_open_time.get(coin, 0)
            age = now_ts - ot if ot else 0
            conv_ready = abs(deviation) < CLOSE_THRESHOLD
            stale_ready = ot and age > STALE_TIMEOUT
            if conv_ready or stale_ready:
                reason = "convergence" if conv_ready else f"stale {age:.0f}s"
                print(f"[EXIT] {coin}: dev={dev_pct:+.4f}% age={age:.0f}s MEXC={m_price} BINANCE={b_price} -> {reason}")
                _do_close(coin, m_price, b_price, reason)

        if abs(deviation) >= DEV_THRESHOLD and not in_pos:
            if _trading_coins and coin.upper() not in _trading_coins and _canonical(coin).upper() not in _trading_coins:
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
            equity = account.get("equity", 0)
            if equity <= 0:
                print(f"[TRADE] SKIP {coin}: balance = 0 — онови MEXC_AUTH_TOKEN в .env")
                continue
            if _daily_trades >= max_trades:
                print(f"[TRADE] SKIP {coin}: денний ліміт {max_trades} угод вичерпано")
                continue
            margin = equity * margin_fraction
            max_lev = get_max_leverage(sym)
            leverage = min(target_leverage, max_lev)
            if leverage < 1:
                leverage = 1
            position_value = margin * leverage
            vol = calc_volume(sym, position_value, m_price)
            try:
                side = 1 if deviation > 0 else 3
                label = "LONG" if deviation > 0 else "SHORT"
                resp = submit_order(sym, side, vol, m_price, leverage=leverage)
                if resp.get("success"):
                    _position_entry[coin] = {
                        "entry_price": m_price,
                        "entry_binance": b_price,
                        "opened_at": time.time(),
                        "side": label,
                    }
                    _position_open_time[coin] = time.time()
                    _daily_trades += 1
                    print(f"[ENTER] {label} {coin} | dev={dev_pct:+.4f}% | MEXC={m_price:.4f} BINANCE={b_price:.4f} "
                          f"| margin=${margin:.2f} lev={leverage}x vol={vol}")
                else:
                    msg = resp.get('msg', resp.get('message', 'невідома помилка'))
                    print(f"[TRADE] FAIL {label} {coin} | {msg} | код={resp.get('code', '?')} | vol={vol} price={m_price}")
            except Exception as e:
                print(f"[TRADE] ERROR {coin} | exception: {e}")

    if missing_prices:
        print(f"[TRADE] Цикл: {missing_prices}/{len(coins)} монет без ціни (можливо проблема з API)")

    # Cleanup stale open_time entries
    for sym in list(_position_open_time.keys()):
        if sym not in pos_set:
            del _position_open_time[sym]


def _do_close(coin: str, price: float, binance_price: float, reason: str):
    global _trade_stats, _position_entry
    try:
        raw = get_open_positions()
        if not (raw.get("success") and raw.get("data")):
            print(f"[TRADE] CLOSE SKIP {coin} — {reason}: порожня відповідь get_open_positions")
            return
        found = False
        for p in raw["data"]:
            if p["symbol"].replace("_USDT", "") == coin and float(p.get("holdVol", 0)) > 0:
                found = True
                close_side = 4 if p.get("positionType") == 1 else 2
                side_str = "LONG" if p.get("positionType") == 1 else "SHORT"
                entry_price = float(p.get("holdAvgPrice", 0))
                volume = float(p.get("holdVol", 0))
                pnl = float(p.get("unrealized", 0))
                pnl_percent = ((price - entry_price) / entry_price * 100) if side_str == "LONG" else ((entry_price - price) / entry_price * 100)
                opened_ts = _position_open_time.get(coin, 0)

                close_resp = close_position(
                    symbol=p["symbol"],
                    side=close_side,
                    vol=volume,
                    price=price,
                    position_id=p["positionId"],
                )

                if close_resp.get("success"):
                    _trade_stats["total"] += 1
                    if pnl >= 0:
                        _trade_stats["wins"] += 1
                    else:
                        _trade_stats["losses"] += 1
                    time_held = time.time() - opened_ts if opened_ts else 0
                    entry_info = _position_entry.pop(coin, {})
                    e_binance = entry_info.get("entry_binance") or 0
                    print(f"[EXIT] CLOSE {side_str} {coin} | {reason} | "
                          f"MEXC: {entry_price:.4f} -> {price:.4f} | "
                          f"BINANCE: {e_binance:.4f} -> {binance_price:.4f} | "
                          f"dev={((price-entry_price)/entry_price*100):+.4f}% | "
                          f"PnL={pnl:+.2f}$ held={time_held:.0f}s vol={volume}")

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
                        entry_binance_price=e_binance,
                        exit_binance_price=binance_price,
                    )
                else:
                    msg = close_resp.get('msg', close_resp.get('message', 'невідома помилка'))
                    print(f"[TRADE] CLOSE FAIL {coin} — {reason} | {msg} | код={close_resp.get('code', '?')}")
                break
        if not found:
            print(f"[TRADE] CLOSE SKIP {coin} — {reason}: позицію не знайдено серед відкритих")
    except Exception as e:
        print(f"[TRADE] CLOSE ERROR {coin} — {reason} | exception: {e}")


def update_cache():
    global _cache
    coins = []
    _coins_loaded = False
    _last_coin_refresh = 0.0
    COIN_REFRESH_INTERVAL = 86400  # раз на добу

    while True:
        try:
            t0 = time.time()

            if not _coins_loaded or t0 - _last_coin_refresh > COIN_REFRESH_INTERVAL:
                try:
                    coins = load_coins()
                    _coins_loaded = True
                    _last_coin_refresh = t0
                    print(f"[CACHE] Завантажено {len(coins)} 0-комісійних монет")
                except Exception as e:
                    print(f"[CACHE] Помилка завантаження монет: {e}")

            # ── parallel HTTP tasks ──────────────────────────────────────
            mexc_prices = {}
            binance_prices = {}
            account = {"equity": 0, "balance": 0, "available": 0, "day_pnl": 0}
            raw_positions = None

            with ThreadPoolExecutor(max_workers=8) as pool:
                tasks = {
                    pool.submit(fetch_mexc_prices, coins): "mexc",
                    pool.submit(fetch_binance_prices, coins): "binance",
                    pool.submit(get_account_asset): "account",
                    pool.submit(get_open_positions): "positions",
                }
                for f in as_completed(tasks):
                    tag = tasks[f]
                    try:
                        res = f.result()
                        if tag == "mexc":
                            mexc_prices = res
                        elif tag == "binance":
                            binance_prices = res
                        elif tag == "account":
                            if res and res.get("success"):
                                d = res["data"]
                                account = {
                                    "equity": float(d.get("equity", 0)),
                                    "balance": float(d.get("cashBalance", 0)),
                                    "available": float(d.get("availableBalance", 0)),
                                    "day_pnl": float(d.get("unrealized", 0)),
                                }
                            elif res:
                                print(f"[CACHE] Помилка account: {res.get('msg', 'невідома')}")
                            else:
                                print("[CACHE] Помилка account: запит не вдався (перевір MEXC_AUTH_TOKEN)")
                        elif tag == "positions":
                            raw_positions = res
                    except Exception:
                        pass

            # ── heartbeat (bot вважається запущеним, якщо увімкнено торгівлю) ──
            bot_running = _trading_enabled
            if not bot_running:
                hb = Path("bot_heartbeat.txt")
                if hb.exists():
                    try:
                        bot_running = time.time() - hb.stat().st_mtime < 10
                    except Exception:
                        pass

            # ── parse positions ──────────────────────────────────────────
            positions_data = []
            total_pnl = 0.0
            pos_set: set[str] = set()
            if raw_positions and raw_positions.get("success") and raw_positions.get("data"):
                for p in raw_positions["data"]:
                    if float(p.get("holdVol", 0)) <= 0:
                        continue
                    sym = p["symbol"].replace("_USDT", "")
                    entry = float(p.get("holdAvgPrice", 0))
                    cur = mexc_prices.get(sym, 0) or float(p.get("markPrice", 0))
                    side = "LONG" if p.get("positionType") == 1 else "SHORT"
                    pnl_pct = ((cur - entry) / entry * 100) if side == "LONG" else ((entry - cur) / entry * 100)
                    pnl_usd = float(p.get("unrealized", 0))
                    total_pnl += pnl_usd
                    if sym not in _position_open_time:
                        open_ts = float(p.get("openTime", 0)) / 1000
                        _position_open_time[sym] = open_ts if open_ts > 0 else time.time()
                    ot = _position_open_time.get(sym, 0)
                    pos_set.add(sym)
                    positions_data.append({
                        "symbol": sym, "side": side, "status": "open",
                        "entry_price": entry, "current_price": cur,
                        "pnl": round(pnl_usd, 2), "pnl_percent": round(pnl_pct, 2),
                        "open_time": datetime.fromtimestamp(ot).strftime("%Y-%m-%d %H:%M:%S") if ot else "",
                        "age": round(time.time() - ot) if ot else 0,
                        "volume": float(p.get("holdVol", 0)),
                    })

            # ── coins comparison + price history (single pass) ──────────
            now_ts = time.time()
            coins_data = []
            spread_priority: list[str] = []
            SPREAD_BUDGET = 20

            for coin in coins:
                b = binance_prices.get(f"{_canonical(coin)}USDT")
                m = mexc_prices.get(coin)
                if b and m:
                    dev_val = (b - m) / m * 100
                    deviation = round(dev_val, 3)
                    in_pos = coin in pos_set
                    if abs(dev_val) >= 0.05 or in_pos:
                        spread_priority.append(coin)
                    # price history
                    if coin not in _price_history:
                        _price_history[coin] = deque(maxlen=MAX_HISTORY)
                    _price_history[coin].append({"ts": now_ts, "binance": b, "mexc": m, "deviation": deviation})
                else:
                    deviation = 0
                    in_pos = coin in pos_set

                ob = _spreads.get(coin)
                coins_data.append({
                    "symbol": _canonical(coin),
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

            # ── batch spread refresh ─────────────────────────────────────
            global _spread_cycle
            _spread_cycle += 1
            if len(spread_priority) < SPREAD_BUDGET and coins:
                n = len(coins)
                start = (_spread_cycle * SPREAD_BUDGET) % n
                for i in range(SPREAD_BUDGET - len(spread_priority)):
                    c = coins[(start + i) % n]
                    if c not in spread_priority:
                        spread_priority.append(c)
            if spread_priority:
                with ThreadPoolExecutor(max_workers=SPREAD_BUDGET) as pool:
                    fut = {pool.submit(get_orderbook_summary, f"{c}_USDT"): c for c in spread_priority}
                    for f in as_completed(fut):
                        try:
                            ob = f.result()
                            if ob is not None:
                                _spreads[fut[f]] = ob
                        except Exception:
                            pass

            # ── run trading if enabled ───────────────────────────────────
            if _trading_enabled:
                if not hasattr(update_cache, "_diag_cycle"):
                    update_cache._diag_cycle = 0
                update_cache._diag_cycle += 1
                if update_cache._diag_cycle % 5 == 0:
                    dev_coins = sum(1 for c in coins if abs(
                        ((binance_prices.get(f"{_canonical(c)}USDT") or 0) - (mexc_prices.get(c) or 0)) / (mexc_prices.get(c) or 1)
                    ) >= DEV_THRESHOLD)
                    lines = [f"[DIAG] Цикл #{update_cache._diag_cycle}: equity=${account.get('equity', 0):.2f}, "
                             f"dev≥0.1%: {dev_coins}, в позиції: {len(pos_set)}"]
                    if pos_set:
                        for c in sorted(pos_set):
                            mp = mexc_prices.get(c, 0)
                            bp = binance_prices.get(f"{_canonical(c)}USDT", 0)
                            d = ((bp - mp) / mp * 100) if mp else 0
                            ot = _position_open_time.get(c, 0)
                            age = time.time() - ot if ot else 0
                            lines.append(f"  {c}: dev={d:+.4f}% age={age:.0f}s MEXC={mp} BINANCE={bp}")
                    for l in lines:
                        print(l)
                run_trading(mexc_prices, binance_prices, coins, pos_set, account)

            # ── publish cache ────────────────────────────────────────────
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
                "daily_trades": _daily_trades,
                "settings": _settings,
                "updated_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
            }

            elapsed = time.time() - t0
            time.sleep(max(0.1, POLL_INTERVAL - elapsed))
        except Exception as e:
            print(f"[CACHE] {e}")
            time.sleep(POLL_INTERVAL)


app = FastAPI(title="CryptoBot v2.0")

_HERE = Path(__file__).parent
_LIVE_HTML = (_HERE / "templates" / "live_dashboard.html").read_text(encoding="utf-8")


@app.on_event("startup")
def start_updater():
    global _updater_thread
    if is_auth_configured():
        print(f"[DASHBOARD] MEXC_AUTH_TOKEN знайдено, авторизація через Web ID (куки)")
    else:
        print(f"[DASHBOARD] УВАГА: MEXC_AUTH_TOKEN не знайдено! Торгівля недоступна. Онови .env")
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
    # Підміняємо статус прямо в кеші, щоб кнопка реагувала миттєво
    c = dict(_cache)
    c["trading"] = _trading_enabled
    if _trading_enabled:
        c["bot_status"] = "running"
    return JSONResponse(c)


@app.post("/api/emergency_stop")
async def emergency_stop():
    global _trading_enabled, _leverage_setup_done
    _trading_enabled = False
    _leverage_setup_done = False
    _cache["trading"] = False
    _cache["bot_status"] = "stopped"
    return JSONResponse({"success": True, "message": "Торгівлю зупинено"})


@app.post("/api/trading/start")
async def trading_start():
    global _trading_enabled
    if not is_auth_configured():
        print("[DASHBOARD] Торгівлю не запущено — MEXC_AUTH_TOKEN не налаштовано")
        return JSONResponse({"success": False, "error": "MEXC_AUTH_TOKEN не налаштований. Перевір .env"})
    # Встановлюємо плече у фоні — не блокуємо відповідь
    threading.Thread(target=_bg_setup_leverage, daemon=True).start()
    _trading_enabled = True
    _cache["trading"] = True
    _cache["bot_status"] = "running"
    print("[DASHBOARD] Торгівлю запущено з дашборду")
    return JSONResponse({"success": True, "message": "Торгівлю запущено"})


@app.post("/api/trading/stop")
async def trading_stop():
    global _trading_enabled, _leverage_setup_done
    _trading_enabled = False
    _leverage_setup_done = False
    _cache["trading"] = False
    _cache["bot_status"] = "stopped"
    print("[DASHBOARD] Торгівлю зупинено з дашборду")
    return JSONResponse({"success": True, "message": "Торгівлю зупинено"})


CLOSE_THRESHOLD_PCT = 0.02


@app.get("/api/coin_history/{symbol}")
async def coin_history(symbol: str):
    symbol = symbol.upper()
    key = _mexc_name(symbol)
    history = list(_price_history.get(key, []))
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
            print(f"[DASHBOARD] Ручне закриття {symbol} — помилка отримання позицій: {pos_list.get('msg', pos_list.get('message', 'невідомо'))}")
            return JSONResponse({"success": False, "error": "Cannot fetch positions"})
        for p in pos_list.get("data", []):
            sym = p["symbol"].replace("_USDT", "")
            if sym == symbol and float(p.get("holdVol", 0)) > 0:
                close_side = 4 if p.get("positionType") == 1 else 2
                close_resp = close_position(
                    symbol=p["symbol"],
                    side=close_side,
                    vol=float(p["holdVol"]),
                    price=float(p.get("markPrice", 0)),
                    position_id=p["positionId"],
                )
                if close_resp.get("success"):
                    print(f"[DASHBOARD] Ручне закриття {symbol} — успішно")
                    return JSONResponse({"success": True, "message": f"{symbol} closed"})
                else:
                    msg = close_resp.get('msg', close_resp.get('message', 'помилка'))
                    print(f"[DASHBOARD] Ручне закриття {symbol} — невдало: {msg}")
                    return JSONResponse({"success": False, "error": msg})
        print(f"[DASHBOARD] Ручне закриття {symbol} — позицію не знайдено")
        return JSONResponse({"success": False, "error": "Position not found"})
    except Exception as e:
        print(f"[DASHBOARD] Ручне закриття {symbol} — exception: {e}")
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


@app.get("/api/settings")
async def api_get_settings():
    return JSONResponse(_settings)


@app.post("/api/settings")
async def api_set_settings(req: Request):
    global _settings
    body = await req.json()
    merged = dict(DEFAULT_SETTINGS)
    merged.update(body)
    _settings = merged
    save_settings(merged)
    print(f"[CONFIG] Налаштування оновлено")
    return JSONResponse({"success": True, "settings": _settings})


if __name__ == "__main__":
    mode = "DEMO (testnet)" if MEXC_DEMO else "LIVE (реальний)"
    auth = "ТОКЕН НАЛАШТОВАНО" if is_auth_configured() else "ТОКЕН ВІДСУТНІЙ — торгівля недоступна"
    print(f"CryptoBot v2.0 Live Dashboard: http://localhost:5000  |  {mode}  |  {auth}")
    uvicorn.run("web_dashboard:app", host="0.0.0.0", port=5000, log_level="warning", reload=False)
