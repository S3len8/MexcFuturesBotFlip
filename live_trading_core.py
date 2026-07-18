import time
import asyncio
import threading
import functools
import math
import random
import statistics
import os
import sys
import signal
import subprocess
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, FileResponse
import uvicorn
import aiohttp
import websockets

from bot_session import BOT_SESSION
from utils import json_compat as json
from utils.logging_config import get_logger, log_print
from api.mexc import (get_ticker, get_open_positions, get_account_asset,
                       get_zero_fee_symbols, get_orderbook_summary,
                       get_all_tickers,
                       close_position, submit_order, set_leverage,
                       calc_volume, get_max_leverage, get_order_info,
                       get_historical_positions, get_contract_size, get_depth,
                       is_auth_configured, MEXC_DEMO, WEB_TOKEN,
                       get_open_positions_async, get_account_asset_async,
                       get_zero_fee_symbols_async, get_orderbook_summary_async,
                       get_all_tickers_async, get_ticker_async,
                       close_position_async, cancel_all_orders_async, cancel_orders_async,
                       submit_order_async, set_leverage_async,
                       get_max_leverage_async, get_order_info_async,
                       get_historical_positions_async, get_contract_size_async)
from exchange.binance import (
    fetch_prices_async as fetch_binance_prices_async,
    fetch_tick_sizes_async as fetch_binance_tick_sizes_async,
)
import db
from bot.paper_trading import PaperAccount, MARGIN_PER_TRADE, LEVERAGE, INITIAL_BALANCE

logger = get_logger(__name__)
print = functools.partial(log_print, logger)

APP_STARTED_AT = time.time()
BINANCE_API = "https://fapi.binance.com"
POLL_INTERVAL = 1.0
FAST_SIGNAL_INTERVAL = 0.02
ENTRY_THRESHOLDS = {
    "GRAM": 0.0003,
    "ASTER": 0.0003,  # 0.03% — 87.3% winrate, ~200 сделок/день
    "TAO": 0.0008,    # stricter: high volume but weaker historical winrate
    "BCH": 0.0010,    # cautious: modest edge in historical export
}
DEFAULT_ENTRY_THRESHOLD = 0.001  # 0.1% для остальных монет
CLOSE_THRESHOLD = 0.0002
STALE_TIMEOUT = 60
EXIT_DECAY_FACTOR = 0.20
MAX_ACTIVE_TRADE_SECONDS = 4.0
POST_CLOSE_SCAN_PAUSE_MIN = 15
POST_CLOSE_SCAN_PAUSE_MAX = 20
MAX_MEXC_TICK_SPREAD_PCT = 0.09
MAX_SPREAD_PCT = MAX_MEXC_TICK_SPREAD_PCT
ENTRY_COMPARE_DECIMALS = 5
PRICE_TICKS = {
    "GRAM": {"mexc": 0.0001, "binance": 0.001},
}
SPREAD_REFRESH_INTERVAL = 10
ORDERBOOK_DEPTH_FRACTION = 0.65
ORDERBOOK_PREFLIGHT_MAX_AGE = 0.5
ORDERBOOK_ENTRY_LEVELS = 20
ZSCORE_WINDOW = 240
ZSCORE_MIN_SAMPLES = 30
ZSCORE_ENTRY_LEVEL = 2.5
TOXIC_FLOW_CONFIRM_PACKETS = 2
TOXIC_FLOW_LEVELS = 2
TOXIC_FLOW_MIN_DEPTH_USDT = 1000.0
MAX_SLIPPAGE_SHARE_OF_EDGE = 0.35
ENTRY_SIGNAL_RESET_RATIO = 0.50
MAX_SUBMIT_ATTEMPTS_PER_MINUTE = 4
MEXC_10014_COOLDOWN_SECONDS = 900
EXIT_RETRY_COOLDOWN_SECONDS = 5
WS_HEARTBEAT_INTERVAL = 10.0
WS_PONG_TIMEOUT = 2.0
WS_STALE_SYMBOL_TIMEOUT = 5.0
WS_CHANNEL_IDLE_TIMEOUT = float(os.getenv("WS_CHANNEL_IDLE_TIMEOUT", "30.0"))
REAL_ENTRY_EDGE_BUFFER_PCT = 0
REAL_GRAM_SHORT_EDGE_BUFFER_PCT = 0
REAL_MIN_CONVERGENCE_PNL_PCT = -0.02
FAST_GUARD_INTERVAL = 0.2
REAL_FAST_STOP_PCT = 0.07
REAL_GRAM_FAST_STOP_PCT = 0.06
REAL_SOFT_STOP_PCT = 0.05
REAL_GRAM_STALE_SOFT_STOP_PCT = 0.035
SIGNAL_COOLDOWN = 20
MAX_OPEN_POSITIONS = 2

TRADING_COINS_FILE = Path(__file__).parent / "trading_coins.json"
SETTINGS_FILE = Path(__file__).parent / "settings.json"
PAPER_LOG_DIR = Path(__file__).parent / "logs_paper_bot"
PAPER2_TRADING_COINS_FILE = PAPER_LOG_DIR / "paper2_trading_coins.json"
PAPER3_TRADING_COINS_FILE = PAPER_LOG_DIR / "paper3_trading_coins.json"
REDIS_LIVE_STATE_KEY = os.getenv("REDIS_LIVE_STATE_KEY", "cryptobot:live_state")
REDIS_CORE_COMMAND_KEY = os.getenv("REDIS_CORE_COMMAND_KEY", "cryptobot:core_command")
CORE_PID_FILE = Path(__file__).parent / "live_trading_core.pid"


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


async def _redis_client():
    import redis.asyncio as redis
    return redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True)


async def _redis_set_json(key: str, payload: dict, ttl: int = 5):
    client = await _redis_client()
    try:
        await client.set(key, json.dumps(payload), ex=ttl)
    finally:
        await client.aclose()


async def _redis_get_json(key: str) -> dict | None:
    client = await _redis_client()
    try:
        raw = await client.get(key)
    finally:
        await client.aclose()
    return json.loads(raw) if raw else None


async def _publish_live_state(payload: dict):
    try:
        await _redis_set_json(REDIS_LIVE_STATE_KEY, payload, ttl=5)
    except Exception as e:
        print(f"[REDIS] live state publish failed: {e}")


async def _read_live_state() -> dict | None:
    try:
        return await _redis_get_json(REDIS_LIVE_STATE_KEY)
    except Exception as e:
        print(f"[REDIS] live state read failed: {e}")
        return None


async def _pop_core_command() -> dict | None:
    client = await _redis_client()
    try:
        raw = await client.get(REDIS_CORE_COMMAND_KEY)
        if raw:
            await client.delete(REDIS_CORE_COMMAND_KEY)
    finally:
        await client.aclose()
    return json.loads(raw) if raw else None


async def _core_command_loop():
    global _trading_enabled
    while True:
        try:
            command = await _pop_core_command()
            action = (command or {}).get("action")
            if action == "pause":
                _trading_enabled = False
                print("[CORE] trading paused by dashboard command")
            elif action == "resume":
                _trading_enabled = True
                print("[CORE] trading resumed by dashboard command")
            elif action == "stop":
                print("[CORE] stop command received")
                raise asyncio.CancelledError
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[CORE] command loop error: {e}")
        await asyncio.sleep(0.2)


def load_trading_coins() -> list[str]:
    data = _load_json(TRADING_COINS_FILE, [])
    if isinstance(data, list):
        return [c.upper() for c in data]
    return []


def save_trading_coins(coins: list[str]):
    _save_json(TRADING_COINS_FILE, [c.upper() for c in coins])


def load_paper2_trading_coins() -> list[str]:
    data = _load_json(PAPER2_TRADING_COINS_FILE, [])
    if isinstance(data, list):
        return [c.upper() for c in data]
    return []


def save_paper2_trading_coins(coins: list[str]):
    _save_json(PAPER2_TRADING_COINS_FILE, [c.upper() for c in coins])


def load_paper3_trading_coins() -> list[str]:
    data = _load_json(PAPER3_TRADING_COINS_FILE, [])
    if isinstance(data, list):
        return [c.upper() for c in data]
    return []


def save_paper3_trading_coins(coins: list[str]):
    _save_json(PAPER3_TRADING_COINS_FILE, [c.upper() for c in coins])


DEFAULT_SETTINGS = {
    "margin_fraction": 0.50,
    "target_leverage": 50,
    "max_trades_per_day": 5000,
    "fee_kill_switch": True,
    "stale_timeout_sec": 60,
    "session_order_limit": 12000,
    "max_orders_per_hour": 60,
    "max_margin_usdt": 12,
    "manual_position_value_enabled": False,
    "manual_position_value_usdt": 0,
    "use_paper2_preset_for_real": False,
    "fetch_trade_coins_only": False,
    "entry_depth_fraction": ORDERBOOK_DEPTH_FRACTION,
    "entry_signal_reset_ratio": ENTRY_SIGNAL_RESET_RATIO,
    "max_submit_attempts_per_minute": MAX_SUBMIT_ATTEMPTS_PER_MINUTE,
    "zscore_window": ZSCORE_WINDOW,
    "zscore_min_samples": ZSCORE_MIN_SAMPLES,
    "zscore_entry_level": ZSCORE_ENTRY_LEVEL,
    "toxic_flow_confirm_packets": TOXIC_FLOW_CONFIRM_PACKETS,
    "toxic_flow_levels": TOXIC_FLOW_LEVELS,
    "toxic_flow_min_depth_usdt": TOXIC_FLOW_MIN_DEPTH_USDT,
    "max_slippage_share_of_edge": MAX_SLIPPAGE_SHARE_OF_EDGE,
    "time_stop_sec": MAX_ACTIVE_TRADE_SECONDS,
}
PAPER2_REAL_PRESET = {
    "margin_fraction": 0.50,
    "target_leverage": 50,
    "max_trades_per_day": 5000,
    "stale_timeout_sec": 60,
    "max_margin_usdt": 12,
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
_paper2_trading_coins = load_paper2_trading_coins()
_paper3_trading_coins = load_paper3_trading_coins()
_settings = load_settings()

PAPER_SETTINGS_FILE = PAPER_LOG_DIR / "paper_settings.json"
PAPER2_DATA_FILE = PAPER_LOG_DIR / "paper2_trades.json"
PAPER3_DATA_FILE = PAPER_LOG_DIR / "paper3_trades.json"
DEFAULT_PAPER_SETTINGS = {
    "margin_per_trade": 5.0,
    "leverage": 50,
    "stop_loss_pct": -5.0,
    "take_profit_pct": 5.0,
    "stale_timeout_sec": 60,
}
PAPER2_SETTINGS = {
    **DEFAULT_PAPER_SETTINGS,
    "name": "paper2_stop_0_1",
    "stop_against_pct": 0.1,
}
PAPER2_OPTIMIZER = {
    "enabled": True,
    "recent_trades": 40,
    "min_trades_for_rating": 6,
    "ban_stop_streak": 3,
    "ban_stop_rate_pct": 25.0,
    "ban_loss_pnl": -1.0,
    "ban_minutes": 45,
    "strong_winrate": 60.0,
    "strong_pnl": 1.0,
    "strong_margin_multiplier": 1.5,
    "weak_margin_multiplier": 0.5,
    "max_margin_usdt": 18.0,
}
REAL_STRATEGY = {
    "name": "paper2_live",
    "stop_against_pct": 0.07,
    "optimizer_enabled": True,
}
PAPER3_SETTINGS = {
    **DEFAULT_PAPER_SETTINGS,
    "name": "paper3_x2_test",
    "stop_against_pct": 0.12,
}
PAPER3_EXPERIMENT = {
    "enabled": True,
    "stop_cooldown_sec": 300,
    "min_signal_strength": 1.2,
    "tao_short_only": True,
    "margin_multipliers": {
        "ADA": 1.5,
        "GRAM": 0.5,
        "SOL": 0.5,
        "TAO": 0.5,
    },
    "max_margin_usdt": 18.0,
    "ada_trailing_start_pct": 0.15,
    "ada_trailing_giveback_pct": 0.05,
}


def load_paper_settings() -> dict:
    data = _load_json(PAPER_SETTINGS_FILE, {})
    merged = dict(DEFAULT_PAPER_SETTINGS)
    merged.update(data)
    return merged


def save_paper_settings(s: dict):
    merged = dict(DEFAULT_PAPER_SETTINGS)
    merged.update(s)
    _save_json(PAPER_SETTINGS_FILE, merged)
    _apply_paper_settings(merged)


def _apply_paper_settings(s: dict):
    from bot import paper_trading as pt
    pt.MARGIN_PER_TRADE = s["margin_per_trade"]
    pt.LEVERAGE = s["leverage"]
    pt.STOP_LOSS_PCT = s["stop_loss_pct"]
    pt.TAKE_PROFIT_PCT = s["take_profit_pct"]
    pt.STALE_TIMEOUT = s["stale_timeout_sec"]
    pt.MAX_HOLD_TIME = s["stale_timeout_sec"]


_paper_settings = load_paper_settings()
_apply_paper_settings(_paper_settings)
_daily_trades = 0
_daily_trades_date = datetime.now(timezone.utc).date()


NON_CRYPTO = {
    "SPX500", "NAS100", "JP225", "US30",
    "USOIL", "UKOIL", "NGAS", "HK50", "XLE", "SOXX", "EWJ", "EWY",
    "COPPER", "ALUMINUM", "ZINC", "NICKEL", "LEAD", "XPD", "XPT",
}


SYMBOL_MAP = {"TONCOIN": "GRAM"}
MEXC_NAME = {v: k for k, v in SYMBOL_MAP.items()}

def _canonical(name: str) -> str:
    return SYMBOL_MAP.get(name, name)

def _mexc_name(name: str) -> str:
    return MEXC_NAME.get(name, name)


def _exchange_tick(coin: str, exchange: str) -> float:
    ticks = PRICE_TICKS.get(_canonical(coin).upper(), {})
    return float(ticks.get(exchange, 0.0) or 0.0)


def _common_compare_tick(coin: str) -> float:
    return max(_exchange_tick(coin, "mexc"), _exchange_tick(coin, "binance"))


def _round_to_tick(price: float | int | None, tick: float) -> float:
    if price is None:
        return 0.0
    value = float(price)
    if tick <= 0:
        return value
    return math.floor((value / tick) + 0.5) * tick


def _comparison_price(coin: str, price: float | int | None, exchange: str) -> float:
    return float(price or 0.0)


def _price_deviation(coin: str, mexc_price: float | int | None,
                     binance_price: float | int | None) -> float:
    m = _comparison_price(coin, mexc_price, "mexc")
    b = _comparison_price(coin, binance_price, "binance")
    if not m or not b:
        return 0.0
    return (b - m) / m


def _entry_edge_pct(coin: str, side_label: str,
                    mexc_price: float, binance_price: float) -> float:
    m = _comparison_price(coin, mexc_price, "mexc")
    b = _comparison_price(coin, binance_price, "binance")
    if not m or not b:
        return 0.0
    if side_label == "LONG":
        return (b / m - 1) * 100
    return (m / b - 1) * 100


def _gram_executable_edge(side_label: str, mexc_bid: float, mexc_ask: float,
                          binance_bid: float, binance_ask: float) -> float | None:
    if side_label == "LONG":
        entry = _comparison_price("GRAM", mexc_ask, "mexc")
        reference = _comparison_price("GRAM", binance_bid, "binance")
        return reference - entry if entry and reference else None
    if side_label == "SHORT":
        entry = _comparison_price("GRAM", mexc_bid, "mexc")
        reference = _comparison_price("GRAM", binance_ask, "binance")
        return entry - reference if entry and reference else None
    return None


def load_coins():
    raw = get_zero_fee_symbols()
    all_coins = sorted([s.replace("_USDT", "") for s in raw], key=lambda x: x)
    return [c for c in all_coins if not c.upper().endswith("STOCK") and c.upper() not in NON_CRYPTO]


async def load_coins_async():
    raw = await get_zero_fee_symbols_async()
    all_coins = sorted([s.replace("_USDT", "") for s in raw], key=lambda x: x)
    return [c for c in all_coins if not c.upper().endswith("STOCK") and c.upper() not in NON_CRYPTO]


def setup_leverage_for_coins():
    target = _settings.get("target_leverage", 0)
    coins = []
    try:
        coins = load_coins()
        coins = _filtered_market_coins(coins)
    except Exception:
        print("[LEV] Не вдалося завантажити монети")
        return
    ok = 0
    fail = 0
    for coin in coins:
        try:
            sym = f"{coin}_USDT"
            max_lev = get_max_leverage(sym)
            if target and target > 0:
                lev = min(target, max_lev)
            else:
                lev = min(50, max_lev)  # auto: макс. доступне до 50x
            if lev < 1:
                lev = 1
            long_resp = set_leverage(sym, lev, open_type=2, position_type=1)
            short_resp = set_leverage(sym, lev, open_type=2, position_type=2)
            if long_resp.get("success") and short_resp.get("success"):
                ok += 1
            else:
                msg = long_resp.get('msg', long_resp.get('message')) or short_resp.get('msg', short_resp.get('message', 'невідомо'))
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


async def setup_leverage_for_coins_async():
    target = _settings.get("target_leverage", 0)
    try:
        coins = _filtered_market_coins(await load_coins_async())
    except Exception:
        print("[LEV] Не вдалося завантажити монети")
        return
    ok = 0
    fail = 0
    for coin in coins:
        try:
            sym = f"{coin}_USDT"
            max_lev = await _max_leverage_cached_async(sym)
            lev = min(target, max_lev) if target and target > 0 else min(50, max_lev)
            lev = max(1, lev)
            long_resp, short_resp = await asyncio.gather(
                set_leverage_async(sym, lev, open_type=2, position_type=1),
                set_leverage_async(sym, lev, open_type=2, position_type=2),
            )
            if long_resp.get("success") and short_resp.get("success"):
                ok += 1
            else:
                msg = long_resp.get("msg", long_resp.get("message")) or short_resp.get("msg", short_resp.get("message", "unknown"))
                if fail < 5:
                    print(f"[LEV] FAIL {sym}: {msg}")
                fail += 1
        except Exception as e:
            if fail < 5:
                print(f"[LEV] ERROR {coin}: {e}")
            fail += 1
        await asyncio.sleep(1.1)
    print(f"[LEV] Плече встановлено: {ok} OK, {fail} FAIL (ціль={target}x)")


async def _bg_setup_leverage_async():
    global _leverage_setup_done
    if _leverage_setup_done:
        return
    if not _leverage_setup_lock.acquire(blocking=False):
        return
    try:
        await setup_leverage_for_coins_async()
        _leverage_setup_done = True
    finally:
        _leverage_setup_lock.release()

_position_entry: dict[str, dict] = {}
_trading_enabled = False
_trade_stats = {"total": 0, "wins": 0, "losses": 0}
_position_open_time: dict[str, float] = {}
_pending_real_opens: list[dict] = []
_pending_real_closes: list[dict] = []
_price_history: dict[str, deque] = {}
MAX_HISTORY = 21600  # about 6 hours at 1s

_spreads: dict[str, dict] = {}
_spread_updated_at: dict[str, float] = {}
_spread_cycle = 0
_market_ws_symbols: set[str] = set()
_market_ws_lock = threading.Lock()
_market_ws_started = False
_mexc_private_ws_started = False
_mexc_ws_prices: dict[str, float] = {}
_mexc_ws_prices_ts: dict[str, float] = {}
_mexc_ws_tops: dict[str, dict] = {}
_mexc_ws_tops_ts: dict[str, float] = {}
_binance_ws_prices: dict[str, float] = {}
_binance_ws_prices_ts: dict[str, float] = {}
_binance_books: dict[str, dict] = {}
_binance_books_ts: dict[str, float] = {}
_mexc_ws_depth_ts: dict[str, float] = {}
_mexc_ws_depths: dict[str, dict] = {}
_mexc_orderbook_levels: dict[str, dict[str, dict[float, float]]] = {}
_mexc_depth_versions: dict[str, int] = {}
_binance_orderbook_levels: dict[str, dict] = {}
_binance_ws_diag = {
    "last_connected_at": 0.0,
    "last_reconnect_at": 0.0,
    "last_reconnect_reason": "",
    "last_stream_url": "",
    "subscribed_symbols": [],
    "gram_in_stream_url": False,
}
_mexc_private_ws_diag = {
    "last_connected_at": 0.0,
    "last_login_at": 0.0,
    "last_filter_at": 0.0,
    "last_reconnect_at": 0.0,
    "last_reconnect_reason": "",
    "last_order_at": 0.0,
    "last_deal_at": 0.0,
    "last_position_at": 0.0,
    "last_asset_at": 0.0,
    "logged_in": False,
    "subscribed_symbols": [],
}
_mexc_private_positions: dict[str, dict] = {}
_mexc_private_positions_ts: dict[str, float] = {}
_mexc_private_asset: dict = {}
_mexc_private_asset_ts = 0.0
BALANCE = {"USDT": 0.0, "equity": 0.0, "available": 0.0, "updated_at": 0.0, "source": ""}
OPEN_POSITIONS: dict[str, dict] = {}
_mexc_private_orders: dict[str, dict] = {}
_mexc_private_deals: deque = deque(maxlen=200)
_real_bans_refreshed_at = 0.0
_max_leverage_cache: dict[str, tuple[float, int]] = {}
_mexc_tick_cache: dict[str, tuple[float, float]] = {}
_binance_tick_cache: dict[str, tuple[float, float]] = {}
_market_scan_resume_at = 0.0
MAX_LEVERAGE_CACHE_TTL = 600
MEXC_TICK_CACHE_TTL = 3600
BINANCE_TICK_CACHE_TTL = 3600
REAL_BAN_REFRESH_INTERVAL = 10
SLOW_ACCOUNT_REFRESH_INTERVAL = float(os.getenv("SLOW_ACCOUNT_REFRESH_INTERVAL", "60.0"))
SLOW_POSITIONS_REFRESH_INTERVAL = float(os.getenv("SLOW_POSITIONS_REFRESH_INTERVAL", "60.0"))
PRIVATE_REST_FALLBACK_DURING_TRADING = os.getenv(
    "PRIVATE_REST_FALLBACK_DURING_TRADING",
    "false",
).lower() in {"1", "true", "yes", "on"}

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
    "fee_kill": {"triggered": False, "reason": ""},
    "session_orders": 0,
    "orders_last_hour": 0,
    "updated_at": "",
}
_updater_thread: asyncio.Task | None = None
_fast_guard_thread: asyncio.Task | None = None
_fast_guard_closing: set[str] = set()
_background_tasks: set[asyncio.Task] = set()

_paper_account = PaperAccount()
_paper2_account = PaperAccount(
    data_file=str(PAPER2_DATA_FILE),
    persist_db=True,
    db_save_func="save_paper2_trade",
    db_extra={"stop_against_pct": PAPER2_SETTINGS["stop_against_pct"]},
)
_paper3_account = PaperAccount(
    data_file=str(PAPER3_DATA_FILE),
    persist_db=True,
    db_save_func="save_paper3_trade",
    db_extra={"stop_against_pct": PAPER3_SETTINGS["stop_against_pct"]},
)
_paper_enabled = False
_paper2_enabled = False
_paper3_enabled = False

MAX_TRADES_PER_SECOND = 5
_real_trade_times: deque = deque(maxlen=MAX_TRADES_PER_SECOND)
_paper_trade_times: deque = deque(maxlen=MAX_TRADES_PER_SECOND)
_paper2_trade_times: deque = deque(maxlen=MAX_TRADES_PER_SECOND)
_paper3_trade_times: deque = deque(maxlen=MAX_TRADES_PER_SECOND)
_last_signal_time: dict[str, float] = {}
_paper_last_signal_time: dict[str, float] = {}
_paper2_last_signal_time: dict[str, float] = {}
_paper3_last_signal_time: dict[str, float] = {}
_real_auto_bans: dict[str, dict] = {}
_paper2_auto_bans: dict[str, dict] = {}
_real_manual_ban_clears: dict[str, dict] = {}
_paper2_manual_ban_clears: dict[str, dict] = {}
_paper3_stop_cooldowns: dict[str, dict] = {}
_paper3_trailing_peaks: dict[str, float] = {}
_paper_daily_trades = 0
_paper_daily_trades_date = datetime.now(timezone.utc).date()
_paper2_daily_trades = 0
_paper2_daily_trades_date = datetime.now(timezone.utc).date()
_paper3_daily_trades = 0
_paper3_daily_trades_date = datetime.now(timezone.utc).date()
_fee_kill_triggered = False
_fee_kill_reason = ""
_session_order_count = 0
_real_order_times_hour: deque = deque()
_real_submit_attempt_times: deque = deque()
_mexc_order_pause_until = 0.0
_mexc_entry_pause_until = 0.0
_exit_retry_after: dict[str, float] = {}
_entry_signal_armed: dict[str, bool] = {}
_entry_inflight: set[str] = set()
_zscore_history: dict[str, deque] = {}
_signal_states: dict[str, dict] = {}
_reference_mid: dict[str, float] = {}
_market_packet_sequence: dict[str, int] = {}
_market_update_event = threading.Event()
_live_active_coins: list[str] = []
_live_pos_set: set[str] = set()
_live_account_snapshot: dict = {}
_fast_signal_task: asyncio.Task | None = None
_fast_trade_task: asyncio.Task | None = None
_fast_signal_latency_ms = 0.0

ENTRY_THRESHOLDS.update({
    "GRAM": 0.0003,
    "TAO": 0.0008,
    "BCH": 0.0010,
})
SYMBOL_MAP["GRAM"] = "GRAM"
MEXC_NAME = {v: k for k, v in SYMBOL_MAP.items()}

SESSION_ORDER_LIMIT = 12000
MAX_ORDERS_PER_HOUR = 60
MAX_MARGIN_USDT = 12.0
MIN_MARGIN_USDT = 2.0

COIN_MARGIN_MULTIPLIER = {
    "GRAM": 1.0,
    "ASTER": 1.0,
    "TAO": 1.0,
    "BCH": 1.0,
}

STRATEGY_COIN_PRIORITY = {
    "GRAM": 0,
    "ASTER": 1,
    "TAO": 2,
    "BCH": 3,
}

COIN_STALE_TIMEOUTS = {
    "TAO": 35,
    "GRAM": 15,
    "BCH": 60,
    "ASTER": 75,
}
DEFAULT_SETTINGS.update({
    "margin_fraction": 0.50,
    "session_order_limit": SESSION_ORDER_LIMIT,
    "max_orders_per_hour": MAX_ORDERS_PER_HOUR,
    "max_margin_usdt": MAX_MARGIN_USDT,
    "manual_position_value_enabled": False,
    "manual_position_value_usdt": 0,
})
_settings = load_settings()


def _calc_margin(equity: float) -> float:
    if equity <= 20:
        return equity * 0.25
    elif equity >= 50:
        return equity * 0.20
    else:
        return 5 + (equity - 20) * 5 / 30


def _coin_stale_timeout(coin: str, settings: dict | None = None) -> int:
    base = int((settings or {}).get("stale_timeout_sec", STALE_TIMEOUT))
    return COIN_STALE_TIMEOUTS.get(_canonical(coin).upper(), base)


def _time_stop_seconds(settings: dict | None = None) -> float:
    configured = float((settings or _real_effective_settings()).get(
        "time_stop_sec", MAX_ACTIVE_TRADE_SECONDS
    ))
    return min(5.0, max(3.0, configured))


def _active_hourly_order_count(now: float | None = None) -> int:
    now = time.time() if now is None else now
    while _real_order_times_hour and _real_order_times_hour[0] < now - 3600:
        _real_order_times_hour.popleft()
    return len(_real_order_times_hour)


def _record_real_order():
    global _session_order_count
    _session_order_count += 1
    _real_order_times_hour.append(time.time())


def _reset_order_budget():
    global _session_order_count
    _session_order_count = 0
    _real_submit_attempt_times.clear()
    _entry_inflight.clear()
    _real_order_times_hour.clear()


def _can_open_by_order_budget(settings: dict) -> tuple[bool, str]:
    session_limit = int(settings.get("session_order_limit", SESSION_ORDER_LIMIT))
    hourly_limit = int(settings.get("max_orders_per_hour", MAX_ORDERS_PER_HOUR))
    if _session_order_count + 2 > session_limit:
        return False, f"session order limit {session_limit}"
    hourly_count = _active_hourly_order_count()
    if hourly_count + 2 > hourly_limit:
        return False, f"hourly order limit {hourly_limit}"
    return True, ""


def _entry_signal_key(coin: str, side_label: str) -> str:
    return f"{_canonical(coin).upper()}:{side_label.upper()}"


def _refresh_entry_signal_arms(coin: str, long_delta: float, short_delta: float,
                               trigger_delta: float, settings: dict) -> None:
    reset_ratio = min(0.90, max(0.05, float(settings.get(
        "entry_signal_reset_ratio", ENTRY_SIGNAL_RESET_RATIO
    ))))
    reset_delta = trigger_delta * reset_ratio
    if long_delta < reset_delta:
        _entry_signal_armed[_entry_signal_key(coin, "LONG")] = True
    if short_delta < reset_delta:
        _entry_signal_armed[_entry_signal_key(coin, "SHORT")] = True


def _can_submit_entry_attempt(settings: dict) -> tuple[bool, str]:
    now_ts = time.time()
    pause_until = max(_mexc_order_pause_until, _mexc_entry_pause_until)
    if now_ts < pause_until:
        return False, f"MEXC order cooldown {int(pause_until - now_ts)}s"
    return _within_submit_rate(settings, now_ts)


def _within_submit_rate(settings: dict, now_ts: float | None = None) -> tuple[bool, str]:
    now_ts = time.time() if now_ts is None else now_ts
    while _real_submit_attempt_times and _real_submit_attempt_times[0] < now_ts - 60:
        _real_submit_attempt_times.popleft()
    limit = max(1, int(settings.get(
        "max_submit_attempts_per_minute", MAX_SUBMIT_ATTEMPTS_PER_MINUTE
    )))
    if len(_real_submit_attempt_times) >= limit:
        return False, f"submit attempt limit {limit}/min"
    return True, ""


def _record_submit_attempt() -> None:
    _real_submit_attempt_times.append(time.time())


def _mexc_response_code(resp: dict | None) -> str:
    return str((resp or {}).get("code", ""))


def _handle_mexc_order_response(resp: dict | None, settings: dict | None = None) -> bool:
    """Pause every automatic order submit after MEXC frequency-limit code 10014."""
    global _mexc_order_pause_until, _mexc_entry_pause_until
    if _mexc_response_code(resp) != "10014":
        return False
    cfg = settings or _real_effective_settings()
    cooldown = max(60, int(cfg.get(
        "mexc_10014_cooldown_sec", MEXC_10014_COOLDOWN_SECONDS
    )))
    now_ts = time.time()
    # Let the exchange recover before any request. New entries stay disabled much
    # longer, while protective closes may resume after the short recovery window.
    _mexc_order_pause_until = max(_mexc_order_pause_until, now_ts + 60)
    _mexc_entry_pause_until = max(_mexc_entry_pause_until, now_ts + cooldown)
    print(f"[ORDER-GUARD] MEXC 10014: submits paused 60s; new entries paused {cooldown}s")
    return True


def _can_submit_close(coin: str, settings: dict | None = None,
                      protective: bool = False) -> tuple[bool, str]:
    now_ts = time.time()
    if now_ts < _mexc_order_pause_until:
        return False, f"MEXC order cooldown {int(_mexc_order_pause_until - now_ts)}s"
    retry_at = _exit_retry_after.get(_canonical(coin).upper(), 0.0)
    if now_ts < retry_at:
        return False, f"close retry cooldown {retry_at - now_ts:.1f}s"
    if protective:
        return True, ""
    # Close attempts share the rate window but may resume before the longer
    # entry-only cooldown ends.
    return _within_submit_rate(settings or _real_effective_settings(), now_ts)


def _record_close_attempt(coin: str, settings: dict | None = None) -> None:
    _record_submit_attempt()
    cfg = settings or _real_effective_settings()
    cooldown = max(1.0, float(cfg.get(
        "exit_retry_cooldown_sec", EXIT_RETRY_COOLDOWN_SECONDS
    )))
    _exit_retry_after[_canonical(coin).upper()] = time.time() + cooldown


def _real_effective_settings() -> dict:
    settings = dict(_settings)
    if settings.get("use_paper2_preset_for_real"):
        settings.update(PAPER2_REAL_PRESET)
    return settings


def _filtered_market_coins(coins: list[str]) -> list[str]:
    allowed: set[str] = set()
    if _trading_coins and (_settings.get("fetch_trade_coins_only") or _trading_enabled):
        allowed.update(_canonical(c).upper() for c in _trading_coins)
    if _paper2_enabled and _paper2_trading_coins:
        allowed.update(_canonical(c).upper() for c in _paper2_trading_coins)
    if _paper3_enabled and _paper3_trading_coins:
        allowed.update(_canonical(c).upper() for c in _paper3_trading_coins)
    allowed.update(_canonical(c).upper() for c in _position_entry)
    allowed.update(_canonical(c).upper() for c in _position_open_time)
    allowed.update(_canonical(p["coin"]).upper() for p in _pending_real_opens)
    allowed.update(_canonical(p["coin"]).upper() for p in _pending_real_closes)
    if not allowed:
        return coins
    return [
        coin for coin in coins
        if coin.upper() in allowed or _canonical(coin).upper() in allowed
    ]


def _calc_dynamic_margin(equity: float, coin: str, deviation_abs: float,
                         threshold: float, spread_pct: float | None,
                         settings: dict) -> float:
    margin_fraction = settings.get("margin_fraction", 0.50)
    max_margin = settings.get("max_margin_usdt", MAX_MARGIN_USDT)
    base = min(equity * margin_fraction, max_margin)
    base = max(MIN_MARGIN_USDT, base)

    canonical = _canonical(coin).upper()
    size = base * COIN_MARGIN_MULTIPLIER.get(canonical, 0.5)

    if spread_pct is not None:
        if spread_pct >= 0.35:
            size *= 0.50
        elif spread_pct >= 0.20:
            size *= 0.75

    return max(MIN_MARGIN_USDT, min(size, max_margin, equity * margin_fraction))


def _strategy_coin_sort_key(coin: str, mexc: dict, binance: dict) -> tuple[float, float, str]:
    canonical = _canonical(coin).upper()
    priority = STRATEGY_COIN_PRIORITY.get(canonical, 99)
    threshold = ENTRY_THRESHOLDS.get(canonical, DEFAULT_ENTRY_THRESHOLD)
    m_price = mexc.get(coin)
    b_price = binance.get(f"{canonical}USDT")
    strength = 0.0
    if m_price and b_price and threshold > 0:
        strength = abs(_price_deviation(coin, m_price, b_price)) / threshold
    return (priority, -strength, coin)


def _can_open_trade(times: deque) -> bool:
    now = time.time()
    while times and times[0] < now - 1:
        times.popleft()
    if len(times) >= MAX_TRADES_PER_SECOND:
        return False
    times.append(now)
    return True


FEE_FIELD_NAMES = {
    "fee", "fees", "commission", "commissions",
    "makerfee", "takerfee", "totalfee",
    "makerfeerate", "takerfeerate",
}


def _as_float(value) -> float:
    try:
        return float(str(value).replace(",", "."))
    except (TypeError, ValueError):
        return 0.0


def _extract_fee_amount(payload) -> float:
    total = 0.0
    if isinstance(payload, dict):
        for key, value in payload.items():
            normalized = key.replace("_", "").replace("-", "").lower()
            if normalized in FEE_FIELD_NAMES and not normalized.endswith("rate"):
                total += abs(_as_float(value))
            elif isinstance(value, (dict, list)):
                total += _extract_fee_amount(value)
    elif isinstance(payload, list):
        for item in payload:
            total += _extract_fee_amount(item)
    return total


def _order_id_from_response(resp: dict):
    data = resp.get("data") if isinstance(resp, dict) else None
    if isinstance(data, (str, int)):
        return data
    if isinstance(data, dict):
        for key in ("orderId", "order_id", "id"):
            if data.get(key):
                return data[key]
    return None


def _fee_from_order_response(resp: dict) -> float:
    fee = _extract_fee_amount(resp)
    if fee > 0:
        return fee
    order_id = _order_id_from_response(resp)
    if not order_id:
        return 0.0
    for _ in range(3):
        try:
            info = get_order_info(order_id)
            fee = _extract_fee_amount(info)
            if fee > 0:
                return fee
        except Exception as e:
            print(f"[FEE] Order fee check failed for {order_id}: {e}")
            return 0.0
        time.sleep(0.4)
    return 0.0


async def _fee_from_order_response_async(resp: dict) -> float:
    fee = _extract_fee_amount(resp)
    if fee > 0:
        return fee
    order_id = _order_id_from_response(resp)
    if not order_id:
        return 0.0
    for _ in range(3):
        try:
            info = await get_order_info_async(order_id)
            fee = _extract_fee_amount(info)
            if fee > 0:
                return fee
        except Exception as e:
            print(f"[FEE] Order fee check failed for {order_id}: {e}")
            return 0.0
        await asyncio.sleep(0.4)
    return 0.0


def _trigger_fee_kill(reason: str, close_positions: bool = True):
    global _trading_enabled, _fee_kill_triggered, _fee_kill_reason
    if _fee_kill_triggered:
        return
    _fee_kill_triggered = True
    _fee_kill_reason = reason
    _trading_enabled = False
    _cache["trading"] = False
    _cache["bot_status"] = "stopped"
    _cache["fee_kill"] = {"triggered": True, "reason": reason}
    print(f"[FEE-KILL] {reason}. Live trading stopped.")
    if close_positions:
        _close_all_real_positions()


def fetch_binance_prices(symbols: list[str]) -> dict:
    if not symbols:
        return {}
    result = _fresh_binance_ws_prices(symbols)
    missing = [s for s in symbols if f"{_canonical(s)}USDT" not in result]
    if not missing:
        return result
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(fetch_binance_prices_dashboard_async(symbols))
    return result


async def fetch_binance_prices_dashboard_async(symbols: list[str]) -> dict:
    if not symbols:
        return {}
    result = _fresh_binance_ws_prices(symbols)
    missing = [s for s in symbols if f"{_canonical(s)}USDT" not in result]
    if missing:
        result.update(await fetch_binance_prices_async(missing))
    return result


_mexc_ticker_fallback = False
_mexc_ticker_logged = False

def fetch_mexc_prices(symbols: list[str]) -> dict:
    global _mexc_ticker_fallback, _mexc_ticker_logged
    result = _fresh_mexc_ws_prices(symbols)
    missing = [s for s in symbols if s not in result]
    if not missing:
        return result
    if not _mexc_ticker_fallback:
        try:
            all_prices = get_all_tickers()
            found = len([c for c in missing if c in all_prices])
            if not _mexc_ticker_logged:
                print(f"[TICKER] Batch отримав {len(all_prices)} всього, {found} з {len(missing)} missing монет")
                _mexc_ticker_logged = True
            if found > 0:
                result.update({c: all_prices[c] for c in missing if c in all_prices})
                return result
            print("[TICKER] Batch повернув 0 співпадінь — перемикаюсь на fallback")
        except Exception as e:
            print(f"[TICKER] Batch помилка: {e} — перемикаюсь на fallback")
            _mexc_ticker_fallback = True
    # fallback: concurrent per-symbol requests (з таймаутом 5с на символ)
    with ThreadPoolExecutor(max_workers=30) as pool:
        def _fetch_one(c):
            try:
                return c, float(get_ticker(f"{c}_USDT")["data"]["lastPrice"])
            except Exception:
                return c, None
        fut = {pool.submit(_fetch_one, c): c for c in missing}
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


async def fetch_mexc_prices_async(symbols: list[str]) -> dict:
    global _mexc_ticker_fallback, _mexc_ticker_logged
    result = _fresh_mexc_ws_prices(symbols)
    missing = [s for s in symbols if s not in result]
    if not missing:
        return result
    if not _mexc_ticker_fallback:
        try:
            all_prices = await get_all_tickers_async()
            found = len([c for c in missing if c in all_prices])
            if not _mexc_ticker_logged:
                print(f"[TICKER] Batch отримав {len(all_prices)} всього, {found} з {len(missing)} missing монет")
                _mexc_ticker_logged = True
            if found > 0:
                result.update({c: all_prices[c] for c in missing if c in all_prices})
                return result
            print("[TICKER] Batch повернув 0 співпадінь, перемикаюсь на fallback")
        except Exception as e:
            print(f"[TICKER] Batch помилка: {e}, перемикаюсь на fallback")
            _mexc_ticker_fallback = True

    async def _fetch_one(c):
        try:
            ticker = await get_ticker_async(f"{c}_USDT")
            return c, float(ticker["data"]["lastPrice"])
        except Exception:
            return c, None

    pairs = await asyncio.gather(*(_fetch_one(c) for c in missing))
    result.update({coin: price for coin, price in pairs if price is not None})
    if not _mexc_ticker_logged:
        print(f"[TICKER] Fallback отримав {len(result)} цін з {len(symbols)}")
        _mexc_ticker_logged = True
    return result


WS_PRICE_MAX_AGE = 5.0
MEXC_WS_TOP_MAX_AGE = 6.0
WS_DEPTH_MAX_AGE = 3.0


def _market_ws_set_symbols(symbols: list[str]):
    global _market_ws_started, _mexc_private_ws_started
    wanted = {_canonical(s).upper() for s in symbols if _canonical(s)}
    with _market_ws_lock:
        _market_ws_symbols.clear()
        _market_ws_symbols.update(wanted)
        should_start = not _market_ws_started
        if should_start:
            _market_ws_started = True
        should_start_private = bool(WEB_TOKEN) and not _mexc_private_ws_started
        if should_start_private:
            _mexc_private_ws_started = True
    if should_start:
        threading.Thread(target=_run_mexc_market_ws, daemon=True, name="mexc-market-ws").start()
        threading.Thread(target=_run_binance_market_ws, daemon=True, name="binance-market-ws").start()
    if should_start_private:
        threading.Thread(target=_run_mexc_private_ws, daemon=True, name="mexc-private-ws").start()


def _format_ts(ts: float | int | None) -> str:
    if not ts:
        return ""
    return datetime.fromtimestamp(float(ts)).strftime("%Y-%m-%d %H:%M:%S")


def _format_ts_ms(ts: float | int | None) -> str:
    if not ts:
        return ""
    dt = datetime.fromtimestamp(float(ts))
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{int(dt.microsecond / 1000):03d}"


def _payload_ms_to_ts(value) -> float | None:
    if value in (None, ""):
        return None
    try:
        raw = float(value)
    except (TypeError, ValueError):
        return None
    if raw <= 0:
        return None
    return raw / 1000 if raw > 1_000_000_000_000 else raw


def _first_payload_ts(payload: dict, *keys: str) -> float | None:
    for key in keys:
        ts = _payload_ms_to_ts(payload.get(key))
        if ts:
            return ts
    return None


def _market_timing_text(exchange: str, received_ts: float | None, server_ts: float | None = None) -> str:
    now_ts = time.time()
    recv_age_ms = (now_ts - received_ts) * 1000 if received_ts else None
    server_lag_ms = (received_ts - server_ts) * 1000 if received_ts and server_ts else None
    recv_age = "n/a" if recv_age_ms is None else f"{recv_age_ms:.0f}ms"
    received_at = _format_ts_ms(received_ts) or "-"
    if server_lag_ms is None:
        return f"{exchange}_recv={received_at} age={recv_age}"
    server_at = _format_ts_ms(server_ts) or "-"
    return f"{exchange}_recv={received_at} age={recv_age} server={server_at} net_lag={server_lag_ms:.0f}ms"


def _binance_book_debug(symbol: str = "GRAMUSDT") -> dict:
    now_ts = time.time()
    ts = _binance_books_ts.get(symbol, 0.0)
    book = _binance_books.get(symbol) or {}
    server_ts = book.get("event_ts") or book.get("transaction_ts")
    return {
        "symbol": symbol,
        "book_count": len(_binance_books),
        "last_update_ts": ts,
        "last_update_at": _format_ts(ts),
        "last_received_at": _format_ts_ms(book.get("received_ts") or ts),
        "event_at": _format_ts_ms(book.get("event_ts")),
        "transaction_at": _format_ts_ms(book.get("transaction_ts")),
        "server_lag_ms": round((ts - server_ts) * 1000, 1) if ts and server_ts else None,
        "age_seconds": round(now_ts - ts, 3) if ts else None,
        "bid": book.get("bid"),
        "ask": book.get("ask"),
        "in_stream_url": bool(_binance_ws_diag.get("gram_in_stream_url")),
        "subscribed_symbols": list(_binance_ws_diag.get("subscribed_symbols") or []),
        "last_stream_url": _binance_ws_diag.get("last_stream_url", ""),
        "last_connected_at": _format_ts(_binance_ws_diag.get("last_connected_at", 0.0)),
        "last_reconnect_at": _format_ts(_binance_ws_diag.get("last_reconnect_at", 0.0)),
        "last_reconnect_reason": _binance_ws_diag.get("last_reconnect_reason", ""),
    }


def _mexc_depth_debug(symbol: str = "GRAM") -> dict:
    now_ts = time.time()
    coin = symbol.replace("_USDT", "")
    ts = _mexc_ws_depth_ts.get(coin, 0.0)
    top_ts = _mexc_ws_tops_ts.get(coin, 0.0)
    ob = _mexc_ws_depths.get(coin) or {}
    server_ts = ob.get("event_ts") or ob.get("server_ts")
    return {
        "symbol": f"{coin}_USDT",
        "depth_count": len(_mexc_ws_depths),
        "top_count": len(_mexc_ws_tops),
        "top_last_update_ts": top_ts,
        "top_last_update_at": _format_ts(top_ts),
        "top_received_at": _format_ts_ms(ob.get("received_ts") or top_ts),
        "event_at": _format_ts_ms(ob.get("event_ts")),
        "server_at": _format_ts_ms(ob.get("server_ts")),
        "server_lag_ms": round((top_ts - server_ts) * 1000, 1) if top_ts and server_ts else None,
        "top_age_seconds": round(now_ts - top_ts, 3) if top_ts else None,
        "last_update_ts": ts,
        "last_update_at": _format_ts(ts),
        "age_seconds": round(now_ts - ts, 3) if ts else None,
        "bid": ob.get("bid"),
        "ask": ob.get("ask"),
        "spread_amount": ob.get("spread_amount"),
        "spread_pct": ob.get("spread_pct"),
        "bid_qty_2": ob.get("bid_qty_2"),
        "ask_qty_2": ob.get("ask_qty_2"),
    }


def _ws_symbols_snapshot() -> tuple[str, ...]:
    with _market_ws_lock:
        return tuple(sorted(_market_ws_symbols))


def _stale_symbols(timestamps: dict[str, float], symbols: tuple[str, ...],
                   max_age: float = WS_STALE_SYMBOL_TIMEOUT,
                   mapper=None) -> list[str]:
    now_ts = time.time()
    result = []
    for symbol in symbols:
        key = mapper(symbol) if mapper else symbol
        ts = timestamps.get(key, 0.0)
        if not ts or now_ts - ts > max_age:
            result.append(str(key))
    return result


def _clear_mexc_market_cache(symbols: tuple[str, ...]):
    for sym in symbols:
        _mexc_ws_prices.pop(sym, None)
        _mexc_ws_prices_ts.pop(sym, None)
        _mexc_ws_tops.pop(sym, None)
        _mexc_ws_tops_ts.pop(sym, None)
        _mexc_ws_depths.pop(sym, None)
        _mexc_ws_depth_ts.pop(sym, None)
        _mexc_orderbook_levels.pop(sym, None)
        _mexc_depth_versions.pop(sym, None)
        _spreads.pop(sym, None)
        _spread_updated_at.pop(sym, None)


def _clear_binance_market_cache(symbols: tuple[str, ...]):
    for sym in symbols:
        key = f"{_canonical(sym)}USDT"
        _binance_books.pop(key, None)
        _binance_orderbook_levels.pop(key, None)
        _binance_books_ts.pop(key, None)
        _binance_ws_prices.pop(key, None)
        _binance_ws_prices_ts.pop(key, None)


def _fresh_ws_prices(cache: dict[str, float], timestamps: dict[str, float],
                     symbols: list[str], max_age: float = WS_PRICE_MAX_AGE) -> dict:
    now_ts = time.time()
    return {
        symbol: cache[symbol]
        for symbol in symbols
        if symbol in cache and now_ts - timestamps.get(symbol, 0) <= max_age
    }


def _fresh_mexc_ws_prices(symbols: list[str]) -> dict:
    return _fresh_ws_prices(_mexc_ws_prices, _mexc_ws_prices_ts, symbols)


def _fresh_binance_ws_prices(symbols: list[str]) -> dict:
    binance_symbols = [f"{_canonical(s)}USDT" for s in symbols]
    return _fresh_ws_prices(_binance_ws_prices, _binance_ws_prices_ts, binance_symbols)


def _binance_book(symbol: str, max_age: float = WS_PRICE_MAX_AGE) -> dict | None:
    book = _binance_books.get(symbol)
    if book and time.time() - _binance_books_ts.get(symbol, 0) <= max_age:
        return book
    return None


def _binance_bid_ask(symbol: str) -> tuple[float | None, float | None]:
    book = _binance_book(symbol)
    if not book:
        return None, None
    return book.get("bid"), book.get("ask")


def _log_binance_book_unavailable(symbol: str, coin: str) -> None:
    debug = _binance_book_debug(symbol)
    age = debug["age_seconds"]
    age_text = "n/a" if age is None else f"{age:.3f}s"
    print(
        f"[TRADE] SKIP {coin}: Binance bid/ask недоступні | "
        f"{symbol} age={age_text}, books={debug['book_count']}, "
        f"in_stream={debug['in_stream_url']}, last_reconnect={debug['last_reconnect_at'] or '-'} "
        f"{debug['last_reconnect_reason'] or ''}"
    )


def _mexc_book_snapshot(ob: dict | None) -> dict:
    ob = ob or {}
    return {
        "bid": ob.get("bid"),
        "ask": ob.get("ask"),
        "bid_qty": ob.get("bid_qty_1", ob.get("bid_qty_2", ob.get("bid_qty"))),
        "ask_qty": ob.get("ask_qty_1", ob.get("ask_qty_2", ob.get("ask_qty"))),
        "received_ts": ob.get("received_ts"),
        "event_ts": ob.get("event_ts"),
        "server_ts": ob.get("server_ts"),
    }


def _depth_summary_from_levels(symbol: str, asks: list, bids: list) -> dict | None:
    if not asks or not bids:
        return None

    def _price(level) -> float:
        if isinstance(level, dict):
            return float(level.get("price") or level.get("p") or level.get("0"))
        return float(level[0])

    def _qty(level) -> float:
        if isinstance(level, dict):
            for key in ("vol", "quantity", "qty", "v", "1"):
                if key in level:
                    return float(level[key])
            return 0.0
        return float(level[1])

    try:
        clean_asks = [level for level in asks if _price(level) > 0 and _qty(level) > 0]
        clean_bids = [level for level in bids if _price(level) > 0 and _qty(level) > 0]
    except (TypeError, ValueError):
        return None
    if not clean_asks or not clean_bids:
        return None

    clean_asks.sort(key=_price)
    clean_bids.sort(key=_price, reverse=True)
    best_ask = _price(clean_asks[0])
    best_bid = _price(clean_bids[0])
    if best_bid <= 0 or best_ask <= best_bid:
        return None
    spread_amount = best_ask - best_bid
    spread_pct = round(spread_amount / best_bid * 100, 3)
    ask_levels = [(_price(level), _qty(level)) for level in clean_asks[:ORDERBOOK_ENTRY_LEVELS]]
    bid_levels = [(_price(level), _qty(level)) for level in clean_bids[:ORDERBOOK_ENTRY_LEVELS]]
    return {
        "bid": best_bid,
        "ask": best_ask,
        "spread_amount": round(spread_amount, 8),
        "spread_pct": spread_pct,
        "bid_qty_2": round(sum(_qty(b) for b in clean_bids[:2]), 4),
        "ask_qty_2": round(sum(_qty(a) for a in clean_asks[:2]), 4),
        "bid_qty_1": round(_qty(clean_bids[0]), 4),
        "ask_qty_1": round(_qty(clean_asks[0]), 4),
        "bid_qty": round(sum(_qty(b) for b in clean_bids[:5]), 4),
        "ask_qty": round(sum(_qty(a) for a in clean_asks[:5]), 4),
        "ask_levels": ask_levels,
        "bid_levels": bid_levels,
    }


def _level_price_qty(level) -> tuple[float, float]:
    if isinstance(level, dict):
        price = level.get("price", level.get("p", level.get("0", 0)))
        quantity = 0
        for key in ("vol", "quantity", "qty", "v", "1"):
            if key in level:
                quantity = level[key]
                break
        return float(price or 0), float(quantity or 0)
    return float(level[0]), float(level[1])


def _merge_mexc_depth_update(symbol: str, asks: list, bids: list,
                             version: int | None = None) -> dict | None:
    sym = symbol.replace("_USDT", "")
    if version is not None:
        previous_version = _mexc_depth_versions.get(sym, 0)
        if previous_version and int(version) <= previous_version:
            return _mexc_ws_depths.get(sym)
        _mexc_depth_versions[sym] = int(version)
    book = _mexc_orderbook_levels.setdefault(sym, {"asks": {}, "bids": {}})
    for side_name, updates in (("asks", asks), ("bids", bids)):
        side = book[side_name]
        for level in updates:
            try:
                price, quantity = _level_price_qty(level)
            except (TypeError, ValueError, IndexError):
                continue
            if price <= 0:
                continue
            if quantity <= 0:
                side.pop(price, None)
            else:
                side[price] = quantity
        if len(side) > 200:
            ordered = sorted(side, reverse=side_name == "bids")[:100]
            book[side_name] = {price: side[price] for price in ordered}
    ask_levels = sorted(book["asks"].items())[:ORDERBOOK_ENTRY_LEVELS]
    bid_levels = sorted(book["bids"].items(), reverse=True)[:ORDERBOOK_ENTRY_LEVELS]
    return _depth_summary_from_levels(symbol, ask_levels, bid_levels)


def _seed_mexc_depth_snapshot(symbol: str, payload: dict) -> dict | None:
    sym = symbol.replace("_USDT", "")
    data = payload.get("data", payload) if isinstance(payload, dict) else {}
    asks = data.get("asks") or []
    bids = data.get("bids") or []
    ask_map: dict[float, float] = {}
    bid_map: dict[float, float] = {}
    for target, levels in ((ask_map, asks), (bid_map, bids)):
        for level in levels:
            try:
                price, quantity = _level_price_qty(level)
            except (TypeError, ValueError, IndexError):
                continue
            if price > 0 and quantity > 0:
                target[price] = quantity
    if not ask_map or not bid_map:
        return None
    _mexc_orderbook_levels[sym] = {"asks": ask_map, "bids": bid_map}
    version = data.get("version")
    if version is not None:
        _mexc_depth_versions[sym] = int(version)
    summary = _depth_summary_from_levels(
        symbol,
        sorted(ask_map.items())[:ORDERBOOK_ENTRY_LEVELS],
        sorted(bid_map.items(), reverse=True)[:ORDERBOOK_ENTRY_LEVELS],
    )
    if summary:
        now_ts = time.time()
        summary["received_ts"] = now_ts
        _mexc_ws_depths[sym] = summary
        _mexc_ws_depth_ts[sym] = now_ts
        _spreads[sym] = summary
        _spread_updated_at[sym] = now_ts
    return summary


async def _bootstrap_mexc_depths(symbols: tuple[str, ...]) -> None:
    async def load(symbol: str) -> None:
        contract = f"{symbol}_USDT"
        try:
            payload = await asyncio.to_thread(get_depth, contract, ORDERBOOK_ENTRY_LEVELS)
            _seed_mexc_depth_snapshot(contract, payload)
        except Exception as error:
            print(f"[WS] MEXC depth bootstrap failed for {contract}: {error}")

    await asyncio.gather(*(load(symbol) for symbol in symbols))


def _zscore_metrics(samples: list[float] | deque, value: float,
                    base_threshold: float, z_level: float) -> dict:
    values = [float(item) for item in samples]
    if len(values) < 2:
        mean = 0.0
        std = 0.0
    else:
        mean = statistics.fmean(values)
        std = statistics.stdev(values)
    noise_floor = max(base_threshold * 0.10, 1e-9)
    effective_std = max(std, noise_floor)
    dynamic_threshold = max(base_threshold, mean + z_level * effective_std)
    zscore = (value - mean) / effective_std
    return {
        "mean": mean,
        "std": std,
        "effective_std": effective_std,
        "threshold": dynamic_threshold,
        "zscore": zscore,
    }


def _swept_reference_levels(previous: dict | None, current: dict, side_label: str) -> int:
    if not previous:
        return 0
    if side_label == "LONG":
        current_bid = float(current.get("bid") or 0)
        return sum(1 for price, _ in previous.get("ask_levels", []) if float(price) <= current_bid)
    current_ask = float(current.get("ask") or 0)
    return sum(1 for price, _ in previous.get("bid_levels", []) if float(price) >= current_ask)


def _update_reference_signal_state(coin: str, current_book: dict,
                                   previous_book: dict | None = None,
                                   settings: dict | None = None) -> None:
    cfg = settings or _real_effective_settings()
    mexc_book = _mexc_ws_depths.get(coin)
    if not mexc_book:
        return
    mexc_bid = float(mexc_book.get("bid") or 0)
    mexc_ask = float(mexc_book.get("ask") or 0)
    binance_bid = float(current_book.get("bid") or 0)
    binance_ask = float(current_book.get("ask") or 0)
    if min(mexc_bid, mexc_ask, binance_bid, binance_ask) <= 0:
        return

    canonical = _canonical(coin).upper()
    base_threshold = float(ENTRY_THRESHOLDS.get(canonical, DEFAULT_ENTRY_THRESHOLD))
    window = max(30, int(cfg.get("zscore_window", ZSCORE_WINDOW)))
    min_samples = max(10, int(cfg.get("zscore_min_samples", ZSCORE_MIN_SAMPLES)))
    z_level = max(1.0, float(cfg.get("zscore_entry_level", ZSCORE_ENTRY_LEVEL)))
    confirm_packets = max(2, int(cfg.get("toxic_flow_confirm_packets", TOXIC_FLOW_CONFIRM_PACKETS)))
    required_levels = max(2, int(cfg.get("toxic_flow_levels", TOXIC_FLOW_LEVELS)))
    min_depth_usdt = max(0.0, float(cfg.get("toxic_flow_min_depth_usdt", TOXIC_FLOW_MIN_DEPTH_USDT)))
    current_mid = (binance_bid + binance_ask) / 2
    previous_mid = _reference_mid.get(canonical)
    move = current_mid - previous_mid if previous_mid else 0.0
    _reference_mid[canonical] = current_mid
    packet_seq = _market_packet_sequence.get(canonical, 0) + 1
    _market_packet_sequence[canonical] = packet_seq

    edges = {
        "LONG": (binance_bid - mexc_ask) / mexc_ask,
        "SHORT": (mexc_bid - binance_ask) / binance_ask,
    }
    for side_label, edge in edges.items():
        key = _entry_signal_key(coin, side_label)
        history = _zscore_history.get(key)
        if history is None or history.maxlen != window:
            history = deque(list(history or [])[-window:], maxlen=window)
            _zscore_history[key] = history
        metrics = _zscore_metrics(history, edge, base_threshold, z_level)
        prior_state = _signal_states.get(key, {})
        levels = current_book.get("ask_levels" if side_label == "LONG" else "bid_levels", [])
        depth_notional = sum(float(price) * float(qty) for price, qty in levels[:required_levels])
        depth_ok = len(levels) >= required_levels and depth_notional >= min_depth_usdt
        swept = _swept_reference_levels(previous_book, current_book, side_label)
        sweep_seen = bool(prior_state.get("sweep_seen")) or swept >= required_levels
        move_ok = move > 0 if side_label == "LONG" else move < 0
        if prior_state.get("confirmations", 0) > 0:
            move_ok = move >= 0 if side_label == "LONG" else move <= 0
        threshold_ok = (
            len(history) >= min_samples
            and edge >= metrics["threshold"]
            and metrics["zscore"] >= z_level
        )
        if threshold_ok and depth_ok and sweep_seen and move_ok:
            confirmations = int(prior_state.get("confirmations", 0)) + 1
        else:
            confirmations = 0
            if not threshold_ok:
                sweep_seen = False
        _signal_states[key] = {
            **metrics,
            "edge": edge,
            "history_samples": len(history),
            "confirmations": confirmations,
            "confirmed": confirmations >= confirm_packets,
            "depth_notional": depth_notional,
            "swept_levels": swept,
            "sweep_seen": sweep_seen,
            "packet_sequence": packet_seq,
            "updated_at": time.time(),
        }
        history.append(edge)
    _market_update_event.set()


def _confirmed_signal(coin: str, side_label: str, max_age: float = 0.25) -> dict | None:
    state = _signal_states.get(_entry_signal_key(coin, side_label))
    if not state or not state.get("confirmed"):
        return None
    if time.time() - float(state.get("updated_at") or 0) > max_age:
        return None
    return state


def _mexc_top_summary(symbol: str, bid: float, ask: float, previous: dict | None = None,
                      received_ts: float | None = None, server_ts: float | None = None) -> dict | None:
    if bid <= 0 or ask <= bid:
        return None
    spread_amount = ask - bid
    ob = dict(previous or {})
    ob.update({
        "bid": bid,
        "ask": ask,
        "spread_amount": round(spread_amount, 8),
        "spread_pct": round(spread_amount / bid * 100, 3),
        "received_ts": received_ts or time.time(),
    })
    if server_ts:
        ob["server_ts"] = server_ts
    return ob


async def _mexc_ws_depth_is_sane(symbol: str, ob: dict) -> bool:
    try:
        allowed, _ = await _mexc_spread_allowed_async(symbol, ob)
        return allowed
    except Exception:
        return False


async def _mexc_market_ws_loop():
    while True:
        symbols = _ws_symbols_snapshot()
        if not symbols:
            await asyncio.sleep(1)
            continue
        try:
            async with websockets.connect("wss://contract.mexc.com/edge", ping_interval=None, max_queue=32) as ws:
                current_symbols = symbols
                _clear_mexc_market_cache(current_symbols)
                await _bootstrap_mexc_depths(current_symbols)
                for sym in current_symbols:
                    await ws.send(json.dumps({
                        "method": "sub.ticker",
                        "param": {"symbol": f"{sym}_USDT"},
                        "gzip": False,
                    }))
                    await ws.send(json.dumps({
                        "method": "sub.depth",
                        "param": {"symbol": f"{sym}_USDT", "compress": True},
                        "gzip": False,
                    }))
                last_ping = time.time()
                pong_deadline = 0.0
                connected_at = last_ping
                print(f"[WS] MEXC market connected: {len(current_symbols)} symbols")
                while True:
                    if _ws_symbols_snapshot() != current_symbols:
                        break
                    now_loop = time.time()
                    if now_loop - last_ping >= WS_HEARTBEAT_INTERVAL:
                        await ws.send(json.dumps({"method": "ping"}))
                        last_ping = now_loop
                        pong_deadline = now_loop + WS_PONG_TIMEOUT
                    if pong_deadline and now_loop > pong_deadline:
                        raise ConnectionError("MEXC market pong timeout")
                    if now_loop - connected_at > WS_STALE_SYMBOL_TIMEOUT:
                        stale = _stale_symbols(_mexc_ws_depth_ts, current_symbols)
                        if stale:
                            _clear_mexc_market_cache(current_symbols)
                            raise ConnectionError(f"MEXC stale top-of-book >{WS_STALE_SYMBOL_TIMEOUT}s: {', '.join(stale[:6])}")
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1)
                    except asyncio.TimeoutError:
                        continue
                    msg = json.loads(raw)
                    channel = msg.get("channel")
                    data = msg.get("data") or {}
                    now_ts = time.time()
                    if channel == "pong":
                        pong_deadline = 0.0
                        continue
                    if channel == "push.ticker":
                        sym = (data.get("symbol") or msg.get("symbol") or "").replace("_USDT", "")
                        if sym not in current_symbols:
                            continue
                        try:
                            _mexc_ws_prices[sym] = float(data.get("lastPrice"))
                            _mexc_ws_prices_ts[sym] = now_ts
                            bid1 = float(data.get("bid1") or data.get("maxBidPrice") or 0)
                            ask1 = float(data.get("ask1") or data.get("minAskPrice") or 0)
                            top = _mexc_top_summary(
                                f"{sym}_USDT",
                                bid1,
                                ask1,
                                _mexc_ws_depths.get(sym),
                                received_ts=now_ts,
                                server_ts=_first_payload_ts(data, "E", "T", "t", "ts", "timestamp", "time"),
                            )
                            if top:
                                _mexc_ws_tops[sym] = top
                                _mexc_ws_tops_ts[sym] = now_ts
                                _mexc_ws_depths[sym] = top
                                _mexc_ws_depth_ts[sym] = now_ts
                                _spreads[sym] = top
                                _spread_updated_at[sym] = now_ts
                        except (TypeError, ValueError):
                            pass
                    elif channel == "push.depth":
                        symbol = msg.get("symbol") or data.get("symbol") or ""
                        sym = symbol.replace("_USDT", "")
                        ob = _merge_mexc_depth_update(
                            symbol,
                            data.get("asks") or [],
                            data.get("bids") or [],
                            data.get("version"),
                        )
                        if sym and ob:
                            existing = _mexc_ws_depths.get(sym, {})
                            existing.update({
                                "bid_qty_2": ob.get("bid_qty_2"),
                                "ask_qty_2": ob.get("ask_qty_2"),
                                "bid_qty_1": ob.get("bid_qty_1"),
                                "ask_qty_1": ob.get("ask_qty_1"),
                                "bid_qty": ob.get("bid_qty"),
                                "ask_qty": ob.get("ask_qty"),
                                "ask_levels": ob.get("ask_levels"),
                                "bid_levels": ob.get("bid_levels"),
                                "depth_version": data.get("version"),
                                "depth_received_ts": now_ts,
                                "depth_server_ts": _first_payload_ts(data, "E", "T", "t", "ts", "timestamp", "time"),
                            })
                            if sym in _mexc_ws_tops:
                                _mexc_ws_depths[sym] = existing
                                _mexc_ws_depth_ts[sym] = _mexc_ws_tops_ts.get(sym, now_ts)
                                _spreads[sym] = existing
                                _spread_updated_at[sym] = _mexc_ws_depth_ts[sym]
                            elif await _mexc_ws_depth_is_sane(symbol, ob):
                                _mexc_ws_depths[sym] = ob
                                _mexc_ws_depth_ts[sym] = now_ts
                                _spreads[sym] = ob
                                _spread_updated_at[sym] = now_ts
        except Exception as e:
            print(f"[WS] MEXC reconnect: {e}")
            await asyncio.sleep(2)


async def _binance_market_ws_loop():
    while True:
        symbols = _ws_symbols_snapshot()
        if not symbols:
            await asyncio.sleep(1)
            continue
        streams = []
        for symbol in symbols:
            stream_symbol = f"{_canonical(symbol).lower()}usdt"
            streams.extend((f"{stream_symbol}@bookTicker", f"{stream_symbol}@depth5@100ms"))
        url = "wss://fstream.binance.com/stream?streams=" + "/".join(streams)
        ws = None
        try:
            current_symbols = symbols
            subscribed = [f"{_canonical(s).upper()}USDT" for s in current_symbols]
            connected_at = time.time()
            last_msg_at = connected_at
            ws = await BOT_SESSION.open_ws(
                url,
                autoping=True,
                heartbeat=WS_HEARTBEAT_INTERVAL,
                receive_timeout=None,
                max_msg_size=2 * 1024 * 1024,
            )
            _binance_ws_diag.update({
                "last_connected_at": connected_at,
                "last_stream_url": url,
                "subscribed_symbols": subscribed,
                "gram_in_stream_url": "GRAMUSDT" in subscribed and "gramusdt@bookTicker" in url,
            })
            print(
                f"[WS] Binance market connected: {len(current_symbols)} symbols | "
                f"GRAMUSDT in stream={_binance_ws_diag['gram_in_stream_url']}"
            )
            while True:
                if _ws_symbols_snapshot() != current_symbols:
                    break
                if time.time() - last_msg_at > WS_CHANNEL_IDLE_TIMEOUT:
                    raise ConnectionError(f"Binance channel idle >{WS_CHANNEL_IDLE_TIMEOUT}s")
                try:
                    event = await asyncio.wait_for(ws.receive(), timeout=1)
                except asyncio.TimeoutError:
                    continue
                if event.type == aiohttp.WSMsgType.TEXT:
                    last_msg_at = time.time()
                    msg = json.loads(event.data)
                elif event.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR):
                    raise ConnectionError(f"Binance websocket closed: {ws.exception()}")
                else:
                    continue
                data = msg.get("data") or msg
                symbol = data.get("s")
                bid = data.get("b")
                ask = data.get("a")
                is_depth = isinstance(bid, list) and isinstance(ask, list)
                if symbol and bid and ask and is_depth:
                    previous_book = _binance_orderbook_levels.get(symbol)
                    depth_book = _depth_summary_from_levels(symbol, ask, bid)
                    if not depth_book:
                        continue
                    now_ts = time.time()
                    depth_book.update({
                        "received_ts": now_ts,
                        "event_ts": _first_payload_ts(data, "E"),
                        "transaction_ts": _first_payload_ts(data, "T"),
                    })
                    _binance_orderbook_levels[symbol] = depth_book
                    _binance_books[symbol] = depth_book
                    _binance_books_ts[symbol] = now_ts
                    _binance_ws_prices[symbol] = (float(depth_book["bid"]) + float(depth_book["ask"])) / 2
                    _binance_ws_prices_ts[symbol] = now_ts
                    coin = next(
                        (item for item in current_symbols if f"{_canonical(item)}USDT" == symbol),
                        symbol.removesuffix("USDT"),
                    )
                    _update_reference_signal_state(coin, depth_book, previous_book)
                elif symbol and bid and ask:
                    bid_f = float(bid)
                    ask_f = float(ask)
                    now_ts = time.time()
                    previous_book = _binance_orderbook_levels.get(symbol, {})
                    top_book = {
                        "bid": bid_f,
                        "ask": ask_f,
                        "bid_qty_1": float(data.get("B") or previous_book.get("bid_qty_1") or 0),
                        "ask_qty_1": float(data.get("A") or previous_book.get("ask_qty_1") or 0),
                        "bid_levels": previous_book.get("bid_levels", []),
                        "ask_levels": previous_book.get("ask_levels", []),
                        "received_ts": now_ts,
                        "event_ts": _first_payload_ts(data, "E"),
                        "transaction_ts": _first_payload_ts(data, "T"),
                    }
                    _binance_books[symbol] = top_book
                    _binance_books_ts[symbol] = now_ts
                    _binance_ws_prices[symbol] = (bid_f + ask_f) / 2
                    _binance_ws_prices_ts[symbol] = now_ts
        except Exception as e:
            _binance_ws_diag.update({
                "last_reconnect_at": time.time(),
                "last_reconnect_reason": str(e),
            })
            print(f"[WS] Binance reconnect: {e}")
            await asyncio.sleep(2)
        finally:
            if ws is not None and not ws.closed:
                await ws.close()


def _run_mexc_market_ws():
    asyncio.run(_mexc_market_ws_loop())


def _run_binance_market_ws():
    asyncio.run(_binance_market_ws_loop())


def _payload_items(data) -> list[dict]:
    if isinstance(data, list):
        return [item for item in data if isinstance(item, dict)]
    if isinstance(data, dict):
        return [data]
    return []


def _private_position_symbol(position: dict) -> str:
    return _canonical(str(position.get("symbol") or "").replace("_USDT", "")).upper()


def _private_ws_healthy(max_age: float = 30.0) -> bool:
    if not _mexc_private_ws_diag.get("logged_in"):
        return False
    last_seen = max(
        float(_mexc_private_ws_diag.get("last_login_at") or 0),
        float(_mexc_private_ws_diag.get("last_filter_at") or 0),
        float(_mexc_private_ws_diag.get("last_position_at") or 0),
        float(_mexc_private_ws_diag.get("last_asset_at") or 0),
        float(_mexc_private_ws_diag.get("last_order_at") or 0),
        float(_mexc_private_ws_diag.get("last_deal_at") or 0),
    )
    return bool(last_seen and time.time() - last_seen <= max_age)


def _private_positions_response(symbol: str | None = None, max_age: float = 5.0,
                                allow_empty_if_ws_healthy: bool = True) -> dict | None:
    now_ts = time.time()
    wanted = _canonical(symbol).upper() if symbol else None
    positions = []
    source = OPEN_POSITIONS or _mexc_private_positions
    for sym, pos in list(source.items()):
        if wanted and sym != wanted:
            continue
        updated_at = float(pos.get("_updated_at") or _mexc_private_positions_ts.get(sym, 0.0) or 0.0)
        if updated_at and now_ts - updated_at > max_age:
            continue
        try:
            if float(pos.get("holdVol", 0) or 0) <= 0:
                continue
        except (TypeError, ValueError):
            continue
        positions.append(dict(pos))
    if not positions:
        if allow_empty_if_ws_healthy and _private_ws_healthy():
            return {"success": True, "data": []}
        return None
    return {"success": True, "data": positions}


def _private_asset_response(max_age: float = 30.0) -> dict | None:
    if BALANCE.get("updated_at") and time.time() - float(BALANCE.get("updated_at", 0)) <= max_age:
        return {
            "success": True,
            "data": {
                "currency": "USDT",
                "equity": BALANCE.get("equity", 0),
                "cashBalance": BALANCE.get("USDT", 0),
                "availableBalance": BALANCE.get("available", 0),
                "unrealized": BALANCE.get("unrealized", 0),
            },
        }
    if _mexc_private_asset and time.time() - _mexc_private_asset_ts <= max_age:
        return {"success": True, "data": dict(_mexc_private_asset)}
    return None


def _position_matches_coin(position: dict, coin: str) -> bool:
    return _canonical(str(position.get("symbol") or "").replace("_USDT", "")).upper() == _canonical(coin).upper()


def _open_positions_for_close(coin: str) -> dict:
    symbol = f"{_canonical(coin).upper()}_USDT"
    raw = _private_positions_response(coin)
    if raw and raw.get("data"):
        return raw
    try:
        raw = get_open_positions(symbol)
        if raw.get("success") and any(_position_matches_coin(p, coin) for p in raw.get("data", [])):
            return raw
    except Exception:
        pass
    return get_open_positions()


async def _open_positions_for_close_async(coin: str) -> dict:
    symbol = f"{_canonical(coin).upper()}_USDT"
    raw = _private_positions_response(coin)
    if raw and raw.get("data"):
        return raw
    try:
        raw = await get_open_positions_async(symbol)
        if raw.get("success") and any(_position_matches_coin(p, coin) for p in raw.get("data", [])):
            return raw
    except Exception:
        pass
    return await get_open_positions_async()


def _apply_private_position_update(position: dict, now_ts: float):
    sym = _private_position_symbol(position)
    if not sym:
        return
    try:
        hold_vol = float(position.get("holdVol", 0) or 0)
    except (TypeError, ValueError):
        hold_vol = 0.0
    if hold_vol <= 0:
        _mexc_private_positions.pop(sym, None)
        _mexc_private_positions_ts.pop(sym, None)
        OPEN_POSITIONS.pop(sym, None)
        return
    enriched = dict(position)
    enriched["_updated_at"] = now_ts
    _mexc_private_positions[sym] = enriched
    _mexc_private_positions_ts[sym] = now_ts
    OPEN_POSITIONS[sym] = enriched


def _apply_private_asset_update(asset: dict, now_ts: float):
    global _mexc_private_asset, _mexc_private_asset_ts
    if not isinstance(asset, dict):
        return
    merged = dict(_mexc_private_asset)
    merged.update(asset)
    _mexc_private_asset = merged
    _mexc_private_asset_ts = now_ts
    if asset.get("currency") not in (None, "", "USDT"):
        return

    def _asset_value(keys: tuple[str, ...], fallback: float) -> float:
        for key in keys:
            if key in asset and asset.get(key) not in (None, ""):
                try:
                    return float(asset.get(key))
                except (TypeError, ValueError):
                    return fallback
        return fallback

    BALANCE.update({
        "USDT": _asset_value(("cashBalance", "balance", "availableCash"), float(BALANCE.get("USDT", 0) or 0)),
        "equity": _asset_value(("equity",), float(BALANCE.get("equity", 0) or 0)),
        "available": _asset_value(("availableBalance", "available", "availableOpen"), float(BALANCE.get("available", 0) or 0)),
        "unrealized": _asset_value(("unrealized",), float(BALANCE.get("unrealized", 0) or 0)),
        "updated_at": now_ts,
        "source": "private_ws",
    })
    _mexc_private_ws_diag["last_asset_at"] = now_ts


def _clear_global_position(coin: str):
    sym = _canonical(coin).upper()
    OPEN_POSITIONS.pop(sym, None)
    _mexc_private_positions.pop(sym, None)
    _mexc_private_positions_ts.pop(sym, None)


async def _mexc_private_ws_apply_filter(ws, symbols: tuple[str, ...]):
    rules = [f"{sym}_USDT" for sym in symbols]
    filters = [
        {"filter": "order", "rules": rules},
        {"filter": "order.deal", "rules": rules},
        {"filter": "position", "rules": rules},
        {"filter": "asset"},
    ]
    await ws.send(json.dumps({"method": "personal.filter", "param": {"filters": filters}}))
    _mexc_private_ws_diag["last_filter_at"] = time.time()
    _mexc_private_ws_diag["subscribed_symbols"] = list(rules)


async def _mexc_private_ws_loop():
    if not WEB_TOKEN:
        return
    while True:
        try:
            async with websockets.connect("wss://contract.mexc.com/edge", ping_interval=None, max_queue=128) as ws:
                _mexc_private_ws_diag.update({
                    "last_connected_at": time.time(),
                    "logged_in": False,
                    "last_reconnect_reason": "",
                })
                await ws.send(json.dumps({
                    "subscribe": False,
                    "method": "login",
                    "param": {"token": WEB_TOKEN},
                }))
                current_symbols = tuple()
                last_ping = time.time()
                pong_deadline = 0.0
                print("[WS] MEXC private connected")
                while True:
                    symbols = _ws_symbols_snapshot()
                    if _mexc_private_ws_diag.get("logged_in") and symbols != current_symbols:
                        await _mexc_private_ws_apply_filter(ws, symbols)
                        current_symbols = symbols
                    now_loop = time.time()
                    if now_loop - last_ping >= WS_HEARTBEAT_INTERVAL:
                        await ws.send(json.dumps({"method": "ping"}))
                        last_ping = now_loop
                        pong_deadline = now_loop + WS_PONG_TIMEOUT
                    if pong_deadline and now_loop > pong_deadline:
                        raise ConnectionError("MEXC private pong timeout")
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=2)
                    except asyncio.TimeoutError:
                        continue
                    msg = json.loads(raw)
                    channel = msg.get("channel")
                    data = msg.get("data")
                    now_ts = time.time()
                    if channel == "pong":
                        pong_deadline = 0.0
                    elif channel == "rs.login":
                        if data == "success" or (isinstance(data, dict) and data.get("code") == 0):
                            _mexc_private_ws_diag["logged_in"] = True
                            _mexc_private_ws_diag["last_login_at"] = now_ts
                            await _mexc_private_ws_apply_filter(ws, symbols)
                            current_symbols = symbols
                            print("[WS] MEXC private login ok")
                        else:
                            raise RuntimeError(f"private ws login failed: {data}")
                    elif channel == "push.personal.position":
                        for item in _payload_items(data):
                            _apply_private_position_update(item, now_ts)
                        _mexc_private_ws_diag["last_position_at"] = now_ts
                    elif channel == "push.personal.order":
                        for item in _payload_items(data):
                            order_id = item.get("orderId") or item.get("id") or item.get("externalOid")
                            if order_id:
                                _mexc_private_orders[str(order_id)] = item
                        _mexc_private_ws_diag["last_order_at"] = now_ts
                    elif channel == "push.personal.order.deal":
                        for item in _payload_items(data):
                            _mexc_private_deals.append({"ts": now_ts, **item})
                        _mexc_private_ws_diag["last_deal_at"] = now_ts
                    elif channel == "push.personal.asset":
                        for item in _payload_items(data):
                            _apply_private_asset_update(item, now_ts)
                        if not _payload_items(data):
                            _mexc_private_ws_diag["last_asset_at"] = now_ts
                    elif channel == "rs.error":
                        print(f"[WS] MEXC private error: {data}")
        except Exception as e:
            _mexc_private_ws_diag.update({
                "last_reconnect_at": time.time(),
                "last_reconnect_reason": str(e),
                "logged_in": False,
            })
            print(f"[WS] MEXC private reconnect: {e}")
            await asyncio.sleep(2)


def _run_mexc_private_ws():
    asyncio.run(_mexc_private_ws_loop())


def _real_pair_key(symbol: str, side: str) -> str:
    return f"{_canonical(symbol).upper()}:{side.upper()}"


def _timestamp_value(value) -> float:
    if not value:
        return 0.0
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, datetime):
        return value.timestamp()
    if isinstance(value, str):
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
            try:
                return datetime.strptime(value.split(".")[0], fmt).timestamp()
            except ValueError:
                continue
    return 0.0


def _closed_after_app_start(value) -> bool:
    return _timestamp_value(value) >= APP_STARTED_AT


def _real_cleanup_bans(now_ts: float | None = None):
    now_ts = time.time() if now_ts is None else now_ts
    expired = [key for key, ban in _real_auto_bans.items() if ban.get("until", 0) <= now_ts]
    for key in expired:
        _real_auto_bans.pop(key, None)


def _ban_was_manually_cleared(clears: dict[str, dict], key: str, reason: str,
                              now_ts: float | None = None) -> bool:
    now_ts = time.time() if now_ts is None else now_ts
    expired = [k for k, item in clears.items() if item.get("until", 0) <= now_ts]
    for expired_key in expired:
        clears.pop(expired_key, None)
    item = clears.get(key)
    if not item:
        return False
    return item.get("reason") == reason


def _real_ban_pair(symbol: str, side: str, reason: str, now_ts: float | None = None):
    now_ts = time.time() if now_ts is None else now_ts
    key = _real_pair_key(symbol, side)
    until = now_ts + PAPER2_OPTIMIZER["ban_minutes"] * 60
    if _ban_was_manually_cleared(_real_manual_ban_clears, key, reason, now_ts):
        return
    current = _real_auto_bans.get(key)
    if current and current.get("until", 0) >= until - 1:
        return
    _real_auto_bans[key] = {"until": until, "reason": reason}
    print(f"[LIVE][BAN] {key} for {PAPER2_OPTIMIZER['ban_minutes']}m: {reason}")


def _real_recent_pair_trades(symbol: str, side: str) -> list[dict]:
    canonical = _canonical(symbol).upper()
    pair = side.upper()
    trades = db.get_trade_history(limit=500)
    result = [
        t for t in trades
        if _canonical(t.get("symbol", "")).upper() == canonical and str(t.get("side", "")).upper() == pair
        and _closed_after_app_start(t.get("closed_at"))
    ]
    return result[:PAPER2_OPTIMIZER["recent_trades"]]


def _real_pair_stats(symbol: str, side: str) -> dict:
    trades = _real_recent_pair_trades(symbol, side)
    pnl = sum(float(t.get("pnl") or 0.0) for t in trades)
    wins = sum(1 for t in trades if (t.get("pnl") or 0) > 0)
    losses = sum(1 for t in trades if (t.get("pnl") or 0) < 0)
    stops = sum(1 for t in trades if str(t.get("reason") or "").startswith("stop-against"))
    stop_streak = 0
    for t in trades:
        if str(t.get("reason") or "").startswith("stop-against"):
            stop_streak += 1
        else:
            break
    total = len(trades)
    return {
        "total": total,
        "pnl": pnl,
        "wins": wins,
        "losses": losses,
        "winrate": wins / total * 100 if total else 0.0,
        "stops": stops,
        "stop_rate": stops / total * 100 if total else 0.0,
        "stop_streak": stop_streak,
    }


def _real_refresh_auto_bans(now_ts: float | None = None):
    now_ts = time.time() if now_ts is None else now_ts
    _real_cleanup_bans(now_ts)
    trades = db.get_trade_history(limit=500)
    pairs = {
        (t.get("symbol"), t.get("side"))
        for t in trades
        if t.get("symbol") and t.get("side") and _closed_after_app_start(t.get("closed_at"))
    }
    min_trades = PAPER2_OPTIMIZER["min_trades_for_rating"]
    for symbol, side in pairs:
        stats = _real_pair_stats(symbol, side)
        if stats["stop_streak"] >= PAPER2_OPTIMIZER["ban_stop_streak"]:
            _real_ban_pair(symbol, side, f"{stats['stop_streak']} stop-against in a row", now_ts)
        elif stats["total"] >= min_trades and stats["stop_rate"] >= PAPER2_OPTIMIZER["ban_stop_rate_pct"]:
            _real_ban_pair(symbol, side, f"stop rate {stats['stop_rate']:.1f}%", now_ts)
        elif stats["total"] >= min_trades and stats["pnl"] <= PAPER2_OPTIMIZER["ban_loss_pnl"]:
            _real_ban_pair(symbol, side, f"recent pnl {stats['pnl']:.2f}", now_ts)


def _real_candidate_score(symbol: str, side: str, deviation_abs: float, threshold: float,
                          spread_pct: float | None) -> tuple[float, dict]:
    stats = _real_pair_stats(symbol, side)
    strength = deviation_abs / threshold if threshold > 0 else 0.0
    score = strength
    if stats["total"] >= PAPER2_OPTIMIZER["min_trades_for_rating"]:
        score += stats["pnl"] * 0.20
        score += (stats["winrate"] - 50.0) / 20.0
        score -= stats["stops"] * 0.15
        score -= stats["stop_streak"] * 0.75
    if spread_pct is not None:
        score -= max(0.0, spread_pct - 0.05) * 2.0
    return score, stats


def _real_adaptive_margin(base_margin: float, stats: dict, score: float,
                          equity: float, settings: dict) -> float:
    max_margin = PAPER2_OPTIMIZER.get("max_margin_usdt", settings.get("max_margin_usdt", MAX_MARGIN_USDT))
    multiplier = 1.0
    if stats["total"] >= PAPER2_OPTIMIZER["min_trades_for_rating"]:
        if stats["pnl"] >= PAPER2_OPTIMIZER["strong_pnl"] and stats["winrate"] >= PAPER2_OPTIMIZER["strong_winrate"]:
            multiplier = PAPER2_OPTIMIZER["strong_margin_multiplier"]
        elif stats["pnl"] < 0 or stats["winrate"] < 45:
            multiplier = PAPER2_OPTIMIZER["weak_margin_multiplier"]
    if score >= 3.0:
        multiplier = max(multiplier, 1.25)
    margin = base_margin * multiplier
    return max(MIN_MARGIN_USDT, min(margin, max_margin, equity * 0.60))


def _real_strategy_sort_key(coin: str, mexc: dict, binance: dict) -> tuple[float, float, str]:
    canonical = _canonical(coin).upper()
    threshold = ENTRY_THRESHOLDS.get(canonical, DEFAULT_ENTRY_THRESHOLD)
    m_price = mexc.get(coin)
    b_price = binance.get(f"{canonical}USDT")
    if not m_price or not b_price or threshold <= 0:
        return (0.0, 0.0, coin)
    deviation = _price_deviation(coin, m_price, b_price)
    side = "LONG" if deviation > 0 else "SHORT"
    spread_pct = _spreads.get(coin, {}).get("spread_pct") if isinstance(_spreads.get(coin), dict) else None
    score, _ = _real_candidate_score(coin, side, abs(deviation), threshold, spread_pct)
    return (-score, -abs(deviation) / threshold, coin)


def _fresh_orderbook_summary(coin: str, max_age: float = ORDERBOOK_PREFLIGHT_MAX_AGE,
                             allow_rest: bool = True) -> dict | None:
    now_ts = time.time()
    if not allow_rest:
        ob = _mexc_ws_depths.get(coin)
        if ob and now_ts - _mexc_ws_depth_ts.get(coin, 0) <= max(max_age, MEXC_WS_TOP_MAX_AGE):
            return ob
        return None
    ob = _spreads.get(coin)
    if ob and now_ts - _spread_updated_at.get(coin, 0) <= max_age:
        return ob
    ob = get_orderbook_summary(f"{coin}_USDT")
    if ob is not None:
        _spreads[coin] = ob
        _spread_updated_at[coin] = now_ts
    return ob


async def _fresh_orderbook_summary_async(coin: str, max_age: float = ORDERBOOK_PREFLIGHT_MAX_AGE,
                                         allow_rest: bool = True) -> dict | None:
    now_ts = time.time()
    if not allow_rest:
        ob = _mexc_ws_depths.get(coin)
        if ob and now_ts - _mexc_ws_depth_ts.get(coin, 0) <= max(max_age, MEXC_WS_TOP_MAX_AGE):
            return ob
        return None
    ob = _spreads.get(coin)
    if ob and now_ts - _spread_updated_at.get(coin, 0) <= max_age:
        return ob
    ob = await get_orderbook_summary_async(f"{coin}_USDT")
    if ob is not None:
        _spreads[coin] = ob
        _spread_updated_at[coin] = now_ts
    return ob


def _real_executable_change_pct(coin: str, entry_price: float, side: str,
                                fallback_price: float | None = None,
                                allow_rest: bool = False) -> tuple[float, float]:
    ob = _fresh_orderbook_summary(coin, max_age=0.5, allow_rest=allow_rest)
    executable_exit = fallback_price or 0.0
    if ob:
        executable_exit = ob.get("bid", executable_exit) if side == "LONG" else ob.get("ask", executable_exit)
    if not entry_price or entry_price <= 0 or not executable_exit:
        return 0.0, executable_exit
    if side == "LONG":
        return (executable_exit - entry_price) / entry_price * 100, executable_exit
    return (entry_price - executable_exit) / entry_price * 100, executable_exit


async def _real_executable_change_pct_async(coin: str, entry_price: float, side: str,
                                            fallback_price: float | None = None,
                                            allow_rest: bool = False) -> tuple[float, float]:
    ob = await _fresh_orderbook_summary_async(coin, max_age=0.5, allow_rest=allow_rest)
    executable_exit = fallback_price or 0.0
    if ob:
        executable_exit = ob.get("bid", executable_exit) if side == "LONG" else ob.get("ask", executable_exit)
    if not entry_price or entry_price <= 0 or not executable_exit:
        return 0.0, executable_exit
    if side == "LONG":
        return (executable_exit - entry_price) / entry_price * 100, executable_exit
    return (entry_price - executable_exit) / entry_price * 100, executable_exit


async def _real_convergence_state_async(coin: str, side: str,
                                        fallback_mexc_price: float | None,
                                        fallback_binance_price: float | None) -> tuple[bool, float]:
    ob = await _fresh_orderbook_summary_async(coin, max_age=0.5, allow_rest=False)
    binance_bid, binance_ask = _binance_bid_ask(f"{_canonical(coin)}USDT")
    side = (side or "").upper()

    if side == "LONG" and ob and binance_bid:
        mexc_bid = _comparison_price(coin, ob.get("bid"), "mexc")
        binance_bid_cmp = _comparison_price(coin, binance_bid, "binance")
        if mexc_bid and binance_bid_cmp:
            remaining_gap = (binance_bid_cmp - mexc_bid) / mexc_bid
            return remaining_gap <= CLOSE_THRESHOLD, remaining_gap * 100

    if side == "SHORT" and ob and binance_ask:
        mexc_ask = _comparison_price(coin, ob.get("ask"), "mexc")
        binance_ask_cmp = _comparison_price(coin, binance_ask, "binance")
        if mexc_ask and binance_ask_cmp:
            remaining_gap = (mexc_ask - binance_ask_cmp) / binance_ask_cmp
            return remaining_gap <= CLOSE_THRESHOLD, remaining_gap * 100

    deviation = _price_deviation(coin, fallback_mexc_price, fallback_binance_price)
    return False, deviation * 100


def _mexc_tick_size(symbol: str) -> float:
    now_ts = time.time()
    cached = _mexc_tick_cache.get(symbol)
    if cached and now_ts - cached[0] <= MEXC_TICK_CACHE_TTL:
        return cached[1]
    scale = int(get_contract_size(symbol).get("priceScale", 4))
    tick = 10 ** (-scale)
    _mexc_tick_cache[symbol] = (now_ts, tick)
    return tick


async def _mexc_tick_size_async(symbol: str) -> float:
    now_ts = time.time()
    cached = _mexc_tick_cache.get(symbol)
    if cached and now_ts - cached[0] <= MEXC_TICK_CACHE_TTL:
        return cached[1]
    scale = int((await get_contract_size_async(symbol)).get("priceScale", 4))
    tick = 10 ** (-scale)
    _mexc_tick_cache[symbol] = (now_ts, tick)
    return tick


async def _binance_tick_size_async(symbol: str) -> float:
    normalized = symbol.upper()
    if not normalized.endswith("USDT"):
        normalized = f"{normalized}USDT"
    now_ts = time.time()
    cached = _binance_tick_cache.get(normalized)
    if cached and now_ts - cached[0] <= BINANCE_TICK_CACHE_TTL:
        return cached[1]
    ticks = await fetch_binance_tick_sizes_async([normalized])
    tick = float(ticks.get(normalized) or 0.0)
    if tick <= 0:
        tick = _exchange_tick(normalized.replace("USDT", ""), "binance")
    if tick <= 0:
        tick = 0.001
    _binance_tick_cache[normalized] = (now_ts, tick)
    return tick


async def _min_spread_entry_async(coin: str) -> float:
    binance_tick = await _binance_tick_size_async(f"{_canonical(coin)}USDT")
    return 2 * binance_tick


def _raw_entry_delta(side_label: str, mexc_bid: float, mexc_ask: float,
                     binance_bid: float, binance_ask: float) -> float:
    if side_label == "LONG":
        return float(binance_bid) - float(mexc_ask)
    if side_label == "SHORT":
        return float(mexc_bid) - float(binance_ask)
    return 0.0


def _raw_exit_spread(side_label: str, mexc_bid: float, mexc_ask: float,
                     binance_bid: float, binance_ask: float) -> float:
    if side_label == "LONG":
        return float(binance_bid) - float(mexc_bid)
    if side_label == "SHORT":
        return float(mexc_ask) - float(binance_ask)
    return 0.0


def _set_post_close_scan_pause(reason: str, pause: int | None = None):
    global _market_scan_resume_at
    pause = random.randint(POST_CLOSE_SCAN_PAUSE_MIN, POST_CLOSE_SCAN_PAUSE_MAX) if pause is None else pause
    _market_scan_resume_at = time.time() + pause
    print(f"[COOLDOWN] market scan paused {pause}s after {reason}")
    return pause


async def _max_leverage_cached_async(symbol: str) -> int:
    now_ts = time.time()
    cached = _max_leverage_cache.get(symbol)
    if cached and now_ts - cached[0] <= MAX_LEVERAGE_CACHE_TTL:
        return cached[1]
    max_lev = await get_max_leverage_async(symbol)
    _max_leverage_cache[symbol] = (now_ts, max_lev)
    return max_lev


def _mexc_spread_allowed(symbol: str, ob: dict) -> tuple[bool, str]:
    spread_pct = float(ob.get("spread_pct") or 999)
    spread_amount = float(ob.get("spread_amount") or 0)
    tick = _mexc_tick_size(symbol)
    if spread_pct > MAX_MEXC_TICK_SPREAD_PCT:
        return False, f"спред {spread_pct:.3f}% > {MAX_MEXC_TICK_SPREAD_PCT}%"
    if spread_amount > tick + (tick * 1e-6):
        return False, f"спред {spread_amount:.8f} > tick {tick:.8f}"
    return True, ""


async def _mexc_spread_allowed_async(symbol: str, ob: dict) -> tuple[bool, str]:
    spread_pct = float(ob.get("spread_pct") or 999)
    spread_amount = float(ob.get("spread_amount") or 0)
    tick = await _mexc_tick_size_async(symbol)
    if spread_pct > MAX_MEXC_TICK_SPREAD_PCT:
        return False, f"спред {spread_pct:.3f}% > {MAX_MEXC_TICK_SPREAD_PCT}%"
    if spread_amount > tick + (tick * 1e-6):
        return False, f"спред {spread_amount:.8f} > tick {tick:.8f}"
    return True, ""


def _ceil_for_entry_compare(value: float | int | None) -> float:
    if value is None:
        return 0.0
    factor = 10 ** ENTRY_COMPARE_DECIMALS
    return math.ceil(float(value) * factor) / factor


def _legacy_orderbook_sized_entry(coin: str, side_label: str, requested_vol: float) -> tuple[bool, float, str, dict | None]:
    ob = _fresh_orderbook_summary(coin)
    if not ob:
        return False, 0.0, "стакан недоступний", None

    side_qty_key = "ask_qty_1" if side_label == "LONG" else "bid_qty_1"
    available = float(ob.get(side_qty_key) or 0)
    depth_fraction = float(_settings.get("entry_depth_fraction", ORDERBOOK_DEPTH_FRACTION))
    safe_capacity = available * min(0.90, max(0.10, depth_fraction))
    if requested_vol <= safe_capacity:
        return True, requested_vol, "", ob

    symbol = f"{coin}_USDT"
    contract = get_contract_size(symbol)
    min_vol = float(contract.get("minVol", 1))
    vol_scale = int(contract.get("volScale", 0))
    factor = 10 ** max(0, vol_scale)
    adjusted_vol = math.floor(max(0.0, safe_capacity) * factor + 1e-12) / factor
    if adjusted_vol < min_vol:
        return (
            False,
            0.0,
            f"стакан {side_qty_key}={available:.4f} < мінімум {min_vol} для входу",
            ob,
        )

    return (
        True,
        adjusted_vol,
        f"зменшено vol {requested_vol} -> {adjusted_vol}, бо {side_qty_key}={available:.4f}",
        ob,
    )


def _orderbook_allows_entry(coin: str, side_label: str, vol: float) -> tuple[bool, str, dict | None]:
    ok, _, reason, ob = _orderbook_sized_entry(coin, side_label, vol)
    return ok, reason, ob


async def _legacy_orderbook_sized_entry_async(coin: str, side_label: str, requested_vol: float,
                                              allow_rest: bool = True) -> tuple[bool, float, str, dict | None]:
    ob = await _fresh_orderbook_summary_async(coin, allow_rest=allow_rest)
    if not ob:
        return False, 0.0, "стакан недоступний", None

    side_qty_key = "ask_qty_1" if side_label == "LONG" else "bid_qty_1"
    available = float(ob.get(side_qty_key) or 0)
    depth_fraction = float(_settings.get("entry_depth_fraction", ORDERBOOK_DEPTH_FRACTION))
    safe_capacity = available * min(0.90, max(0.10, depth_fraction))

    if requested_vol <= safe_capacity:
        return True, requested_vol, "", ob

    symbol = f"{coin}_USDT"
    contract = await get_contract_size_async(symbol)
    min_vol = float(contract.get("minVol", 1))
    vol_scale = int(contract.get("volScale", 0))
    factor = 10 ** max(0, vol_scale)
    adjusted_vol = math.floor(max(0.0, safe_capacity) * factor + 1e-12) / factor
    if adjusted_vol < min_vol:
        return False, 0.0, f"стакан {side_qty_key}={available:.4f} < мінімум {min_vol} для входу", ob

    return True, adjusted_vol, f"зменшено vol {requested_vol} -> {adjusted_vol}, бо {side_qty_key}={available:.4f}", ob


async def _orderbook_allows_entry_async(coin: str, side_label: str, vol: float) -> tuple[bool, str, dict | None]:
    ok, _, reason, ob = await _orderbook_sized_entry_async(coin, side_label, vol)
    return ok, reason, ob


def _estimate_weighted_fill(levels: list, volume: float, side_label: str) -> dict | None:
    remaining = float(volume)
    filled = 0.0
    notional = 0.0
    worst_price = 0.0
    levels_used = 0
    if remaining <= 0 or not levels:
        return None
    for raw_price, raw_qty in levels:
        price = float(raw_price)
        quantity = float(raw_qty)
        if price <= 0 or quantity <= 0:
            continue
        take = min(remaining, quantity)
        filled += take
        notional += take * price
        remaining -= take
        worst_price = price
        levels_used += 1
        if remaining <= 1e-12:
            break
    if remaining > 1e-9 or filled <= 0:
        return None
    average_price = notional / filled
    best_price = float(levels[0][0])
    slippage_ratio = (
        max(0.0, (average_price - best_price) / best_price)
        if side_label == "LONG"
        else max(0.0, (best_price - average_price) / best_price)
    )
    return {
        "average_price": average_price,
        "best_price": best_price,
        "limit_price": worst_price,
        "slippage_ratio": slippage_ratio,
        "levels_used": levels_used,
        "notional": notional,
    }


def _sized_entry_from_book(coin: str, side_label: str, requested_vol: float,
                           ob: dict, contract: dict,
                           expected_edge_ratio: float | None = None) -> tuple[bool, float, str, dict]:
    levels_key = "ask_levels" if side_label == "LONG" else "bid_levels"
    levels = list(ob.get(levels_key) or [])
    required_levels = max(2, int(_settings.get("toxic_flow_levels", TOXIC_FLOW_LEVELS)))
    if len(levels) < required_levels:
        return False, 0.0, f"need at least {required_levels} orderbook levels", ob
    total_available = sum(max(0.0, float(qty)) for _, qty in levels)
    depth_fraction = float(_settings.get("entry_depth_fraction", ORDERBOOK_DEPTH_FRACTION))
    safe_capacity = total_available * min(0.90, max(0.10, depth_fraction))
    min_vol = float(contract.get("minVol", 1))
    vol_scale = int(contract.get("volScale", 0))
    factor = 10 ** max(0, vol_scale)
    adjusted_vol = math.floor(min(requested_vol, safe_capacity) * factor + 1e-12) / factor
    if adjusted_vol < min_vol:
        return False, 0.0, f"safe depth {safe_capacity:.4f} < minimum {min_vol}", ob
    fill = _estimate_weighted_fill(levels, adjusted_vol, side_label)
    if not fill:
        return False, 0.0, "insufficient depth for a complete fill", ob
    max_share = min(0.95, max(0.05, float(_settings.get(
        "max_slippage_share_of_edge", MAX_SLIPPAGE_SHARE_OF_EDGE
    ))))
    if expected_edge_ratio and expected_edge_ratio > 0:
        allowed_slippage = expected_edge_ratio * max_share
        if fill["slippage_ratio"] >= allowed_slippage:
            return (
                False,
                0.0,
                f"slippage {fill['slippage_ratio'] * 100:.4f}% consumes "
                f"{fill['slippage_ratio'] / expected_edge_ratio * 100:.1f}% of the edge",
                {**ob, "preflight": fill},
            )
    checked_book = {**ob, "preflight": fill}
    reason = (
        f"VWAP={fill['average_price']:.8f}, slippage={fill['slippage_ratio'] * 100:.4f}%, "
        f"levels={fill['levels_used']}"
    )
    if adjusted_vol != requested_vol:
        reason = f"vol {requested_vol} -> {adjusted_vol}; {reason}"
    return True, adjusted_vol, reason, checked_book


# v3 entry preflight overrides the legacy best-level-only implementation above.
def _orderbook_sized_entry(coin: str, side_label: str, requested_vol: float,
                           expected_edge_ratio: float | None = None) -> tuple[bool, float, str, dict | None]:
    ob = _fresh_orderbook_summary(coin)
    if not ob:
        return False, 0.0, "orderbook unavailable", None
    contract = get_contract_size(f"{coin}_USDT")
    return _sized_entry_from_book(coin, side_label, requested_vol, ob, contract, expected_edge_ratio)


async def _orderbook_sized_entry_async(coin: str, side_label: str, requested_vol: float,
                                       allow_rest: bool = True,
                                       expected_edge_ratio: float | None = None) -> tuple[bool, float, str, dict | None]:
    ob = await _fresh_orderbook_summary_async(coin, allow_rest=allow_rest)
    if not ob:
        return False, 0.0, "orderbook unavailable", None
    contract = await get_contract_size_async(f"{coin}_USDT")
    return _sized_entry_from_book(coin, side_label, requested_vol, ob, contract, expected_edge_ratio)


def _take_profit_limit_price(reference_price: float, entry_price: float,
                             tick_size: float, side_label: str) -> float:
    tick = max(float(tick_size), 1e-12)
    if side_label == "LONG":
        target = max(float(reference_price), float(entry_price) + tick)
        return math.floor(target / tick + 1e-9) * tick
    target = min(float(reference_price), float(entry_price) - tick)
    return math.ceil(target / tick - 1e-9) * tick


async def _place_take_profit_async(symbol: str, side_label: str, volume: float,
                                   entry_price: float, reference_price: float) -> dict:
    tick = await _mexc_tick_size_async(symbol)
    tp_price = _take_profit_limit_price(reference_price, entry_price, tick, side_label)
    close_side = 4 if side_label == "LONG" else 2
    _record_submit_attempt()
    response = await close_position_async(
        symbol=symbol,
        side=close_side,
        vol=volume,
        price=tp_price,
        order_type=1,
        open_type=2,
    )
    if response.get("success"):
        _record_real_order()
    else:
        _handle_mexc_order_response(response)
    return {
        "success": bool(response.get("success")),
        "price": tp_price,
        "order_id": _order_id_from_response(response),
        "response": response,
    }


async def _flatten_unprotected_entry_async(symbol: str, side_label: str, volume: float) -> dict:
    close_side = 4 if side_label == "LONG" else 2
    _record_submit_attempt()
    response = await close_position_async(
        symbol=symbol,
        side=close_side,
        vol=volume,
        price=0,
        order_type=5,
        open_type=2,
    )
    if response.get("success"):
        _record_real_order()
    else:
        _handle_mexc_order_response(response)
    return response


def _wait_for_open_position(symbol: str, position_type: int, timeout_sec: float = 3.0) -> dict | None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            raw = get_open_positions(symbol)
            if raw.get("success"):
                for pos in raw.get("data", []):
                    if pos.get("symbol") != symbol:
                        continue
                    if int(pos.get("positionType", 0)) != position_type:
                        continue
                    if float(pos.get("holdVol", 0)) > 0:
                        return pos
        except Exception:
            pass
        time.sleep(0.4)
    return None


def _sync_pending_real_opens(raw_positions: dict | None, pos_set: set[str]):
    if not _pending_real_opens or not raw_positions or not raw_positions.get("success"):
        return
    positions = raw_positions.get("data") or []
    remaining = []
    for pending in _pending_real_opens:
        match = None
        for pos in positions:
            if pos.get("symbol") != pending["symbol"]:
                continue
            if int(pos.get("positionType", 0)) != pending["position_type"]:
                continue
            if float(pos.get("holdVol", 0)) > 0:
                match = pos
                break
        if match:
            coin = pending["coin"]
            real_entry = float(match.get("holdAvgPrice") or pending["entry_price"])
            _position_entry[coin] = {
                "entry_price": real_entry,
                "entry_binance": pending["entry_binance"],
                "entry_binance_bid": pending.get("entry_binance_bid"),
                "entry_binance_ask": pending.get("entry_binance_ask"),
                "opened_at": pending["opened_at"],
                "side": pending["side"],
                "entry_fee": 0.0,
                "initial_spread": pending.get("initial_spread"),
                "target_exit_spread": pending.get("target_exit_spread"),
                "entry_mexc_bid": pending.get("entry_mexc_bid"),
                "entry_mexc_ask": pending.get("entry_mexc_ask"),
                "entry_mexc_bid_qty": pending.get("entry_mexc_bid_qty"),
                "entry_mexc_ask_qty": pending.get("entry_mexc_ask_qty"),
                "zscore": pending.get("zscore"),
                "dynamic_threshold": pending.get("dynamic_threshold"),
                "toxic_confirmations": pending.get("toxic_confirmations"),
                "tp_price": pending.get("tp_price"),
                "tp_order_id": pending.get("tp_order_id"),
                "tp_placed_at": pending.get("tp_placed_at"),
                "position_confirmed_at": time.time(),
            }
            _position_open_time[coin] = pending["opened_at"]
            pos_set.add(coin)
            print(f"[ENTER] CONFIRMED {pending['side']} {coin} | market fill={real_entry:.4f} | cross={pending['leverage']}x vol={float(match.get('holdVol', pending['vol']))}")
        elif time.time() - pending["queued_at"] <= 8:
            remaining.append(pending)
        else:
            print(f"[ENTER] DROPPED {pending['side']} {pending['coin']}: позицію не підтверджено після market order")
    _pending_real_opens[:] = remaining


def _reconcile_take_profit_fills(pos_set: set[str]) -> None:
    if not _private_ws_healthy():
        return
    for coin, entry in list(_position_entry.items()):
        if coin in pos_set or not entry.get("tp_order_id") or not entry.get("position_confirmed_at"):
            continue
        if time.time() - float(entry.get("position_confirmed_at") or 0) < 0.25:
            continue
        print(f"[TP] FILLED {entry.get('side')} {coin} at limit {entry.get('tp_price')}")
        _position_entry.pop(coin, None)
        _position_open_time.pop(coin, None)
        _live_pos_set.discard(coin)
        _pending_real_opens[:] = [item for item in _pending_real_opens if item.get("coin") != coin]


def _history_positions_list(resp: dict) -> list[dict]:
    data = resp.get("data") if isinstance(resp, dict) else None
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        result = data.get("resultList")
        if isinstance(result, list):
            return result
    return []


def _float_value(payload: dict, *keys: str, default: float = 0.0) -> float:
    for key in keys:
        value = payload.get(key)
        if value is None or value == "":
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    return default


def _schedule_background(coro):
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)
    return task


def _save_real_close(record: dict, exchange_pos: dict | None = None):
    global _trade_stats
    exchange_pos = exchange_pos or {}
    has_exchange_fill = bool(exchange_pos)
    entry_price = _float_value(exchange_pos, "openAvgPrice", "holdAvgPrice", default=record["entry_price"])
    exit_price = _float_value(exchange_pos, "closeAvgPrice", "newCloseAvgPrice", default=record["exit_price"])
    volume = _float_value(exchange_pos, "closeVol", default=record["volume"])
    pnl = _float_value(exchange_pos, "realised", default=record["pnl"])
    pnl_percent = record["pnl_percent"]
    profit_ratio = exchange_pos.get("profitRatio")
    if profit_ratio not in (None, ""):
        try:
            pnl_percent = float(profit_ratio) * 100
        except (TypeError, ValueError):
            pass
    exit_fee = abs(_float_value(exchange_pos, "totalFee", "fee", default=record["exit_fee"]))
    entry_fee = record["entry_fee"]

    _trade_stats["total"] += 1
    if pnl >= 0:
        _trade_stats["wins"] += 1
    else:
        _trade_stats["losses"] += 1

    e_binance = record["entry_binance"]
    exit_binance_text = f"{record['exit_binance']:.4f}" if record["exit_binance"] else "-"
    source = "MEXC" if exchange_pos else "local"
    print(f"[EXIT] SAVED {record['side']} {record['coin']} | {record['reason']} | "
          f"{source} PnL={pnl:+.4f}$ | MEXC: {entry_price:.4f} -> {exit_price:.4f} | "
          f"BINANCE: {e_binance:.4f} -> {exit_binance_text} | held={record['time_held']:.0f}s vol={volume}")

    exit_mexc_bid = record.get("exit_mexc_bid")
    exit_mexc_ask = record.get("exit_mexc_ask")
    if has_exchange_fill and exit_price:
        if str(record.get("side", "")).upper() == "SHORT":
            exit_mexc_ask = exit_price
        elif str(record.get("side", "")).upper() == "LONG":
            exit_mexc_bid = exit_price

    db.save_trade(
        symbol=record["coin"],
        side=record["side"],
        entry_price=entry_price,
        exit_price=exit_price,
        volume=volume,
        pnl=pnl,
        pnl_percent=pnl_percent,
        reason=record["reason"],
        opened_at=record["opened_at"],
        entry_binance_price=e_binance,
        exit_binance_price=record["exit_binance"],
        entry_binance_bid=record.get("entry_binance_bid"),
        entry_binance_ask=record.get("entry_binance_ask"),
        entry_fee=entry_fee,
        exit_fee=exit_fee,
        entry_mexc_bid=record.get("entry_mexc_bid"),
        entry_mexc_ask=record.get("entry_mexc_ask"),
        entry_mexc_bid_qty=record.get("entry_mexc_bid_qty"),
        entry_mexc_ask_qty=record.get("entry_mexc_ask_qty"),
        exit_mexc_bid=exit_mexc_bid,
        exit_mexc_ask=exit_mexc_ask,
        exit_mexc_bid_qty=record.get("exit_mexc_bid_qty"),
        exit_mexc_ask_qty=record.get("exit_mexc_ask_qty"),
        exit_binance_bid=record.get("exit_binance_bid"),
        exit_binance_ask=record.get("exit_binance_ask"),
        intended_exit_price=record.get("intended_exit_price"),
        intended_exit_bid=record.get("intended_exit_bid"),
        intended_exit_ask=record.get("intended_exit_ask"),
    )
    _write_real_trades_csv()
    total_fee = entry_fee + exit_fee
    if _settings.get("fee_kill_switch", True) and total_fee > 0:
        _trigger_fee_kill(f"Non-zero fee detected on {record['coin']}: {total_fee}", close_positions=True)


def _sync_pending_real_closes(force: bool = False):
    if not _pending_real_closes:
        return

    now_ts = time.time()
    ready = [
        r for r in _pending_real_closes
        if force or now_ts - r.get("queued_at", now_ts) >= 1.0 or r.get("attempts", 0) > 0
    ]
    if not ready:
        return

    start_ms = int((min((r.get("opened_at") or now_ts) for r in ready) - 300) * 1000)
    end_ms = int((now_ts + 60) * 1000)
    try:
        resp = get_historical_positions(start_time=start_ms, end_time=end_ms, page_size=100)
        history = _history_positions_list(resp)
    except Exception as e:
        print(f"[EXIT] MEXC history sync failed: {e}")
        history = []

    by_id = {str(item.get("positionId")): item for item in history if item.get("positionId") is not None}
    remaining = []
    for record in _pending_real_closes:
        match = by_id.get(str(record.get("position_id")))
        if match:
            _save_real_close(record, match)
            continue
        record["attempts"] = record.get("attempts", 0) + 1
        if force or record["attempts"] >= 3:
            print(f"[EXIT] MEXC history missing {record['coin']} positionId={record.get('position_id')}; saving local PnL fallback")
            _save_real_close(record, None)
        else:
            remaining.append(record)

    _pending_real_closes[:] = remaining


async def _sync_pending_real_closes_async(force: bool = False):
    if not _pending_real_closes:
        return

    now_ts = time.time()
    ready = [
        r for r in _pending_real_closes
        if force or now_ts - r.get("queued_at", now_ts) >= 1.0 or r.get("attempts", 0) > 0
    ]
    if not ready:
        return

    start_ms = int((min((r.get("opened_at") or now_ts) for r in ready) - 300) * 1000)
    end_ms = int((now_ts + 60) * 1000)
    try:
        resp = await get_historical_positions_async(start_time=start_ms, end_time=end_ms, page_size=100)
        history = _history_positions_list(resp)
    except Exception as e:
        print(f"[EXIT] MEXC history sync failed: {e}")
        history = []

    by_id = {str(item.get("positionId")): item for item in history if item.get("positionId") is not None}
    remaining = []
    for record in _pending_real_closes:
        match = by_id.get(str(record.get("position_id")))
        if match:
            _schedule_background(asyncio.to_thread(_save_real_close, record, match))
            continue
        record["attempts"] = record.get("attempts", 0) + 1
        if force or record["attempts"] >= 3:
            print(f"[EXIT] MEXC history missing {record['coin']} positionId={record.get('position_id')}; saving local PnL fallback")
            _schedule_background(asyncio.to_thread(_save_real_close, record, None))
        else:
            remaining.append(record)

    _pending_real_closes[:] = remaining


async def run_trading(mexc: dict, binance: dict, coins: list[str], pos_set: set[str], account: dict):
    global _trade_stats, _position_open_time, _spreads, _daily_trades, _daily_trades_date, _real_bans_refreshed_at, _market_scan_resume_at, _trading_enabled
    if _fee_kill_triggered:
        await _sync_pending_real_closes_async()
        return
    now_ts = time.time()

    # Daily trade limit
    today = datetime.now(timezone.utc).date()
    if today != _daily_trades_date:
        _daily_trades = 0
        _daily_trades_date = today

    s = _real_effective_settings()
    margin_fraction = s.get("margin_fraction", 0.25)
    target_leverage = s.get("target_leverage", 0)
    manual_position_value = float(s.get("manual_position_value_usdt") or 0) if s.get("manual_position_value_enabled") else 0.0
    max_trades = s.get("max_trades_per_day", 100)

    missing_prices = 0
    if REAL_STRATEGY.get("optimizer_enabled", True) and now_ts - _real_bans_refreshed_at >= REAL_BAN_REFRESH_INTERVAL:
        await asyncio.to_thread(_real_refresh_auto_bans, now_ts)
        _real_bans_refreshed_at = now_ts
    if _trading_coins:
        selected = {_canonical(c).upper() for c in _trading_coins}
        selected.update(_canonical(c).upper() for c in pos_set)
        selected.update(_canonical(p["coin"]).upper() for p in _pending_real_opens)
        candidate_coins = [
            c for c in coins
            if c.upper() in selected or _canonical(c).upper() in selected
        ]
    else:
        candidate_coins = coins
    if any(_canonical(c).upper() == "GRAM" for c in candidate_coins):
        gram_first = [c for c in candidate_coins if _canonical(c).upper() == "GRAM"]
        rest = [c for c in candidate_coins if _canonical(c).upper() != "GRAM"]
        strategy_coins = gram_first + sorted(rest, key=lambda c: _real_strategy_sort_key(c, mexc, binance))
    else:
        strategy_coins = sorted(candidate_coins, key=lambda c: _real_strategy_sort_key(c, mexc, binance))
    pending_open_coins = {p["coin"] for p in _pending_real_opens}
    for coin in strategy_coins:
        if not _trading_enabled:
            break
        m_price = mexc.get(coin)
        b_price = binance.get(f"{_canonical(coin)}USDT")
        if not m_price:
            missing_prices += 1
            continue

        deviation = _price_deviation(coin, m_price, b_price) if b_price else 0
        dev_pct = deviation * 100
        in_pos = coin in pos_set
        if coin in pending_open_coins:
            continue

        if in_pos:
            ot = _position_open_time.get(coin, 0)
            age = now_ts - ot if ot else 0
            entry_info = _position_entry.get(coin, {})
            side = entry_info.get("side")
            side = (side or "").upper()
            exit_ob = await _fresh_orderbook_summary_async(coin, allow_rest=False)
            binance_symbol = f"{_canonical(coin)}USDT"
            binance_book = _binance_book(binance_symbol)
            binance_bid, binance_ask = _binance_bid_ask(binance_symbol)
            if not exit_ob or not binance_bid or not binance_ask or side not in ("LONG", "SHORT"):
                continue

            mexc_bid = float(exit_ob["bid"])
            mexc_ask = float(exit_ob["ask"])
            executable_exit = mexc_bid if side == "LONG" else mexc_ask
            exit_binance_ref = binance_bid if side == "LONG" else binance_ask
            mexc_timing = _market_timing_text(
                "MEXC",
                exit_ob.get("received_ts") or _mexc_ws_depth_ts.get(coin),
                exit_ob.get("server_ts") or exit_ob.get("event_ts"),
            )
            binance_timing = _market_timing_text(
                "BINANCE",
                (binance_book or {}).get("received_ts") or _binance_books_ts.get(binance_symbol),
                (binance_book or {}).get("event_ts") or (binance_book or {}).get("transaction_ts"),
            )

            if ot and age >= _time_stop_seconds(s):
                reason = f"emergency-timeout {age:.2f}s"
                print(f"[EXIT] {coin}: {reason} -> forced market exit | {mexc_timing} | {binance_timing}")
                await _do_close_async(coin, executable_exit, exit_binance_ref, reason)
                continue

            target_exit_spread = entry_info.get("target_exit_spread")
            if target_exit_spread is None:
                initial_spread = entry_info.get("initial_spread")
                target_exit_spread = float(initial_spread) * EXIT_DECAY_FACTOR if initial_spread is not None else None
            if target_exit_spread is None:
                continue

            current_spread = _raw_exit_spread(side, mexc_bid, mexc_ask, binance_bid, binance_ask)
            if current_spread <= float(target_exit_spread):
                reason = "convergence"
                print(
                    f"[EXIT] {coin}: {reason} raw_spread={current_spread:.8f} "
                    f"target={float(target_exit_spread):.8f} age={age:.2f}s | "
                    f"{mexc_timing} | {binance_timing}"
                )
                await _do_close_async(coin, executable_exit, exit_binance_ref, reason)
                continue

        threshold = ENTRY_THRESHOLDS.get(_canonical(coin).upper(), DEFAULT_ENTRY_THRESHOLD)
        if b_price and not in_pos:
            if now_ts < _market_scan_resume_at:
                continue
            if len(pos_set) >= MAX_OPEN_POSITIONS:
                continue
            if _trading_coins and coin.upper() not in _trading_coins and _canonical(coin).upper() not in _trading_coins:
                continue
            sym = f"{coin}_USDT"
            ob = await _fresh_orderbook_summary_async(coin, allow_rest=False)
            if not ob:
                print(f"[TRADE] SKIP {coin}: стакан недоступний")
                continue
            spread_ok, spread_reason = await _mexc_spread_allowed_async(sym, ob)
            if not spread_ok:
                print(f"[TRADE] SKIP {coin}: {spread_reason}")
                continue
            binance_symbol = f"{_canonical(coin)}USDT"
            binance_book = _binance_book(binance_symbol)
            binance_bid, binance_ask = _binance_bid_ask(binance_symbol)
            if not binance_bid or not binance_ask:
                _log_binance_book_unavailable(binance_symbol, coin)
                continue

            mexc_ask = float(ob["ask"])
            mexc_bid = float(ob["bid"])
            mexc_timing = _market_timing_text(
                "MEXC",
                ob.get("received_ts") or _mexc_ws_depth_ts.get(coin),
                ob.get("server_ts") or ob.get("event_ts"),
            )
            binance_timing = _market_timing_text(
                "BINANCE",
                (binance_book or {}).get("received_ts") or _binance_books_ts.get(binance_symbol),
                (binance_book or {}).get("event_ts") or (binance_book or {}).get("transaction_ts"),
            )
            raw_long_delta = _raw_entry_delta("LONG", mexc_bid, mexc_ask, binance_bid, binance_ask)
            raw_short_delta = _raw_entry_delta("SHORT", mexc_bid, mexc_ask, binance_bid, binance_ask)
            long_signal = _confirmed_signal(coin, "LONG")
            short_signal = _confirmed_signal(coin, "SHORT")
            signal_candidates = [
                ("LONG", long_signal),
                ("SHORT", short_signal),
            ]
            signal_candidates = [(side, state) for side, state in signal_candidates if state]
            if not signal_candidates:
                continue
            side_label, signal_state = max(
                signal_candidates,
                key=lambda item: float(item[1].get("zscore") or 0),
            )
            threshold = float(signal_state["threshold"])
            executable_entry = mexc_ask if side_label == "LONG" else mexc_bid
            threshold_base_price = mexc_ask if side_label == "LONG" else binance_ask
            min_spread_entry = threshold * threshold_base_price
            _refresh_entry_signal_arms(coin, raw_long_delta, raw_short_delta, min_spread_entry, s)
            if side_label == "LONG" and raw_long_delta >= min_spread_entry:
                binance_entry_ref = binance_bid
                initial_spread = raw_long_delta
            elif side_label == "SHORT" and raw_short_delta >= min_spread_entry:
                binance_entry_ref = binance_ask
                initial_spread = raw_short_delta
            else:
                continue
            entry_signal_key = _entry_signal_key(coin, side_label)
            if not _entry_signal_armed.get(entry_signal_key, True):
                continue
            if entry_signal_key in _entry_inflight:
                continue
            target_exit_spread = initial_spread * EXIT_DECAY_FACTOR
            effective_deviation = float(signal_state.get("edge") or 0.0)
            effective_edge_pct = effective_deviation * 100

            ban = _real_auto_bans.get(_real_pair_key(coin, side_label))
            if ban and ban.get("until", 0) > now_ts:
                continue
            # Per-coin cooldown between signals
            last_sig = _last_signal_time.get(coin, 0)
            if now_ts - last_sig < SIGNAL_COOLDOWN:
                continue
            spread_pct = ob.get("spread_pct", 999)

            sym = f"{coin}_USDT"
            equity = account.get("equity", 0)
            if equity <= 0:
                print(f"[TRADE] SKIP {coin}: balance = 0 — онови WEB_TOKEN в .env")
                continue
            if _daily_trades >= max_trades:
                print(f"[TRADE] SKIP {coin}: денний ліміт {max_trades} угод вичерпано")
                continue
            if _fee_kill_triggered:
                continue
            budget_ok, budget_reason = _can_open_by_order_budget(s)
            if not budget_ok:
                print(f"[TRADE] SKIP {coin}: {budget_reason}")
                continue
            if not _can_open_trade(_real_trade_times):
                print(f"[TRADE] SKIP {coin}: ліміт {MAX_TRADES_PER_SECOND} угод/сек")
                continue
            _last_signal_time[coin] = now_ts
            base_margin = _calc_dynamic_margin(equity, coin, abs(effective_deviation), threshold, spread_pct, s)
            score, pair_stats = await asyncio.to_thread(
                _real_candidate_score,
                coin,
                side_label,
                abs(effective_deviation),
                threshold,
                spread_pct,
            )
            margin = _real_adaptive_margin(base_margin, pair_stats, score, equity, s)
            max_lev = await _max_leverage_cached_async(sym)
            if target_leverage and target_leverage > 0:
                leverage = min(target_leverage, max_lev)
            else:
                leverage = min(50, max_lev)  # auto: макс. доступне до 50x
            if leverage < 1:
                leverage = 1
            risk_margin_cap = min(
                float(s.get("max_margin_usdt", MAX_MARGIN_USDT)),
                equity * float(s.get("margin_fraction", 0.50)),
            )
            risk_position_value_cap = max(0.0, risk_margin_cap * leverage)
            if manual_position_value > 0:
                position_value = min(manual_position_value, risk_position_value_cap)
                margin = position_value / leverage
            else:
                position_value = min(margin * leverage, risk_position_value_cap)
            vol = calc_volume(sym, position_value, executable_entry)
            ok_book, sized_vol, book_reason, ob = await _orderbook_sized_entry_async(
                coin,
                side_label,
                vol,
                allow_rest=False,
                expected_edge_ratio=effective_deviation,
            )
            if not ok_book:
                print(f"[TRADE] SKIP {coin}: {book_reason}")
                continue
            if sized_vol != vol:
                print(f"[TRADE] SIZE {coin}: {book_reason}")
                vol = sized_vol
            preflight = (ob or {}).get("preflight", {})
            if preflight.get("limit_price"):
                executable_entry = float(preflight["limit_price"])
            contract = await get_contract_size_async(sym)
            order_value = vol * float(contract.get("contractSize", 1)) * executable_entry
            if order_value < 5.0:
                print(f"[TRADE] SKIP {coin}: order value ${order_value:.2f} < MEXC minimum $5.00")
                continue
            if not _trading_enabled:
                print(f"[TRADE] SKIP {coin}: trading paused before order submit")
                continue
            attempt_ok, attempt_reason = _can_submit_entry_attempt(s)
            if not attempt_ok:
                print(f"[TRADE] SKIP {coin}: {attempt_reason}")
                continue
            try:
                _entry_signal_armed[entry_signal_key] = False
                _entry_inflight.add(entry_signal_key)
                _record_submit_attempt()
                entry_book = _mexc_book_snapshot(ob)
                side = 1 if side_label == "LONG" else 3
                label = side_label
                position_type = 1 if side == 1 else 2
                resp = await submit_order_async(
                    sym, side, vol, executable_entry,
                    order_type=4, open_type=2, leverage=leverage,
                )
                if resp.get("success"):
                    _record_real_order()
                    tp = await _place_take_profit_async(
                        sym,
                        label,
                        vol,
                        executable_entry,
                        binance_entry_ref,
                    )
                    if not tp.get("success"):
                        print(f"[SAFETY] TP placement failed for {coin}; flattening the unprotected entry")
                        await _flatten_unprotected_entry_async(sym, label, vol)
                        continue
                    opened_at = time.time()
                    optimistic_position = {
                        "symbol": sym,
                        "positionType": position_type,
                        "openType": 2,
                        "state": 1,
                        "holdVol": vol,
                        "holdAvgPrice": executable_entry,
                        "openAvgPrice": executable_entry,
                        "leverage": leverage,
                        "createTime": int(opened_at * 1000),
                        "_updated_at": opened_at,
                        "_source": "optimistic_submit",
                    }
                    OPEN_POSITIONS[_canonical(coin).upper()] = optimistic_position
                    _mexc_private_positions[_canonical(coin).upper()] = optimistic_position
                    _mexc_private_positions_ts[_canonical(coin).upper()] = opened_at
                    position_entry = {
                        "coin": coin,
                        "symbol": sym,
                        "position_type": position_type,
                        "side": label,
                        "entry_price": executable_entry,
                        "entry_binance": binance_entry_ref,
                        "entry_binance_bid": binance_bid,
                        "entry_binance_ask": binance_ask,
                        "opened_at": opened_at,
                        "queued_at": opened_at,
                        "leverage": leverage,
                        "vol": vol,
                        "entry_mexc_bid": entry_book["bid"],
                        "entry_mexc_ask": entry_book["ask"],
                        "entry_mexc_bid_qty": entry_book["bid_qty"],
                        "entry_mexc_ask_qty": entry_book["ask_qty"],
                        "initial_spread": initial_spread,
                        "target_exit_spread": target_exit_spread,
                        "zscore": signal_state.get("zscore"),
                        "dynamic_threshold": signal_state.get("threshold"),
                        "toxic_confirmations": signal_state.get("confirmations"),
                        "tp_price": tp["price"],
                        "tp_order_id": tp.get("order_id"),
                        "tp_placed_at": time.time(),
                    }
                    _position_entry[coin] = dict(position_entry)
                    _position_open_time[coin] = opened_at
                    _pending_real_opens.append(position_entry)
                    _daily_trades += 1
                    pos_set.add(coin)
                    _live_pos_set.add(coin)
                    pending_open_coins.add(coin)
                    print(f"[ENTER] SENT {label} {coin} | raw_spread={initial_spread:.8f} min={min_spread_entry:.8f} target_exit={target_exit_spread:.8f} | edge={effective_edge_pct:.4f}% | score={score:.2f} | MEXC bid/ask={mexc_bid}/{mexc_ask} BINANCE bid/ask={binance_bid}/{binance_ask} "
                          f"| {mexc_timing} | {binance_timing} | margin=${margin:.2f} cross={leverage}x vol={vol}")
                else:
                    msg = resp.get('msg', resp.get('message', 'невідома помилка'))
                    _handle_mexc_order_response(resp, s)
                    print(f"[TRADE] FAIL {label} {coin} | {msg} | код={resp.get('code', '?')} | vol={vol} price={m_price}")
            except Exception as e:
                print(f"[TRADE] ERROR {coin} | exception: {e}")
            finally:
                _entry_inflight.discard(entry_signal_key)

    if missing_prices:
        print(f"[TRADE] Цикл: {missing_prices}/{len(coins)} монет без ціни (можливо проблема з API)")

    # Cleanup stale open_time entries
    for sym in list(_position_open_time.keys()):
        if sym not in pos_set:
            del _position_open_time[sym]
    await _sync_pending_real_closes_async()


def _do_close(coin: str, price: float, binance_price: float, reason: str):
    global _trade_stats, _position_entry
    already_closing = coin in _fast_guard_closing
    if already_closing and not str(reason).startswith(("fast-stop", "soft-stop", "gram-soft")):
        return
    _fast_guard_closing.add(coin)
    try:
        raw = _open_positions_for_close(coin)
        if not (raw.get("success") and raw.get("data")):
            print(f"[TRADE] CLOSE SKIP {coin} — {reason}: порожня відповідь get_open_positions")
            return
        found = False
        for p in raw["data"]:
            if _position_matches_coin(p, coin) and float(p.get("holdVol", 0)) > 0:
                found = True
                close_side = 4 if p.get("positionType") == 1 else 2
                side_str = "LONG" if p.get("positionType") == 1 else "SHORT"
                entry_price = float(p.get("holdAvgPrice", 0))
                volume = float(p.get("holdVol", 0))
                if entry_price and volume:
                    from api.mexc import get_contract_size
                    cs = get_contract_size(p["symbol"])["contractSize"]
                    if side_str == "LONG":
                        pnl = volume * cs * (price - entry_price)
                    else:
                        pnl = volume * cs * (entry_price - price)
                    pnl_percent = pnl / (volume * cs * entry_price) * 100
                else:
                    pnl = 0.0
                    pnl_percent = 0.0
                opened_ts = _position_open_time.get(coin, 0)
                exit_ob = _fresh_orderbook_summary(coin, allow_rest=False)
                exit_book = _mexc_book_snapshot(exit_ob)
                exit_binance_bid, exit_binance_ask = _binance_bid_ask(f"{_canonical(coin)}USDT")
                intended_exit_price = price
                intended_exit_bid = exit_book["bid"]
                intended_exit_ask = exit_book["ask"]

                submit_ok, submit_reason = _can_submit_close(coin)
                if not submit_ok:
                    print(f"[ORDER-GUARD] CLOSE SKIP {coin}: {submit_reason}")
                    return
                _record_close_attempt(coin)
                close_resp = close_position(
                    symbol=p["symbol"],
                    side=close_side,
                    vol=volume,
                    price=0,
                    position_id=p["positionId"],
                    order_type=5,
                    open_type=2,
                )

                if close_resp.get("success"):
                    _record_real_order()
                    exit_fee = 0.0
                    time_held = time.time() - opened_ts if opened_ts else 0
                    entry_info = _position_entry.pop(coin, {})
                    e_binance = entry_info.get("entry_binance") or 0
                    entry_fee = entry_info.get("entry_fee") or 0.0
                    exit_binance_ref = binance_price or (exit_binance_bid if side_str == "LONG" else exit_binance_ask)
                    exit_binance_text = f"{exit_binance_ref:.4f}" if exit_binance_ref else "-"
                    print(f"[EXIT] CLOSE {side_str} {coin} | {reason} | "
                          f"MEXC: {entry_price:.4f} -> {price:.4f} | "
                          f"BINANCE: {e_binance:.4f} -> {exit_binance_text} | "
                          f"dev={((price-entry_price)/entry_price*100):+.4f}% | "
                          f"PnL={pnl:+.2f}$ held={time_held:.0f}s vol={volume}")
                    _pending_real_closes.append({
                        "coin": coin,
                        "symbol": p["symbol"],
                        "position_id": p.get("positionId"),
                        "side": side_str,
                        "entry_price": entry_price,
                        "exit_price": price,
                        "volume": volume,
                        "pnl": pnl,
                        "pnl_percent": pnl_percent,
                        "reason": reason,
                        "opened_at": opened_ts,
                        "entry_binance": e_binance,
                        "entry_binance_bid": entry_info.get("entry_binance_bid"),
                        "entry_binance_ask": entry_info.get("entry_binance_ask"),
                        "exit_binance": exit_binance_ref,
                        "entry_fee": entry_fee,
                        "exit_fee": exit_fee,
                        "time_held": time_held,
                        "entry_mexc_bid": entry_info.get("entry_mexc_bid"),
                        "entry_mexc_ask": entry_info.get("entry_mexc_ask"),
                        "entry_mexc_bid_qty": entry_info.get("entry_mexc_bid_qty"),
                        "entry_mexc_ask_qty": entry_info.get("entry_mexc_ask_qty"),
                        "exit_mexc_bid": exit_book["bid"],
                        "exit_mexc_ask": exit_book["ask"],
                        "exit_mexc_bid_qty": exit_book["bid_qty"],
                        "exit_mexc_ask_qty": exit_book["ask_qty"],
                        "exit_binance_bid": exit_binance_bid,
                        "exit_binance_ask": exit_binance_ask,
                        "intended_exit_price": intended_exit_price,
                        "intended_exit_bid": intended_exit_bid,
                        "intended_exit_ask": intended_exit_ask,
                        "queued_at": time.time(),
                        "attempts": 0,
                    })
                    _clear_global_position(coin)
                    _set_post_close_scan_pause(reason)
                else:
                    _handle_mexc_order_response(close_resp)
                    msg = close_resp.get('msg', close_resp.get('message', 'невідома помилка'))
                    print(f"[TRADE] CLOSE FAIL {coin} — {reason} | {msg} | код={close_resp.get('code', '?')}")
                break
        if not found:
            print(f"[TRADE] CLOSE SKIP {coin} — {reason}: позицію не знайдено серед відкритих")
    except Exception as e:
        print(f"[TRADE] CLOSE ERROR {coin} — {reason} | exception: {e}")
    finally:
        _fast_guard_closing.discard(coin)


async def _do_close_async(coin: str, price: float, binance_price: float, reason: str):
    already_closing = coin in _fast_guard_closing
    if already_closing and not str(reason).startswith(("fast-stop", "soft-stop", "gram-soft")):
        return
    _fast_guard_closing.add(coin)
    try:
        raw = await _open_positions_for_close_async(coin)
        if not (raw.get("success") and raw.get("data")):
            print(f"[TRADE] CLOSE SKIP {coin} — {reason}: порожня відповідь get_open_positions")
            return
        found = False
        for p in raw["data"]:
            if not _position_matches_coin(p, coin) or float(p.get("holdVol", 0)) <= 0:
                continue
            found = True
            close_side = 4 if p.get("positionType") == 1 else 2
            side_str = "LONG" if p.get("positionType") == 1 else "SHORT"
            entry_price = float(p.get("holdAvgPrice", 0))
            volume = float(p.get("holdVol", 0))
            if entry_price and volume:
                cs = (await get_contract_size_async(p["symbol"]))["contractSize"]
                pnl = volume * cs * (price - entry_price) if side_str == "LONG" else volume * cs * (entry_price - price)
                pnl_percent = pnl / (volume * cs * entry_price) * 100
            else:
                pnl = 0.0
                pnl_percent = 0.0
            opened_ts = _position_open_time.get(coin, 0)
            exit_ob = await _fresh_orderbook_summary_async(coin, allow_rest=False)
            exit_book = _mexc_book_snapshot(exit_ob)
            exit_binance_bid, exit_binance_ask = _binance_bid_ask(f"{_canonical(coin)}USDT")
            protective = str(reason).startswith(("emergency-timeout", "tp-protection"))
            submit_ok, submit_reason = _can_submit_close(coin, protective=protective)
            if not submit_ok:
                print(f"[ORDER-GUARD] CLOSE SKIP {coin}: {submit_reason}")
                return
            entry_state = _position_entry.get(coin, {})
            if entry_state.get("tp_order_id") or entry_state.get("tp_price"):
                try:
                    if entry_state.get("tp_order_id"):
                        cancel_response = await cancel_orders_async([entry_state["tp_order_id"]])
                        cancel_items = cancel_response.get("data") if isinstance(cancel_response, dict) else None
                        cancel_failed = not cancel_response.get("success") or (
                            isinstance(cancel_items, list)
                            and any(int(item.get("errorCode") or 0) != 0 for item in cancel_items)
                        )
                        if cancel_failed:
                            await cancel_all_orders_async(p["symbol"])
                    else:
                        await cancel_all_orders_async(p["symbol"])
                except Exception as cancel_error:
                    print(f"[SAFETY] TP cancel failed for {coin}: {cancel_error}")
            _record_close_attempt(coin)
            close_resp = await close_position_async(
                symbol=p["symbol"],
                side=close_side,
                vol=volume,
                price=0,
                position_id=p.get("positionId"),
                order_type=5,
                open_type=2,
            )
            if close_resp.get("success"):
                _record_real_order()
                entry_info = _position_entry.pop(coin, {})
                exit_binance_ref = binance_price or (exit_binance_bid if side_str == "LONG" else exit_binance_ask)
                time_held = time.time() - opened_ts if opened_ts else 0
                _pending_real_closes.append({
                    "coin": coin,
                    "symbol": p["symbol"],
                    "position_id": p.get("positionId"),
                    "side": side_str,
                    "entry_price": entry_price,
                    "exit_price": price,
                    "volume": volume,
                    "pnl": pnl,
                    "pnl_percent": pnl_percent,
                    "reason": reason,
                    "opened_at": opened_ts,
                    "entry_binance": entry_info.get("entry_binance") or 0,
                    "entry_binance_bid": entry_info.get("entry_binance_bid"),
                    "entry_binance_ask": entry_info.get("entry_binance_ask"),
                    "exit_binance": exit_binance_ref,
                    "entry_fee": entry_info.get("entry_fee") or 0.0,
                    "exit_fee": 0.0,
                    "time_held": time_held,
                    "entry_mexc_bid": entry_info.get("entry_mexc_bid"),
                    "entry_mexc_ask": entry_info.get("entry_mexc_ask"),
                    "entry_mexc_bid_qty": entry_info.get("entry_mexc_bid_qty"),
                    "entry_mexc_ask_qty": entry_info.get("entry_mexc_ask_qty"),
                    "exit_mexc_bid": exit_book["bid"],
                    "exit_mexc_ask": exit_book["ask"],
                    "exit_mexc_bid_qty": exit_book["bid_qty"],
                    "exit_mexc_ask_qty": exit_book["ask_qty"],
                    "exit_binance_bid": exit_binance_bid,
                    "exit_binance_ask": exit_binance_ask,
                    "intended_exit_price": price,
                    "intended_exit_bid": exit_book["bid"],
                    "intended_exit_ask": exit_book["ask"],
                    "queued_at": time.time(),
                    "attempts": 0,
                })
                _clear_global_position(coin)
                pause = random.randint(POST_CLOSE_SCAN_PAUSE_MIN, POST_CLOSE_SCAN_PAUSE_MAX)
                _set_post_close_scan_pause(reason, pause)
                print(f"[EXIT] CLOSE {side_str} {coin} | {reason} | PnL={pnl:+.2f}$ held={time_held:.0f}s vol={volume}")
                await asyncio.sleep(pause)
            else:
                _handle_mexc_order_response(close_resp)
                msg = close_resp.get("msg", close_resp.get("message", "невідома помилка"))
                print(f"[TRADE] CLOSE FAIL {coin} — {reason} | {msg} | код={close_resp.get('code', '?')}")
            break
        if not found:
            print(f"[TRADE] CLOSE SKIP {coin} — {reason}: позицію не знайдено серед відкритих")
    except Exception as e:
        print(f"[TRADE] CLOSE ERROR {coin} — {reason} | exception: {e}")
    finally:
        _fast_guard_closing.discard(coin)


def _close_all_real_positions():
    try:
        raw = _private_positions_response() or get_open_positions()
        if not (raw.get("success") and raw.get("data")):
            return
        closed = 0
        for p in raw["data"]:
            if float(p.get("holdVol", 0)) <= 0:
                continue
            sym = p["symbol"].replace("_USDT", "")
            close_side = 4 if p.get("positionType") == 1 else 2
            price = float(p.get("markPrice", 0))
            resp = close_position(
                symbol=p["symbol"],
                side=close_side,
                vol=float(p["holdVol"]),
                price=0,
                position_id=p["positionId"],
                order_type=5,
                open_type=2,
            )
            if resp.get("success"):
                _record_real_order()
                closed += 1
                print(f"[STOP] Закрито {sym} при зупинці")
            else:
                print(f"[STOP] Помилка закриття {sym}: {resp.get('msg', resp.get('message', '?'))}")
        if closed:
            print(f"[STOP] Всього закрито реальних позицій: {closed}")
    except Exception as e:
        print(f"[STOP] Помилка закриття реальних позицій: {e}")


async def _close_all_real_positions_async():
    try:
        raw = _private_positions_response() or await get_open_positions_async()
        if not (raw.get("success") and raw.get("data")):
            return
        closed = 0
        for p in raw["data"]:
            if float(p.get("holdVol", 0)) <= 0:
                continue
            sym = p["symbol"].replace("_USDT", "")
            close_side = 4 if p.get("positionType") == 1 else 2
            resp = await close_position_async(
                symbol=p["symbol"],
                side=close_side,
                vol=float(p["holdVol"]),
                price=0,
                position_id=p["positionId"],
                order_type=5,
                open_type=2,
            )
            if resp.get("success"):
                _record_real_order()
                closed += 1
                print(f"[STOP] Закрито {sym} при зупинці")
            else:
                print(f"[STOP] Помилка закриття {sym}: {resp.get('msg', resp.get('message', '?'))}")
        if closed:
            print(f"[STOP] Всього закрито реальних позицій: {closed}")
    except Exception as e:
        print(f"[STOP] Помилка закриття реальних позицій: {e}")


def _fast_position_guard():
    while True:
        try:
            if not _trading_enabled or not _position_entry:
                time.sleep(FAST_GUARD_INTERVAL)
                continue

            items = list(_position_entry.items())
            for coin, entry_info in items:
                if coin in _fast_guard_closing:
                    continue
                side = entry_info.get("side")
                side = (side or "").upper()
                opened_at = float(entry_info.get("opened_at") or _position_open_time.get(coin, 0) or 0)
                if not opened_at or side not in ("LONG", "SHORT"):
                    continue
                age = time.time() - opened_at
                if age < _time_stop_seconds():
                    continue
                ob = _fresh_orderbook_summary(coin, allow_rest=False)
                binance_bid, binance_ask = _binance_bid_ask(f"{_canonical(coin)}USDT")
                if not ob or not binance_bid or not binance_ask:
                    continue
                executable_exit = float(ob["bid"]) if side == "LONG" else float(ob["ask"])
                b_price = binance_bid if side == "LONG" else binance_ask
                reason = f"emergency-timeout {age:.2f}s"
                print(f"[FAST] CLOSE {coin}: {reason} executable={executable_exit}")
                _do_close(coin, executable_exit, b_price, reason)
            time.sleep(FAST_GUARD_INTERVAL)
        except Exception as e:
            print(f"[FAST] guard error: {e}")
            time.sleep(FAST_GUARD_INTERVAL)


async def _fast_position_guard_async():
    while True:
        try:
            if not _trading_enabled or not _position_entry:
                await asyncio.sleep(FAST_GUARD_INTERVAL)
                continue

            items = list(_position_entry.items())
            for coin, entry_info in items:
                if coin in _fast_guard_closing:
                    continue
                side = entry_info.get("side")
                side = (side or "").upper()
                opened_at = float(entry_info.get("opened_at") or _position_open_time.get(coin, 0) or 0)
                if not opened_at or side not in ("LONG", "SHORT"):
                    continue
                age = time.time() - opened_at
                if age < _time_stop_seconds():
                    continue
                ob = await _fresh_orderbook_summary_async(coin, allow_rest=False)
                binance_bid, binance_ask = _binance_bid_ask(f"{_canonical(coin)}USDT")
                executable_exit = float(entry_info.get("entry_price") or 0)
                if ob:
                    executable_exit = float(ob["bid"]) if side == "LONG" else float(ob["ask"])
                b_price = (binance_bid if side == "LONG" else binance_ask) or float(
                    entry_info.get("entry_binance") or 0
                )
                reason = f"emergency-timeout {age:.2f}s"
                print(f"[FAST] CLOSE {coin}: {reason} executable={executable_exit}")
                await _do_close_async(coin, executable_exit, b_price, reason)
            await asyncio.sleep(FAST_GUARD_INTERVAL)
        except Exception as e:
            print(f"[FAST] guard error: {e}")
            await asyncio.sleep(FAST_GUARD_INTERVAL)


def _close_all_paper_positions(account: PaperAccount | None = None, reason="bot stopped", label="PAPER"):
    account = _paper_account if account is None else account
    if not account.open_positions:
        return
    prices = account._last_mexc_prices
    for sym in list(account.open_positions.keys()):
        price = prices.get(sym) or account.open_positions[sym].entry_price
        account.close_position(sym, price, reason)
        print(f"[{label}] closed {sym} on stop ({reason})")
    account.save()


_REAL_CSV = Path(__file__).parent / "real_trades.csv"


def _real_trade_csv_columns() -> list[str]:
    return [
        "symbol", "side", "entry_price", "exit_price", "volume",
        "pnl", "pnl_percent", "reason", "entry_binance_price",
        "entry_binance_bid", "entry_binance_ask", "exit_binance_price",
        "entry_mexc_bid", "entry_mexc_ask",
        "entry_mexc_bid_qty", "entry_mexc_ask_qty", "exit_mexc_bid",
        "exit_mexc_ask", "exit_mexc_bid_qty", "exit_mexc_ask_qty",
        "exit_binance_bid", "exit_binance_ask", "intended_exit_price",
        "intended_exit_bid", "intended_exit_ask", "entry_fee", "exit_fee",
        "total_fee", "opened_at", "closed_at",
    ]


def _real_trade_csv_row(t: dict) -> list:
    return [
        t["symbol"], t["side"], t["entry_price"], t["exit_price"],
        t["volume"], t["pnl"], t["pnl_percent"], t["reason"],
        t.get("entry_binance_price", ""), t.get("entry_binance_bid", ""),
        t.get("entry_binance_ask", ""), t.get("exit_binance_price", ""),
        t.get("entry_mexc_bid", ""), t.get("entry_mexc_ask", ""),
        t.get("entry_mexc_bid_qty", ""), t.get("entry_mexc_ask_qty", ""),
        t.get("exit_mexc_bid", ""), t.get("exit_mexc_ask", ""),
        t.get("exit_mexc_bid_qty", ""), t.get("exit_mexc_ask_qty", ""),
        t.get("exit_binance_bid", ""), t.get("exit_binance_ask", ""),
        t.get("intended_exit_price", ""), t.get("intended_exit_bid", ""),
        t.get("intended_exit_ask", ""), t.get("entry_fee", 0),
        t.get("exit_fee", 0), t.get("total_fee", 0),
        t.get("opened_at", ""), t.get("closed_at", ""),
    ]


def _write_real_trades_csv():
    import csv
    trades = db.get_trade_history(limit=10000)
    if not trades:
        return
    with open(_REAL_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(_real_trade_csv_columns())
        for t in trades:
            w.writerow(_real_trade_csv_row(t))


def _paper_position_change_pct(pos, price: float) -> float:
    if pos.side == "LONG":
        return (price - pos.entry_price) / pos.entry_price * 100
    return (pos.entry_price - price) / pos.entry_price * 100


def _paper_stop_against_price(pos, stop_against_pct: float) -> float:
    stop_fraction = abs(stop_against_pct) / 100
    if pos.side == "LONG":
        return pos.entry_price * (1 - stop_fraction)
    return pos.entry_price * (1 + stop_fraction)


def _paper2_pair_key(symbol: str, side: str) -> str:
    return f"{_canonical(symbol).upper()}:{side.upper()}"


def _paper2_cleanup_bans(now_ts: float | None = None):
    now_ts = time.time() if now_ts is None else now_ts
    expired = [key for key, ban in _paper2_auto_bans.items() if ban.get("until", 0) <= now_ts]
    for key in expired:
        _paper2_auto_bans.pop(key, None)


def _paper2_ban_pair(symbol: str, side: str, reason: str, now_ts: float | None = None):
    now_ts = time.time() if now_ts is None else now_ts
    key = _paper2_pair_key(symbol, side)
    until = now_ts + PAPER2_OPTIMIZER["ban_minutes"] * 60
    if _ban_was_manually_cleared(_paper2_manual_ban_clears, key, reason, now_ts):
        return
    current = _paper2_auto_bans.get(key)
    if current and current.get("until", 0) >= until - 1:
        return
    _paper2_auto_bans[key] = {"until": until, "reason": reason}
    print(f"[PAPER2][BAN] {key} for {PAPER2_OPTIMIZER['ban_minutes']}m: {reason}")


def _paper2_recent_pair_trades(account: PaperAccount, symbol: str, side: str) -> list:
    canonical = _canonical(symbol).upper()
    pair = side.upper()
    trades = [
        t for t in reversed(account.trade_history)
        if _canonical(t.symbol).upper() == canonical and t.side.upper() == pair
        and _closed_after_app_start(t.close_time)
    ]
    return trades[:PAPER2_OPTIMIZER["recent_trades"]]


def _paper2_pair_stats(account: PaperAccount, symbol: str, side: str) -> dict:
    trades = _paper2_recent_pair_trades(account, symbol, side)
    pnl = sum(float(t.pnl or 0.0) for t in trades)
    wins = sum(1 for t in trades if (t.pnl or 0) > 0)
    losses = sum(1 for t in trades if (t.pnl or 0) < 0)
    stops = sum(1 for t in trades if (t.reason or "").startswith("stop-against"))
    stop_streak = 0
    for t in trades:
        if (t.reason or "").startswith("stop-against"):
            stop_streak += 1
        else:
            break
    total = len(trades)
    return {
        "total": total,
        "pnl": pnl,
        "wins": wins,
        "losses": losses,
        "winrate": wins / total * 100 if total else 0.0,
        "stops": stops,
        "stop_rate": stops / total * 100 if total else 0.0,
        "stop_streak": stop_streak,
    }


def _paper2_refresh_auto_bans(account: PaperAccount, now_ts: float | None = None):
    now_ts = time.time() if now_ts is None else now_ts
    _paper2_cleanup_bans(now_ts)
    pairs = {(t.symbol, t.side) for t in account.trade_history if _closed_after_app_start(t.close_time)}
    min_trades = PAPER2_OPTIMIZER["min_trades_for_rating"]
    for symbol, side in pairs:
        stats = _paper2_pair_stats(account, symbol, side)
        if stats["stop_streak"] >= PAPER2_OPTIMIZER["ban_stop_streak"]:
            _paper2_ban_pair(symbol, side, f"{stats['stop_streak']} stop-against in a row", now_ts)
        elif stats["total"] >= min_trades and stats["stop_rate"] >= PAPER2_OPTIMIZER["ban_stop_rate_pct"]:
            _paper2_ban_pair(symbol, side, f"stop rate {stats['stop_rate']:.1f}%", now_ts)
        elif stats["total"] >= min_trades and stats["pnl"] <= PAPER2_OPTIMIZER["ban_loss_pnl"]:
            _paper2_ban_pair(symbol, side, f"recent pnl {stats['pnl']:.2f}", now_ts)


def _paper2_candidate_score(symbol: str, side: str, deviation_abs: float, threshold: float,
                            spread_pct: float | None, account: PaperAccount) -> tuple[float, dict]:
    stats = _paper2_pair_stats(account, symbol, side)
    strength = deviation_abs / threshold if threshold > 0 else 0.0
    score = strength
    if stats["total"] >= PAPER2_OPTIMIZER["min_trades_for_rating"]:
        score += stats["pnl"] * 0.20
        score += (stats["winrate"] - 50.0) / 20.0
        score -= stats["stops"] * 0.15
        score -= stats["stop_streak"] * 0.75
    if spread_pct is not None:
        score -= max(0.0, spread_pct - 0.05) * 2.0
    return score, stats


def _paper2_adaptive_margin(base_margin: float, stats: dict, score: float,
                            equity: float, settings: dict) -> float:
    max_margin = PAPER2_OPTIMIZER.get("max_margin_usdt", settings.get("max_margin_usdt", MAX_MARGIN_USDT))
    multiplier = 1.0
    if stats["total"] >= PAPER2_OPTIMIZER["min_trades_for_rating"]:
        if stats["pnl"] >= PAPER2_OPTIMIZER["strong_pnl"] and stats["winrate"] >= PAPER2_OPTIMIZER["strong_winrate"]:
            multiplier = PAPER2_OPTIMIZER["strong_margin_multiplier"]
        elif stats["pnl"] < 0 or stats["winrate"] < 45:
            multiplier = PAPER2_OPTIMIZER["weak_margin_multiplier"]
    if score >= 3.0:
        multiplier = max(multiplier, 1.25)
    margin = base_margin * multiplier
    return max(MIN_MARGIN_USDT, min(margin, max_margin, equity * 0.60))


def _paper3_pair_key(symbol: str, side: str) -> str:
    return f"{_canonical(symbol).upper()}:{side.upper()}"


def _clear_ban_queue(scope: str = "all", pair: str | None = None) -> dict:
    scope = (scope or "all").strip().lower()
    pair_key = pair.strip().upper() if pair else None
    cleared: dict[str, int] = {}

    def clear_from(name: str, queue: dict, clears: dict[str, dict] | None = None) -> None:
        now_ts = time.time()
        suppress_until = now_ts + PAPER2_OPTIMIZER["ban_minutes"] * 60
        items = list(queue.items())
        if pair_key:
            items = [(key, item) for key, item in items if key == pair_key]
        if clears is not None:
            for key, item in items:
                clears[key] = {
                    "reason": item.get("reason", ""),
                    "until": suppress_until,
                    "cleared_at": now_ts,
                }
        if pair_key:
            removed = 1 if queue.pop(pair_key, None) is not None else 0
        else:
            removed = len(queue)
            queue.clear()
        cleared[name] = removed

    if scope in {"all", "real", "live"}:
        clear_from("real", _real_auto_bans, _real_manual_ban_clears)
    if scope in {"all", "paper2", "optimizer"}:
        clear_from("paper2", _paper2_auto_bans, _paper2_manual_ban_clears)
    if scope in {"all", "paper3", "cooldown", "cooldowns"}:
        clear_from("paper3", _paper3_stop_cooldowns)

    return cleared


def _paper3_cleanup_cooldowns(now_ts: float | None = None):
    now_ts = time.time() if now_ts is None else now_ts
    expired = [key for key, item in _paper3_stop_cooldowns.items() if item.get("until", 0) <= now_ts]
    for key in expired:
        _paper3_stop_cooldowns.pop(key, None)


def _paper3_set_stop_cooldown(symbol: str, side: str, now_ts: float | None = None):
    now_ts = time.time() if now_ts is None else now_ts
    key = _paper3_pair_key(symbol, side)
    until = now_ts + PAPER3_EXPERIMENT["stop_cooldown_sec"]
    _paper3_stop_cooldowns[key] = {"until": until, "reason": "recent stop-against"}
    print(f"[PAPER3][COOLDOWN] {key} for {PAPER3_EXPERIMENT['stop_cooldown_sec']}s after stop")


def _paper3_margin(base_margin: float, symbol: str, equity: float) -> float:
    canonical = _canonical(symbol).upper()
    multiplier = PAPER3_EXPERIMENT["margin_multipliers"].get(canonical, 1.0)
    max_margin = PAPER3_EXPERIMENT["max_margin_usdt"]
    return max(MIN_MARGIN_USDT, min(base_margin * multiplier, max_margin, equity * 0.60))


def _paper3_cache_payload() -> dict:
    _paper3_cleanup_cooldowns()
    return {
        "enabled": PAPER3_EXPERIMENT["enabled"],
        "stop_cooldowns": [
            {
                "pair": key,
                "reason": item.get("reason", ""),
                "minutes_left": round(max(0, item.get("until", 0) - time.time()) / 60, 1),
            }
            for key, item in sorted(_paper3_stop_cooldowns.items())
        ],
        "settings": PAPER3_EXPERIMENT,
    }


def _paper_cache_payload(account: PaperAccount, enabled: bool, settings: dict, mexc_prices: dict) -> dict:
    payload = {
        "enabled": enabled,
        "balance": round(account.balance, 2),
        "equity": round(account.equity, 2),
        "margin_used": round(account.margin_used, 2),
        "available_margin": round(account.available_margin, 2),
        "total_trades": account.total_trades,
        "wins": account.wins,
        "losses": account.losses,
        "winrate": round((account.wins / account.total_trades * 100), 1) if account.total_trades else 0,
        "initial_balance": INITIAL_BALANCE,
        "settings": settings,
        "positions": [
            {
                "symbol": sym,
                "side": pos.side,
                "entry_price": round(pos.entry_price, 4),
                "current_price": round(mexc_prices.get(sym, pos.entry_price), 4),
                "pnl": round(pos.margin * pos.leverage * (_paper_position_change_pct(pos, mexc_prices.get(sym, pos.entry_price)) / 100), 2),
                "pnl_percent": round(_paper_position_change_pct(pos, mexc_prices.get(sym, pos.entry_price)), 4),
                "open_time": datetime.fromtimestamp(pos.open_time).strftime("%Y-%m-%d %H:%M:%S"),
                "age": round(time.time() - pos.open_time),
                "margin": pos.margin,
                "leverage": pos.leverage,
                "volume": pos.volume,
                "entry_fee": 0.0,
                "exit_fee": 0.0,
                "total_fee": 0.0,
            }
            for sym, pos in account.open_positions.items()
        ],
        "trade_history": [
            {
                "symbol": t.symbol,
                "side": t.side,
                "entry_price": round(t.entry_price, 4),
                "exit_price": round(t.exit_price, 4) if t.exit_price else None,
                "pnl": round(t.pnl, 2) if t.pnl is not None else 0,
                "pnl_percent": round(t.pnl_percent, 4) if t.pnl_percent is not None else 0,
                "reason": t.reason,
                "open_time": datetime.fromtimestamp(t.open_time).strftime("%Y-%m-%d %H:%M:%S"),
                "close_time": datetime.fromtimestamp(t.close_time).strftime("%Y-%m-%d %H:%M:%S") if t.close_time else "",
                "margin": t.margin,
                "leverage": t.leverage,
                "volume": t.volume,
                "entry_binance_price": t.entry_binance_price,
                "exit_binance_price": t.exit_binance_price,
                "entry_deviation_pct": round(_price_deviation(t.symbol, t.entry_price, t.entry_binance_price) * 100, 4) if t.entry_binance_price and t.entry_price else None,
                "exit_deviation_pct": round(_price_deviation(t.symbol, t.exit_price, t.exit_binance_price) * 100, 4) if t.exit_binance_price and t.exit_price else None,
                "entry_fee": 0.0,
                "exit_fee": 0.0,
                "total_fee": 0.0,
            }
            for t in reversed(account.trade_history[-100:])
        ],
    }
    if settings.get("name") == PAPER2_SETTINGS.get("name"):
        _paper2_cleanup_bans()
        payload["optimizer"] = {
            "enabled": PAPER2_OPTIMIZER["enabled"],
            "auto_bans": [
                {
                    "pair": key,
                    "reason": ban.get("reason", ""),
                    "minutes_left": round(max(0, ban.get("until", 0) - time.time()) / 60, 1),
                }
                for key, ban in sorted(_paper2_auto_bans.items())
            ],
            "settings": PAPER2_OPTIMIZER,
        }
    if settings.get("name") == PAPER3_SETTINGS.get("name"):
        payload["experiment"] = _paper3_cache_payload()
    return payload


def _run_paper_strategy(
    account: PaperAccount,
    mexc_prices,
    binance_prices,
    coins,
    *,
    settings: dict,
    trade_times: deque,
    last_signal_time: dict[str, float],
    daily_state: dict,
    label: str,
    stop_against_pct: float | None = None,
    allowed_coins: list[str] | None = None,
    optimizer: bool = False,
    paper3_experiment: dict | None = None,
    stop_cooldowns: dict[str, dict] | None = None,
    trailing_peaks: dict[str, float] | None = None,
):
    now_ts = time.time()

    today = datetime.now(timezone.utc).date()
    if today != daily_state["date"]:
        daily_state["count"] = 0
        daily_state["date"] = today

    account.update_prices(mexc_prices)
    closed_this_cycle = set()
    if paper3_experiment:
        _paper3_cleanup_cooldowns(now_ts)

    for coin in list(account.open_positions.keys()):
        b = binance_prices.get(f"{_canonical(coin)}USDT")
        m = mexc_prices.get(coin) or account._last_mexc_prices.get(coin)
        if not m:
            continue
        pos = account.open_positions.get(coin)
        if not pos:
            continue
        age = now_ts - pos.open_time
        change_pct = _paper_position_change_pct(pos, m)
        if stop_against_pct is not None and change_pct <= -abs(stop_against_pct):
            stop_price = _paper_stop_against_price(pos, stop_against_pct)
            side = pos.side
            account.close_position(
                coin,
                stop_price,
                f"stop-against -{abs(stop_against_pct):.4f}% observed {change_pct:.4f}%",
                exit_binance_price=b,
            )
            if paper3_experiment:
                _paper3_set_stop_cooldown(coin, side, now_ts)
                if trailing_peaks is not None:
                    trailing_peaks.pop(coin, None)
            closed_this_cycle.add(coin)
            continue
        if paper3_experiment and _canonical(coin).upper() == "ADA" and trailing_peaks is not None:
            start = paper3_experiment["ada_trailing_start_pct"]
            giveback = paper3_experiment["ada_trailing_giveback_pct"]
            peak = max(trailing_peaks.get(coin, change_pct), change_pct)
            if peak >= start:
                trailing_peaks[coin] = peak
                if change_pct <= peak - giveback:
                    account.close_position(
                        coin,
                        m,
                        f"ada-trailing peak {peak:.4f}% now {change_pct:.4f}%",
                        exit_binance_price=b,
                    )
                    trailing_peaks.pop(coin, None)
                    closed_this_cycle.add(coin)
                    continue
        dev = abs(_price_deviation(coin, m, b)) if b else None
        if dev is not None and dev < CLOSE_THRESHOLD:
            print(f"[{label}] CLOSE {coin} - convergence | dev={dev*100:.4f}%")
            account.close_position(coin, m, "convergence", exit_binance_price=b)
            if paper3_experiment and trailing_peaks is not None:
                trailing_peaks.pop(coin, None)
            closed_this_cycle.add(coin)
            continue

        stop_loss_pct = settings.get("stop_loss_pct", -5.0)
        take_profit_pct = settings.get("take_profit_pct", 5.0)
        if change_pct <= stop_loss_pct:
            account.close_position(coin, m, f"stop-loss {change_pct:.1f}%", exit_binance_price=b)
            if paper3_experiment and trailing_peaks is not None:
                trailing_peaks.pop(coin, None)
            closed_this_cycle.add(coin)
            continue
        elif change_pct >= take_profit_pct:
            account.close_position(coin, m, f"take-profit {change_pct:.1f}%", exit_binance_price=b)
            if paper3_experiment and trailing_peaks is not None:
                trailing_peaks.pop(coin, None)
            closed_this_cycle.add(coin)
            continue
        stale_timeout = _coin_stale_timeout(coin, settings)
        if stale_timeout and age >= stale_timeout:
            account.close_position(coin, m, f"stale {age:.0f}s", exit_binance_price=b)
            if paper3_experiment and trailing_peaks is not None:
                trailing_peaks.pop(coin, None)
            closed_this_cycle.add(coin)

    if optimizer:
        _paper2_refresh_auto_bans(account, now_ts)

    max_trades = _settings.get("max_trades_per_day", 100)
    target_leverage = settings.get("leverage", _settings.get("target_leverage", 50))
    strategy_coins = sorted(coins, key=lambda c: _strategy_coin_sort_key(c, mexc_prices, binance_prices))
    allowed = _trading_coins if allowed_coins is None else allowed_coins
    candidates = []
    for coin in strategy_coins:
        if len(account.open_positions) >= MAX_OPEN_POSITIONS:
            break
        if allowed and coin.upper() not in allowed and _canonical(coin).upper() not in allowed:
            continue
        b = binance_prices.get(f"{_canonical(coin)}USDT")
        m = mexc_prices.get(coin)
        if not b or not m:
            continue
        if coin in account.open_positions:
            continue
        if coin in closed_this_cycle:
            continue

        threshold = ENTRY_THRESHOLDS.get(_canonical(coin).upper(), DEFAULT_ENTRY_THRESHOLD)
        deviation = _price_deviation(coin, m, b)
        if abs(deviation) < threshold:
            continue
        side_label = "LONG" if deviation >= threshold else "SHORT"
        signal_strength = abs(deviation) / threshold if threshold else 0.0

        if paper3_experiment:
            if signal_strength < paper3_experiment["min_signal_strength"]:
                continue
            if paper3_experiment["tao_short_only"] and _canonical(coin).upper() == "TAO" and side_label != "SHORT":
                continue
            cooldown = (stop_cooldowns or {}).get(_paper3_pair_key(coin, side_label))
            if cooldown and cooldown.get("until", 0) > now_ts:
                continue

        if optimizer:
            ban = _paper2_auto_bans.get(_paper2_pair_key(coin, side_label))
            if ban and ban.get("until", 0) > now_ts:
                continue

        last_sig = last_signal_time.get(coin, 0)
        if now_ts - last_sig < SIGNAL_COOLDOWN:
            continue

        ob = _spreads.get(coin)
        if ob is None:
            ob = get_orderbook_summary(f"{coin}_USDT")
            if ob is not None:
                _spreads[coin] = ob
        spread_pct = ob.get("spread_pct", 999) if ob else None
        if spread_pct is not None and spread_pct > MAX_SPREAD_PCT:
            print(f"[{label}] SKIP {coin}: spread {spread_pct:.2f}% > {MAX_SPREAD_PCT}%")
            continue

        if daily_state["count"] >= max_trades:
            print(f"[{label}] SKIP {coin}: daily trade limit {max_trades} reached")
            continue

        sym = f"{coin}_USDT"
        max_lev = get_max_leverage(sym)
        leverage = min(target_leverage, max_lev) if target_leverage and target_leverage > 0 else min(50, max_lev)
        leverage = max(1, leverage)
        base_margin = _calc_dynamic_margin(account.equity, coin, abs(deviation), threshold, spread_pct, _settings)
        score = 0.0
        stats = {}
        margin = base_margin
        if optimizer:
            score, stats = _paper2_candidate_score(coin, side_label, abs(deviation), threshold, spread_pct, account)
            margin = _paper2_adaptive_margin(base_margin, stats, score, account.equity, _settings)
        if paper3_experiment:
            score = signal_strength
            margin = _paper3_margin(base_margin, coin, account.equity)
        candidates.append({
            "coin": coin,
            "m": m,
            "b": b,
            "deviation": deviation,
            "threshold": threshold,
            "spread_pct": spread_pct,
            "leverage": leverage,
            "margin": margin,
            "side": side_label,
            "score": score,
            "stats": stats,
            "signal_strength": signal_strength,
        })

    if optimizer or paper3_experiment:
        candidates.sort(key=lambda c: (c["score"], c["signal_strength"], -c["spread_pct"] if c["spread_pct"] is not None else 0), reverse=True)

    for item in candidates:
        if len(account.open_positions) >= MAX_OPEN_POSITIONS:
            break
        if daily_state["count"] >= max_trades:
            break
        if not _can_open_trade(trade_times):
            continue
        coin = item["coin"]
        if coin in account.open_positions:
            continue
        open_margin = min(item["margin"], account.available_margin)
        if open_margin < MIN_MARGIN_USDT:
            continue
        opened = False
        if item["side"] == "LONG":
            opened = account.open_long(
                coin,
                item["m"],
                leverage=item["leverage"],
                entry_binance_price=item["b"],
                margin=open_margin,
            )
        else:
            opened = account.open_short(
                coin,
                item["m"],
                leverage=item["leverage"],
                entry_binance_price=item["b"],
                margin=open_margin,
            )
        if opened:
            last_signal_time[coin] = now_ts
            daily_state["count"] += 1
            score_txt = f" | score={item['score']:.2f}" if optimizer else ""
            print(
                f"[{label}] ENTER {item['side']} {coin} | dev={item['deviation']*100:+.4f}% "
                f"| threshold={item['threshold']*100:.3f}% | margin=${open_margin:.2f}{score_txt} "
                f"| MEXC={item['m']} | fee=0"
            )


def paper_run_trading(mexc_prices, binance_prices, coins):
    global _paper_daily_trades, _paper_daily_trades_date
    state = {"count": _paper_daily_trades, "date": _paper_daily_trades_date}
    _run_paper_strategy(
        _paper_account,
        mexc_prices,
        binance_prices,
        coins,
        settings=_paper_settings,
        trade_times=_paper_trade_times,
        last_signal_time=_paper_last_signal_time,
        daily_state=state,
        label="PAPER",
        stop_against_pct=PAPER2_SETTINGS["stop_against_pct"],
    )
    _paper_daily_trades = state["count"]
    _paper_daily_trades_date = state["date"]


def paper2_run_trading(mexc_prices, binance_prices, coins):
    global _paper2_daily_trades, _paper2_daily_trades_date
    state = {"count": _paper2_daily_trades, "date": _paper2_daily_trades_date}
    _run_paper_strategy(
        _paper2_account,
        mexc_prices,
        binance_prices,
        coins,
        settings=PAPER2_SETTINGS,
        trade_times=_paper2_trade_times,
        last_signal_time=_paper2_last_signal_time,
        daily_state=state,
        label="PAPER2",
        stop_against_pct=PAPER2_SETTINGS["stop_against_pct"],
        allowed_coins=_paper2_trading_coins,
        optimizer=PAPER2_OPTIMIZER["enabled"],
    )
    _paper2_daily_trades = state["count"]
    _paper2_daily_trades_date = state["date"]


def paper3_run_trading(mexc_prices, binance_prices, coins):
    global _paper3_daily_trades, _paper3_daily_trades_date
    state = {"count": _paper3_daily_trades, "date": _paper3_daily_trades_date}
    _run_paper_strategy(
        _paper3_account,
        mexc_prices,
        binance_prices,
        coins,
        settings=PAPER3_SETTINGS,
        trade_times=_paper3_trade_times,
        last_signal_time=_paper3_last_signal_time,
        daily_state=state,
        label="PAPER3",
        stop_against_pct=PAPER3_SETTINGS["stop_against_pct"],
        allowed_coins=_paper3_trading_coins,
        paper3_experiment=PAPER3_EXPERIMENT,
        stop_cooldowns=_paper3_stop_cooldowns,
        trailing_peaks=_paper3_trailing_peaks,
    )
    _paper3_daily_trades = state["count"]
    _paper3_daily_trades_date = state["date"]


async def update_cache_async():
    global _cache
    return await update_cache_async_v2()
    coins = []
    _coins_loaded = False
    _last_coin_refresh = 0.0
    COIN_REFRESH_INTERVAL = 86400  # раз на добу

    while True:
        try:
            t0 = time.time()

            if not _coins_loaded or t0 - _last_coin_refresh > COIN_REFRESH_INTERVAL:
                try:
                    coins = await load_coins_async()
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
                active_coins = _filtered_market_coins(coins)
                _market_ws_set_symbols(active_coins)
                private_positions = _private_positions_response(max_age=5.0)
                tasks = {
                    pool.submit(fetch_mexc_prices, active_coins): "mexc",
                    pool.submit(fetch_binance_prices, active_coins): "binance",
                    pool.submit(get_account_asset): "account",
                }
                if private_positions is None:
                    tasks[pool.submit(get_open_positions)] = "positions"
                else:
                    raw_positions = private_positions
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
                                print("[CACHE] Помилка account: запит не вдався (перевір WEB_TOKEN)")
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
                    if sym not in _position_entry:
                        _position_entry[sym] = {
                            "entry_price": entry,
                            "entry_binance": binance_prices.get(f"{_canonical(sym)}USDT"),
                            "opened_at": ot or time.time(),
                            "side": side,
                            "entry_fee": 0.0,
                        }
                    pos_set.add(sym)
                    positions_data.append({
                        "symbol": sym, "side": side, "status": "open",
                        "entry_price": entry, "current_price": cur,
                        "pnl": round(pnl_usd, 2), "pnl_percent": round(pnl_pct, 2),
                        "open_time": datetime.fromtimestamp(ot).strftime("%Y-%m-%d %H:%M:%S") if ot else "",
                        "age": round(time.time() - ot) if ot else 0,
                        "volume": float(p.get("holdVol", 0)),
                    })
            _sync_pending_real_opens(raw_positions, pos_set)

            # ── coins comparison + price history (single pass) ──────────
            now_ts = time.time()
            coins_data = []
            spread_priority: list[str] = []
            SPREAD_BUDGET = 20
            selected_real = {_canonical(c).upper() for c in _trading_coins}

            for coin in active_coins:
                b = binance_prices.get(f"{_canonical(coin)}USDT")
                m = mexc_prices.get(coin)
                if b and m:
                    dev_val = _price_deviation(coin, m, b) * 100
                    deviation = round(dev_val, 3)
                    in_pos = coin in pos_set
                    if abs(dev_val) >= 0.05 or in_pos or _canonical(coin).upper() in selected_real:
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
                    "bid": ob.get("bid") if ob else None,
                    "ask": ob.get("ask") if ob else None,
                    "spread_pct": ob.get("spread_pct") if ob else None,
                    "spread_amount": ob.get("spread_amount") if ob else None,
                    "bid_qty": ob.get("bid_qty", ob.get("bid_qty_2")) if ob else None,
                    "ask_qty": ob.get("ask_qty", ob.get("ask_qty_2")) if ob else None,
                })

            # ── batch spread refresh ─────────────────────────────────────
            global _spread_cycle
            _spread_cycle += 1
            if len(spread_priority) < SPREAD_BUDGET and active_coins:
                n = len(active_coins)
                start = (_spread_cycle * SPREAD_BUDGET) % n
                for i in range(SPREAD_BUDGET - len(spread_priority)):
                    c = active_coins[(start + i) % n]
                    if c not in spread_priority:
                        spread_priority.append(c)
            spread_priority = [
                c for c in dict.fromkeys(spread_priority)
                if now_ts - _spread_updated_at.get(c, 0) >= SPREAD_REFRESH_INTERVAL
            ][:SPREAD_BUDGET]
            if spread_priority:
                with ThreadPoolExecutor(max_workers=SPREAD_BUDGET) as pool:
                    fut = {pool.submit(get_orderbook_summary, f"{c}_USDT"): c for c in spread_priority}
                    for f in as_completed(fut):
                        try:
                            ob = f.result()
                            if ob is not None:
                                _spreads[fut[f]] = ob
                                _spread_updated_at[fut[f]] = time.time()
                        except Exception:
                            pass

            # ── run trading if enabled ───────────────────────────────────
            if _trading_enabled:
                if not hasattr(update_cache, "_diag_cycle"):
                    update_cache._diag_cycle = 0
                update_cache._diag_cycle += 1
                if update_cache._diag_cycle % 5 == 0:
                    dev_coins = sum(
                        1 for c in active_coins
                        if abs(_price_deviation(c, mexc_prices.get(c), binance_prices.get(f"{_canonical(c)}USDT"))) >= DEFAULT_ENTRY_THRESHOLD
                    )
                    lines = [f"[DIAG] Цикл #{update_cache._diag_cycle}: equity=${account.get('equity', 0):.2f}, "
                             f"dev≥0.1%: {dev_coins}, в позиції: {len(pos_set)}"]
                    if pos_set:
                        for c in sorted(pos_set):
                            mp = mexc_prices.get(c, 0)
                            bp = binance_prices.get(f"{_canonical(c)}USDT", 0)
                            d = _price_deviation(c, mp, bp) * 100 if mp else 0
                            ot = _position_open_time.get(c, 0)
                            age = time.time() - ot if ot else 0
                            lines.append(f"  {c}: dev={d:+.4f}% age={age:.0f}s MEXC={mp} BINANCE={bp}")
                    for l in lines:
                        print(l)
                run_trading(mexc_prices, binance_prices, active_coins, pos_set, account)

            # ── paper trading ────────────────────────────────────────────
            if _paper_enabled:
                paper_run_trading(mexc_prices, binance_prices, active_coins)
            if _paper2_enabled:
                paper2_run_trading(mexc_prices, binance_prices, active_coins)
            if _paper3_enabled:
                paper3_run_trading(mexc_prices, binance_prices, active_coins)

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
                "debug": {
                    "binance_book": _binance_book_debug("GRAMUSDT"),
                    "mexc_depth": _mexc_depth_debug("GRAM"),
                    "active_coins_count": len(active_coins),
                    "trading_candidates_count": len(_trading_coins) if _trading_coins else len(active_coins),
                    "spread_cache_count": len(_spreads),
                    "max_leverage_cache_count": len(_max_leverage_cache),
                    "mexc_tick_cache_count": len(_mexc_tick_cache),
                    "account_cache_age": round(time.time() - account_cache_ts, 3) if account_cache_ts else None,
                    "positions_cache_age": round(time.time() - positions_cache_ts, 3) if positions_cache_ts else None,
                    "balance_bootstrapped": bool(BALANCE.get("updated_at")),
                    "balance_source": BALANCE.get("source", ""),
                },
                "trading_coins": _trading_coins,
                "paper2_trading_coins": _paper2_trading_coins,
                "paper3_trading_coins": _paper3_trading_coins,
                "daily_trades": _daily_trades,
                "session_orders": _session_order_count,
                "orders_last_hour": _active_hourly_order_count(),
                "settings": _settings,
                "real_strategy": {
                    "settings": REAL_STRATEGY,
                    "use_paper2_preset": bool(_settings.get("use_paper2_preset_for_real")),
                    "effective_settings": _real_effective_settings(),
                    "auto_bans": [
                        {
                            "pair": key,
                            "reason": ban.get("reason", ""),
                            "minutes_left": round(max(0, ban.get("until", 0) - time.time()) / 60, 1),
                        }
                        for key, ban in sorted(_real_auto_bans.items())
                    ],
                },
                "fee_kill": {"triggered": _fee_kill_triggered, "reason": _fee_kill_reason},
                "updated_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                "paper": _paper_cache_payload(_paper_account, _paper_enabled, _paper_settings, mexc_prices),
                "paper2": _paper_cache_payload(_paper2_account, _paper2_enabled, PAPER2_SETTINGS, mexc_prices),
                "paper3": _paper_cache_payload(_paper3_account, _paper3_enabled, PAPER3_SETTINGS, mexc_prices),
            }

            elapsed = time.time() - t0
            time.sleep(max(0.1, POLL_INTERVAL - elapsed))
        except Exception as e:
            print(f"[CACHE] {e}")
            time.sleep(POLL_INTERVAL)


async def _fast_signal_loop():
    global _fast_signal_latency_ms, _fast_trade_task
    while True:
        try:
            if not _trading_enabled or not _market_update_event.is_set():
                await asyncio.sleep(FAST_SIGNAL_INTERVAL)
                continue
            _market_update_event.clear()
            coins = list(_live_active_coins)
            account = dict(_live_account_snapshot)
            pos_set = set(_live_pos_set)
            latest_packet_at = max(
                (float(state.get("updated_at") or 0) for state in _signal_states.values()),
                default=time.time(),
            )
            _fast_signal_latency_ms = max(0.0, (time.time() - latest_packet_at) * 1000)
            if _fast_trade_task and not _fast_trade_task.done():
                _market_update_event.set()
                await asyncio.sleep(FAST_SIGNAL_INTERVAL)
                continue
            if _fast_trade_task and _fast_trade_task.done() and not _fast_trade_task.cancelled():
                trade_error = _fast_trade_task.exception()
                if trade_error:
                    print(f"[FAST-TRADE] {trade_error}")
            if coins and account.get("equity", 0) > 0:
                mexc_prices = _fresh_mexc_ws_prices(coins)
                binance_prices = _fresh_binance_ws_prices(coins)
                _fast_trade_task = asyncio.create_task(
                    run_trading(mexc_prices, binance_prices, coins, pos_set, account),
                    name="fast-trade-evaluation",
                )
        except Exception as error:
            print(f"[FAST-SIGNAL] {error}")
            await asyncio.sleep(FAST_SIGNAL_INTERVAL)


async def update_cache_async_v2():
    global _cache, _live_active_coins, _live_pos_set, _live_account_snapshot
    coins: list[str] = []
    coins_loaded = False
    last_coin_refresh = 0.0
    coin_refresh_interval = 86400
    account_cache = {"equity": 0, "balance": 0, "available": 0, "day_pnl": 0}
    account_cache_ts = 0.0
    positions_cache = None
    positions_cache_ts = 0.0

    while True:
        try:
            t0 = time.time()
            if not coins_loaded or t0 - last_coin_refresh > coin_refresh_interval:
                coins = await load_coins_async()
                coins_loaded = True
                last_coin_refresh = t0
                print(f"[CACHE] Завантажено {len(coins)} 0-комісійних монет")

            active_coins = _filtered_market_coins(coins)
            _market_ws_set_symbols(active_coins)
            # The hot loop is WebSocket-only. REST ticker fallback used to run here
            # every second and amplified exchange traffic during stream gaps.
            tasks = []
            private_positions = _private_positions_response(max_age=30.0)
            private_asset = _private_asset_response(max_age=30.0)
            quiet_private_rest = _trading_enabled and not PRIVATE_REST_FALLBACK_DURING_TRADING
            fetch_account = (
                private_asset is None
                and not (quiet_private_rest and account_cache_ts > 0)
                and t0 - account_cache_ts >= SLOW_ACCOUNT_REFRESH_INTERVAL
            )
            fetch_positions = (
                private_positions is None
                and not (quiet_private_rest and positions_cache is not None)
                and t0 - positions_cache_ts >= SLOW_POSITIONS_REFRESH_INTERVAL
            )
            if fetch_account:
                tasks.append(get_account_asset_async())
            if fetch_positions:
                tasks.append(get_open_positions_async())
            results = await asyncio.gather(*tasks)
            mexc_prices = _fresh_mexc_ws_prices(active_coins)
            binance_prices = _fresh_binance_ws_prices(active_coins)
            idx = 0
            account_raw = private_asset
            if fetch_account:
                account_raw = results[idx]
                idx += 1
            raw_positions = private_positions or positions_cache
            if fetch_positions:
                raw_positions = results[idx]
                positions_cache = raw_positions
                positions_cache_ts = t0
            elif private_positions is not None:
                positions_cache = private_positions
                positions_cache_ts = t0

            if account_raw and account_raw.get("success"):
                d = account_raw["data"]
                account_cache = {
                    "equity": float(d.get("equity", account_cache.get("equity", BALANCE.get("equity", 0))) or 0),
                    "balance": float(d.get("cashBalance", account_cache.get("balance", BALANCE.get("USDT", 0))) or 0),
                    "available": float(d.get("availableBalance", account_cache.get("available", BALANCE.get("available", 0))) or 0),
                    "day_pnl": float(d.get("unrealized", account_cache.get("day_pnl", BALANCE.get("unrealized", 0))) or 0),
                }
                BALANCE.update({
                    "USDT": account_cache["balance"],
                    "equity": account_cache["equity"],
                    "available": account_cache["available"],
                    "unrealized": account_cache["day_pnl"],
                    "updated_at": t0,
                    "source": "private_ws" if private_asset is not None else "rest_bootstrap",
                })
                account_cache_ts = t0
            account = dict(account_cache)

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
                    if sym not in _position_entry:
                        _position_entry[sym] = {
                            "entry_price": entry,
                            "entry_binance": binance_prices.get(f"{_canonical(sym)}USDT"),
                            "opened_at": ot or time.time(),
                            "side": side,
                            "entry_fee": 0.0,
                        }
                    pos_set.add(sym)
                    positions_data.append({
                        "symbol": sym,
                        "side": side,
                        "status": "open",
                        "entry_price": entry,
                        "current_price": cur,
                        "pnl": round(pnl_usd, 2),
                        "pnl_percent": round(pnl_pct, 2),
                        "open_time": datetime.fromtimestamp(ot).strftime("%Y-%m-%d %H:%M:%S") if ot else "",
                        "age": round(time.time() - ot) if ot else 0,
                        "volume": float(p.get("holdVol", 0)),
                    })
            _sync_pending_real_opens(raw_positions, pos_set)
            _reconcile_take_profit_fills(pos_set)
            _live_active_coins = list(active_coins)
            _live_pos_set = set(pos_set)
            _live_account_snapshot = dict(account)

            now_ts = time.time()
            coins_data = []
            spread_priority: list[str] = []
            selected_real = {_canonical(c).upper() for c in _trading_coins}
            priority_symbols = set(selected_real)
            priority_symbols.update(_canonical(c).upper() for c in pos_set)
            priority_symbols.update(_canonical(p["coin"]).upper() for p in _pending_real_opens)
            for coin in active_coins:
                b = binance_prices.get(f"{_canonical(coin)}USDT")
                m = mexc_prices.get(coin)
                if b and m:
                    dev_val = _price_deviation(coin, m, b) * 100
                    deviation = round(dev_val, 3)
                    in_pos = coin in pos_set
                    if abs(dev_val) >= 0.05 or in_pos or _canonical(coin).upper() in priority_symbols:
                        spread_priority.append(coin)
                    _price_history.setdefault(coin, deque(maxlen=MAX_HISTORY)).append({
                        "ts": now_ts,
                        "binance": b,
                        "mexc": m,
                        "deviation": deviation,
                    })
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
                    "bid": ob.get("bid") if ob else None,
                    "ask": ob.get("ask") if ob else None,
                    "spread_pct": ob.get("spread_pct") if ob else None,
                    "spread_amount": ob.get("spread_amount") if ob else None,
                    "bid_qty": ob.get("bid_qty", ob.get("bid_qty_2")) if ob else None,
                    "ask_qty": ob.get("ask_qty", ob.get("ask_qty_2")) if ob else None,
                })

            global _spread_cycle
            _spread_cycle += 1
            spread_budget = 6 if priority_symbols else 20
            if not priority_symbols and len(spread_priority) < spread_budget and active_coins:
                n = len(active_coins)
                start = (_spread_cycle * spread_budget) % n
                for i in range(spread_budget - len(spread_priority)):
                    c = active_coins[(start + i) % n]
                    if c not in spread_priority:
                        spread_priority.append(c)
            spread_priority = [
                c for c in dict.fromkeys(spread_priority)
                if now_ts - _spread_updated_at.get(c, 0) >= SPREAD_REFRESH_INTERVAL
            ]
            spread_priority.sort(key=lambda c: 0 if _canonical(c).upper() == "GRAM" else 1)
            spread_priority = spread_priority[:spread_budget]
            if spread_priority and not _trading_enabled:
                spread_results = await asyncio.gather(
                    *(get_orderbook_summary_async(f"{c}_USDT") for c in spread_priority),
                    return_exceptions=True,
                )
                for coin, ob in zip(spread_priority, spread_results):
                    if isinstance(ob, Exception) or ob is None:
                        continue
                    _spreads[coin] = ob
                    _spread_updated_at[coin] = time.time()

            if _trading_enabled and not BALANCE.get("updated_at"):
                if not getattr(update_cache_async_v2, "_balance_bootstrap_wait_logged", False):
                    print("[CORE] waiting for initial MEXC balance bootstrap")
                    update_cache_async_v2._balance_bootstrap_wait_logged = True
            elif _trading_enabled:
                # Real entry decisions run in the event-driven 20 ms signal loop.
                pass
            if _paper_enabled:
                await asyncio.to_thread(paper_run_trading, mexc_prices, binance_prices, active_coins)
            if _paper2_enabled:
                await asyncio.to_thread(paper2_run_trading, mexc_prices, binance_prices, active_coins)
            if _paper3_enabled:
                await asyncio.to_thread(paper3_run_trading, mexc_prices, binance_prices, active_coins)

            bot_running = _trading_enabled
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
                "debug": {
                    "binance_book": _binance_book_debug("GRAMUSDT"),
                    "mexc_depth": _mexc_depth_debug("GRAM"),
                    "active_coins_count": len(active_coins),
                    "trading_candidates_count": len(_trading_coins) if _trading_coins else len(active_coins),
                    "spread_cache_count": len(_spreads),
                    "max_leverage_cache_count": len(_max_leverage_cache),
                    "mexc_tick_cache_count": len(_mexc_tick_cache),
                    "account_cache_age": round(time.time() - account_cache_ts, 3) if account_cache_ts else None,
                    "positions_cache_age": round(time.time() - positions_cache_ts, 3) if positions_cache_ts else None,
                    "fast_signal_latency_ms": round(_fast_signal_latency_ms, 3),
                },
                "trading_coins": _trading_coins,
                "paper2_trading_coins": _paper2_trading_coins,
                "paper3_trading_coins": _paper3_trading_coins,
                "daily_trades": _daily_trades,
                "session_orders": _session_order_count,
                "orders_last_hour": _active_hourly_order_count(),
                "settings": _settings,
                "real_strategy": {
                    "settings": REAL_STRATEGY,
                    "use_paper2_preset": bool(_settings.get("use_paper2_preset_for_real")),
                    "effective_settings": _real_effective_settings(),
                    "auto_bans": [
                        {
                            "pair": key,
                            "reason": ban.get("reason", ""),
                            "minutes_left": round(max(0, ban.get("until", 0) - time.time()) / 60, 1),
                        }
                        for key, ban in sorted(_real_auto_bans.items())
                    ],
                },
                "fee_kill": {"triggered": _fee_kill_triggered, "reason": _fee_kill_reason},
                "updated_at": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
                "paper": _paper_cache_payload(_paper_account, _paper_enabled, _paper_settings, mexc_prices),
                "paper2": _paper_cache_payload(_paper2_account, _paper2_enabled, PAPER2_SETTINGS, mexc_prices),
                "paper3": _paper_cache_payload(_paper3_account, _paper3_enabled, PAPER3_SETTINGS, mexc_prices),
            }
            await _publish_live_state(_cache)

            elapsed = time.time() - t0
            await asyncio.sleep(max(0.1, POLL_INTERVAL - elapsed))
        except Exception as e:
            print(f"[CACHE] {e}")
            await asyncio.sleep(POLL_INTERVAL)


_HERE = Path(__file__).parent
_LIVE_HTML = (_HERE / "templates" / "live_dashboard.html").read_text(encoding="utf-8")


def shutdown_cleanup():
    if _paper_account.open_positions:
        _close_all_paper_positions(_paper_account, "app shutdown", "PAPER")
    if _paper2_account.open_positions:
        _close_all_paper_positions(_paper2_account, "app shutdown", "PAPER2")
    if _paper3_account.open_positions:
        _close_all_paper_positions(_paper3_account, "app shutdown", "PAPER3")
    _paper_account.save()
    _paper2_account.save()
    _paper3_account.save()
    print("[DASHBOARD] Paper позиції закрито при вимкненні")


def _core_pid() -> int | None:
    try:
        if not CORE_PID_FILE.exists():
            return None
        pid = int(CORE_PID_FILE.read_text(encoding="utf-8").strip())
        return pid if pid > 0 else None
    except Exception:
        return None


def _process_running(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        if os.name == "nt":
            result = subprocess.run(
                ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
                capture_output=True,
                text=True,
                timeout=3,
            )
            return str(pid) in result.stdout
        os.kill(pid, 0)
        return True
    except Exception:
        return False


def _core_status() -> dict:
    pid = _core_pid()
    running = _process_running(pid)
    if pid and not running:
        CORE_PID_FILE.unlink(missing_ok=True)
        pid = None
    return {"running": running, "pid": pid}


def _start_core_process() -> dict:
    status = _core_status()
    if status["running"]:
        return {"success": True, "already_running": True, **status}
    env = dict(os.environ)
    env["DASHBOARD_START_CORE"] = "true"
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    proc = subprocess.Popen(
        [sys.executable, str(Path(__file__).parent / "live_trading_core.py")],
        cwd=str(Path(__file__).parent),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=creationflags,
    )
    CORE_PID_FILE.write_text(str(proc.pid), encoding="utf-8")
    return {"success": True, "running": True, "pid": proc.pid}


def _stop_core_process() -> dict:
    status = _core_status()
    pid = status["pid"]
    if not status["running"] or not pid:
        CORE_PID_FILE.unlink(missing_ok=True)
        return {"success": True, "already_stopped": True, "running": False, "pid": None}
    try:
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True, timeout=10)
        else:
            os.kill(pid, signal.SIGTERM)
        CORE_PID_FILE.unlink(missing_ok=True)
        return {"success": True, "running": False, "pid": pid}
    except Exception as e:
        return {"success": False, "error": str(e), "running": True, "pid": pid}


async def start_updater():
    global _updater_thread, _fast_guard_thread, _fast_signal_task
    if os.getenv("DASHBOARD_START_CORE", "false").lower() != "true":
        print("[DASHBOARD] dashboard-only mode — start live_trading_core.py in a separate process")
        return
    if is_auth_configured():
        print(f"[DASHBOARD] WEB_TOKEN знайдено, авторизація через MEXC web token")
    else:
        print(f"[DASHBOARD] УВАГА: WEB_TOKEN не знайдено! Торгівля недоступна. Онови .env")
    try:
        await db.init_db_async()
    except Exception as e:
        print(f"[DB] Не вдалось під'єднатись до PostgreSQL: {e}. Історія угод недоступна.")
    if _updater_thread and not _updater_thread.done():
        pass
    else:
        _updater_thread = asyncio.create_task(update_cache_async_v2(), name="cache-updater")
    if not (_fast_guard_thread and not _fast_guard_thread.done()):
        _fast_guard_thread = asyncio.create_task(_fast_position_guard_async(), name="fast-position-guard")
    if not (_fast_signal_task and not _fast_signal_task.done()):
        _fast_signal_task = asyncio.create_task(_fast_signal_loop(), name="fast-signal-loop")


@asynccontextmanager
async def lifespan(app_: FastAPI):
    global _updater_thread, _fast_guard_thread, _fast_signal_task
    await start_updater()
    try:
        yield
    finally:
        tasks = [t for t in (_updater_thread, _fast_guard_thread, _fast_signal_task, _fast_trade_task) if t and not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        shutdown_cleanup()
        await BOT_SESSION.close()


app = FastAPI(title="CryptoBot v2.0", lifespan=lifespan)


@app.get("/")
async def index():
    return Response(_LIVE_HTML, media_type="text/html")


@app.get("/api/live")
async def api_live():
    # Підміняємо статус прямо в кеші, щоб кнопка реагувала миттєво
    c = await _read_live_state() or dict(_cache)
    core = _core_status()
    c["core"] = core
    c["trading"] = bool(core["running"])
    c["bot_status"] = "running" if core["running"] else "stopped"
    return JSONResponse(c)


@app.post("/api/emergency_stop")
async def emergency_stop():
    result = _stop_core_process()
    return JSONResponse({**result, "message": "Trading core stopped"})


@app.post("/api/trading/start")
async def trading_start():
    if not is_auth_configured():
        return JSONResponse({"success": False, "error": "WEB_TOKEN is not configured. Check .env"})
    result = _start_core_process()
    return JSONResponse({**result, "message": "Trading core started"})


@app.post("/api/trading/stop")
async def trading_stop():
    result = _stop_core_process()
    return JSONResponse({**result, "message": "Trading core stopped"})


CLOSE_THRESHOLD_PCT = 0.02


@app.get("/api/coin_history/{symbol}")
async def coin_history(symbol: str, start: float | None = None, end: float | None = None):
    symbol = symbol.upper()
    key = _mexc_name(symbol)
    history = list(_price_history.get(key, []))
    if not history:
        return JSONResponse({"symbol": symbol, "history": [], "stats": {}})

    if start is not None or end is not None:
        pad = 30
        left = (start - pad) if start is not None else float("-inf")
        right = (end + pad) if end is not None else float("inf")
        history = [h for h in history if left <= h["ts"] <= right]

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
        "history": history[-1800:],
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
        pos_list = await get_open_positions_async()
        if not pos_list.get("success"):
            print(f"[DASHBOARD] Ручне закриття {symbol} — помилка отримання позицій: {pos_list.get('msg', pos_list.get('message', 'невідомо'))}")
            return JSONResponse({"success": False, "error": "Cannot fetch positions"})
        for p in pos_list.get("data", []):
            sym = p["symbol"].replace("_USDT", "")
            if sym == symbol and float(p.get("holdVol", 0)) > 0:
                close_side = 4 if p.get("positionType") == 1 else 2
                close_resp = await close_position_async(
                    symbol=p["symbol"],
                    side=close_side,
                    vol=float(p["holdVol"]),
                    price=0,
                    position_id=p["positionId"],
                    order_type=5,
                    open_type=2,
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
    trades = await db.get_trade_history_async(limit=min(limit, 500))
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


@app.get("/api/paper2/trading_coins")
async def api_get_paper2_trading_coins():
    return JSONResponse({"coins": _paper2_trading_coins})


@app.post("/api/paper2/trading_coins")
async def api_set_paper2_trading_coins(req: Request):
    global _paper2_trading_coins
    body = await req.json()
    coins = [c.upper().strip() for c in body.get("coins", []) if c.strip()]
    _paper2_trading_coins = coins
    save_paper2_trading_coins(coins)
    print(f"[PAPER2] Trading coins updated: {len(coins)}")
    return JSONResponse({"success": True, "coins": _paper2_trading_coins})


@app.get("/api/paper3/trading_coins")
async def api_get_paper3_trading_coins():
    return JSONResponse({"coins": _paper3_trading_coins})


@app.post("/api/paper3/trading_coins")
async def api_set_paper3_trading_coins(req: Request):
    global _paper3_trading_coins
    body = await req.json()
    coins = [c.upper().strip() for c in body.get("coins", []) if c.strip()]
    _paper3_trading_coins = coins
    save_paper3_trading_coins(coins)
    print(f"[PAPER3] Trading coins updated: {len(coins)}")
    return JSONResponse({"success": True, "coins": _paper3_trading_coins})


@app.post("/api/bans/clear")
async def api_clear_bans(req: Request):
    try:
        body = await req.json()
    except Exception:
        body = {}
    scope = str(body.get("scope", "all"))
    pair = body.get("pair")
    cleared = _clear_ban_queue(scope, pair)
    if "paper2" in cleared:
        _cache["paper2"] = _paper_cache_payload(_paper2_account, _paper2_enabled, PAPER2_SETTINGS, {})
    if "paper3" in cleared:
        _cache["paper3"] = _paper_cache_payload(_paper3_account, _paper3_enabled, PAPER3_SETTINGS, {})
    if "real" in cleared and isinstance(_cache.get("real_strategy"), dict):
        _cache["real_strategy"]["auto_bans"] = []
    print(f"[BANS] Manual clear scope={scope} pair={pair or '*'} cleared={cleared}")
    return JSONResponse({"success": True, "scope": scope, "pair": pair, "cleared": cleared})


@app.get("/api/debug/market")
async def api_debug_market():
    return JSONResponse({
        "binance_book": _binance_book_debug("GRAMUSDT"),
        "mexc_depth": _mexc_depth_debug("GRAM"),
        "binance_books_count": len(_binance_books),
        "binance_prices_count": len(_binance_ws_prices),
        "mexc_prices_count": len(_mexc_ws_prices),
        "mexc_depths_count": len(_mexc_ws_depths),
        "spread_cache_count": len(_spreads),
        "max_leverage_cache_count": len(_max_leverage_cache),
        "mexc_tick_cache_count": len(_mexc_tick_cache),
        "mexc_private_ws": {
            "logged_in": _mexc_private_ws_diag.get("logged_in"),
            "last_connected_at": _format_ts(_mexc_private_ws_diag.get("last_connected_at", 0.0)),
            "last_login_at": _format_ts(_mexc_private_ws_diag.get("last_login_at", 0.0)),
            "last_filter_at": _format_ts(_mexc_private_ws_diag.get("last_filter_at", 0.0)),
            "last_reconnect_at": _format_ts(_mexc_private_ws_diag.get("last_reconnect_at", 0.0)),
            "last_reconnect_reason": _mexc_private_ws_diag.get("last_reconnect_reason", ""),
            "last_order_at": _format_ts(_mexc_private_ws_diag.get("last_order_at", 0.0)),
            "last_deal_at": _format_ts(_mexc_private_ws_diag.get("last_deal_at", 0.0)),
            "last_position_at": _format_ts(_mexc_private_ws_diag.get("last_position_at", 0.0)),
            "last_asset_at": _format_ts(_mexc_private_ws_diag.get("last_asset_at", 0.0)),
            "subscribed_symbols": _mexc_private_ws_diag.get("subscribed_symbols", []),
            "positions_count": len(_mexc_private_positions),
            "global_positions_count": len(OPEN_POSITIONS),
            "global_balance": dict(BALANCE),
            "orders_count": len(_mexc_private_orders),
            "deals_count": len(_mexc_private_deals),
        },
        "ws_symbols": list(_ws_symbols_snapshot()),
    })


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


@app.get("/api/paper/settings")
async def api_get_paper_settings():
    return JSONResponse(_paper_settings)


@app.post("/api/paper/settings")
async def api_set_paper_settings(req: Request):
    global _paper_settings
    body = await req.json()
    merged = dict(DEFAULT_PAPER_SETTINGS)
    merged.update(body)
    _paper_settings = merged
    save_paper_settings(merged)
    print(f"[PAPER] Налаштування оновлено")
    return JSONResponse({"success": True, "settings": _paper_settings})


@app.post("/api/paper/start")
async def paper_start():
    global _paper_enabled
    _paper_enabled = True
    print("[PAPER] Paper bot started")
    return JSONResponse({"success": True, "message": "Paper bot started"})


@app.post("/api/paper/stop")
async def paper_stop():
    global _paper_enabled
    _paper_enabled = False
    _close_all_paper_positions(_paper_account, "bot stopped", "PAPER")
    print("[PAPER] Paper bot stopped")
    return JSONResponse({"success": True, "message": "Paper bot stopped"})


@app.post("/api/paper/reset")
async def paper_reset():
    global _paper_account, _paper_enabled
    _paper_enabled = False
    csv_path = PAPER_LOG_DIR / "paper_trades.csv"
    if csv_path.exists():
        csv_path.unlink()
    import os
    from bot.paper_trading import DATA_FILE
    if os.path.exists(DATA_FILE):
        os.remove(DATA_FILE)
    _paper_account = PaperAccount()
    _cache["paper"] = _paper_cache_payload(_paper_account, False, _paper_settings, {})
    print("[PAPER] Paper account reset")
    return JSONResponse({"success": True, "message": "Paper account reset"})


@app.post("/api/paper2/start")
async def paper2_start():
    global _paper2_enabled
    _paper2_enabled = True
    print("[PAPER2] Paper bot with 0.1% adverse stop started")
    return JSONResponse({"success": True, "message": "Paper2 bot started"})


@app.post("/api/paper2/stop")
async def paper2_stop():
    global _paper2_enabled
    _paper2_enabled = False
    _close_all_paper_positions(_paper2_account, "bot stopped", "PAPER2")
    print("[PAPER2] Paper bot stopped")
    return JSONResponse({"success": True, "message": "Paper2 bot stopped"})


@app.post("/api/paper2/reset")
async def paper2_reset():
    global _paper2_account, _paper2_enabled
    _paper2_enabled = False
    _paper2_auto_bans.clear()
    for path in (PAPER2_DATA_FILE, PAPER2_DATA_FILE.with_suffix(".csv")):
        if path.exists():
            path.unlink()
    _paper2_account = PaperAccount(
        data_file=str(PAPER2_DATA_FILE),
        persist_db=True,
        db_save_func="save_paper2_trade",
        db_extra={"stop_against_pct": PAPER2_SETTINGS["stop_against_pct"]},
    )
    _cache["paper2"] = _paper_cache_payload(_paper2_account, False, PAPER2_SETTINGS, {})
    print("[PAPER2] Paper2 account reset")
    return JSONResponse({"success": True, "message": "Paper2 account reset"})


@app.post("/api/paper3/start")
async def paper3_start():
    global _paper3_enabled
    _paper3_enabled = True
    print("[PAPER3] Paper3 x2 experiment started")
    return JSONResponse({"success": True, "message": "Paper3 bot started"})


@app.post("/api/paper3/stop")
async def paper3_stop():
    global _paper3_enabled
    _paper3_enabled = False
    _close_all_paper_positions(_paper3_account, "bot stopped", "PAPER3")
    print("[PAPER3] Paper3 bot stopped")
    return JSONResponse({"success": True, "message": "Paper3 bot stopped"})


@app.post("/api/paper3/reset")
async def paper3_reset():
    global _paper3_account, _paper3_enabled
    _paper3_enabled = False
    _paper3_stop_cooldowns.clear()
    _paper3_trailing_peaks.clear()
    for path in (PAPER3_DATA_FILE, PAPER3_DATA_FILE.with_suffix(".csv")):
        if path.exists():
            path.unlink()
    _paper3_account = PaperAccount(
        data_file=str(PAPER3_DATA_FILE),
        persist_db=True,
        db_save_func="save_paper3_trade",
        db_extra={"stop_against_pct": PAPER3_SETTINGS["stop_against_pct"]},
    )
    _cache["paper3"] = _paper_cache_payload(_paper3_account, False, PAPER3_SETTINGS, {})
    print("[PAPER3] Paper3 account reset")
    return JSONResponse({"success": True, "message": "Paper3 account reset"})


def _paper_trades_csv_response(account: PaperAccount, filename: str):
    import csv, io
    output = io.StringIO()
    w = csv.writer(output)
    w.writerow([
        "symbol", "side", "entry_price", "exit_price",
        "entry_binance_price", "exit_binance_price",
        "entry_deviation_pct", "exit_deviation_pct",
        "pnl", "pnl_percent", "volume", "margin",
        "leverage", "reason", "hold_seconds", "entry_fee", "exit_fee", "total_fee",
        "open_time", "close_time",
    ])
    for t in account.trade_history:
        entry_deviation = _price_deviation(t.symbol, t.entry_price, t.entry_binance_price) * 100 if t.entry_binance_price and t.entry_price else ""
        exit_deviation = _price_deviation(t.symbol, t.exit_price, t.exit_binance_price) * 100 if t.exit_binance_price and t.exit_price else ""
        hold_seconds = (t.close_time - t.open_time) if t.open_time and t.close_time else ""
        w.writerow([
            t.symbol, t.side, t.entry_price, t.exit_price or "",
            t.entry_binance_price or "", t.exit_binance_price or "",
            entry_deviation, exit_deviation,
            round(t.pnl, 2) if t.pnl is not None else "", round(t.pnl_percent, 4) if t.pnl_percent is not None else "",
            t.volume, t.margin, t.leverage, t.reason,
            hold_seconds, 0.0, 0.0, 0.0,
            datetime.fromtimestamp(t.open_time).strftime("%Y-%m-%d %H:%M:%S") if t.open_time else "",
            datetime.fromtimestamp(t.close_time).strftime("%Y-%m-%d %H:%M:%S") if t.close_time else "",
        ])
    return Response(output.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": f"attachment; filename={filename}"})


@app.get("/api/paper/trades/csv")
async def paper_trades_csv():
    return _paper_trades_csv_response(_paper_account, "paper_trades.csv")


@app.get("/api/paper2/trades/csv")
async def paper2_trades_csv():
    return _paper_trades_csv_response(_paper2_account, "paper2_trades.csv")


@app.get("/api/paper3/trades/csv")
async def paper3_trades_csv():
    return _paper_trades_csv_response(_paper3_account, "paper3_trades.csv")


@app.get("/api/paper2/history")
async def api_paper2_history(limit: int = 500):
    trades = await db.get_paper2_trade_history_async(limit=min(limit, 5000))
    return JSONResponse({"trades": trades})


@app.get("/api/paper3/history")
async def api_paper3_history(limit: int = 500):
    trades = await db.get_paper3_trade_history_async(limit=min(limit, 5000))
    return JSONResponse({"trades": trades})


@app.get("/api/paper/db_history")
async def api_paper_db_history(limit: int = 500):
    trades = await db.get_paper_trade_history_async(limit=min(limit, 5000))
    return JSONResponse({"trades": trades})


@app.get("/api/trades/csv")
async def real_trades_csv():
    import csv, io
    trades = await db.get_trade_history_async(limit=10000)
    output = io.StringIO()
    w = csv.writer(output)
    w.writerow(_real_trade_csv_columns())
    for t in trades:
        w.writerow(_real_trade_csv_row(t))
    return Response(output.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": "attachment; filename=real_trades.csv"})


async def _run_core_process():
    global _trading_enabled
    os.environ["DASHBOARD_START_CORE"] = "true"
    CORE_PID_FILE.write_text(str(os.getpid()), encoding="utf-8")
    _trading_enabled = os.getenv("LIVE_CORE_AUTOSTART", "false").lower() == "true"
    print(f"[CORE] live trading core started pid={os.getpid()} autostart={_trading_enabled}")
    await start_updater()
    command_task = asyncio.create_task(_core_command_loop(), name="core-command-loop")
    try:
        while True:
            await asyncio.sleep(3600)
    finally:
        tasks = [t for t in (_updater_thread, _fast_guard_thread, _fast_signal_task, _fast_trade_task, command_task) if t and not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        shutdown_cleanup()
        await BOT_SESSION.close()
        CORE_PID_FILE.unlink(missing_ok=True)


if __name__ == "__main__":
    asyncio.run(_run_core_process())
