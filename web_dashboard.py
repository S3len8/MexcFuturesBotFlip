import atexit
import os
import signal
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
import uvicorn

from utils import json_compat as json
from utils.logging_config import get_logger, log_print
import db


load_dotenv(Path(__file__).parent / ".env")

logger = get_logger(__name__)
print = lambda *args, **kwargs: log_print(logger, *args, **kwargs)

HERE = Path(__file__).parent
PAPER_LOG_DIR = HERE / "logs_paper_bot"
LIVE_HTML = (HERE / "templates" / "live_dashboard.html").read_text(encoding="utf-8")
TRADING_COINS_FILE = HERE / "trading_coins.json"
PAPER2_TRADING_COINS_FILE = PAPER_LOG_DIR / "paper2_trading_coins.json"
PAPER3_TRADING_COINS_FILE = PAPER_LOG_DIR / "paper3_trading_coins.json"
SETTINGS_FILE = HERE / "settings.json"
PAPER_SETTINGS_FILE = PAPER_LOG_DIR / "paper_settings.json"
PAPER_DATA_FILE = PAPER_LOG_DIR / "paper_trades.json"
PAPER2_DATA_FILE = PAPER_LOG_DIR / "paper2_trades.json"
PAPER3_DATA_FILE = PAPER_LOG_DIR / "paper3_trades.json"
CORE_PID_FILE = HERE / "live_trading_core.pid"
CORE_SCRIPT = HERE / "live_trading_core.py"
INITIAL_PAPER_BALANCE = 20.0

REDIS_LIVE_STATE_KEY = os.getenv("REDIS_LIVE_STATE_KEY", "cryptobot:live_state")
REDIS_CORE_COMMAND_KEY = os.getenv("REDIS_CORE_COMMAND_KEY", "cryptobot:core_command")

DEFAULT_SETTINGS = {
    "margin_fraction": 0.50,
    "target_leverage": 50,
    "max_trades_per_day": 5000,
    "fee_kill_switch": True,
    "stale_timeout_sec": 60,
    "session_order_limit": 12000,
    "max_orders_per_hour": 360,
    "max_margin_usdt": 12,
    "manual_position_value_enabled": False,
    "manual_position_value_usdt": 0,
    "use_paper2_preset_for_real": False,
    "fetch_trade_coins_only": False,
}

DEFAULT_PAPER_SETTINGS = {
    "margin_per_trade": 5.0,
    "leverage": 50,
    "stop_loss_pct": -5.0,
    "take_profit_pct": 5.0,
    "stale_timeout_sec": 60,
}


def _load_json(path: Path, default):
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return default


def _save_json(path: Path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


def _load_coins(path: Path) -> list[str]:
    data = _load_json(path, [])
    return [str(c).upper() for c in data] if isinstance(data, list) else []


async def _redis_client():
    import redis.asyncio as redis

    return redis.from_url(
        os.getenv("REDIS_URL", "redis://127.0.0.1:6381/0"),
        decode_responses=True,
        socket_connect_timeout=0.5,
        socket_timeout=0.5,
    )


async def _redis_set_json(key: str, payload: dict, ttl: int = 30):
    client = await _redis_client()
    try:
        await client.set(key, json.dumps(payload), ex=ttl)
    finally:
        await client.aclose()


async def _read_live_state() -> dict | None:
    try:
        client = await _redis_client()
        try:
            raw = await client.get(REDIS_LIVE_STATE_KEY)
        finally:
            await client.aclose()
        return json.loads(raw) if raw else None
    except Exception:
        return None


async def _send_core_command(action: str) -> dict:
    try:
        await _redis_set_json(
            REDIS_CORE_COMMAND_KEY, {"action": action, "ts": time.time()}, ttl=30
        )
        return {"success": True, "action": action}
    except Exception as e:
        return {
            "success": False,
            "error": f"Redis command failed: {e}",
            "action": action,
        }


def _core_pid() -> int | None:
    try:
        if not CORE_PID_FILE.exists():
            return None
        pid = int(CORE_PID_FILE.read_text(encoding="utf-8").strip())
        return pid if pid > 0 else None
    except Exception:
        return None


def _live_core_pids() -> list[int]:
    try:
        if os.name == "nt":
            script = (
                "Get-CimInstance Win32_Process | "
                "Where-Object { "
                "$_.Name -match '^python(w)?\\\\.exe$' -and "
                "$_.CommandLine -match 'live_trading_core\\\\.py' "
                "} | "
                "ForEach-Object { $_.ProcessId }"
            )
            result = subprocess.run(
                ["powershell", "-NoProfile", "-Command", script],
                capture_output=True,
                text=True,
                timeout=5,
            )
            return [
                int(x.strip())
                for x in result.stdout.splitlines()
                if x.strip().isdigit()
            ]
        result = subprocess.run(
            ["pgrep", "-f", "live_trading_core.py"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        return [
            int(x.strip())
            for x in result.stdout.splitlines()
            if x.strip().isdigit() and int(x.strip()) != os.getpid()
        ]
    except Exception:
        return []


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
    orphan_pids = [p for p in _live_core_pids() if p != pid]
    if not running and orphan_pids:
        pid = orphan_pids[0]
        running = True
        try:
            CORE_PID_FILE.write_text(str(pid), encoding="utf-8")
        except Exception:
            pass
    if pid and not running:
        CORE_PID_FILE.unlink(missing_ok=True)
        pid = None
    return {"running": running, "pid": pid, "orphan_pids": orphan_pids}


def _start_core_process(*, live_autostart: bool = False) -> dict:
    status = _core_status()
    if status["running"]:
        return {"success": True, "already_running": True, **status}
    env = dict(os.environ)
    env["DASHBOARD_START_CORE"] = "true"
    env["LIVE_CORE_AUTOSTART"] = "true" if live_autostart else "false"
    creationflags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    proc = subprocess.Popen(
        [sys.executable, str(CORE_SCRIPT)],
        cwd=str(HERE),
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
    pids = {p for p in [status.get("pid"), *status.get("orphan_pids", [])] if p}
    if not pids:
        CORE_PID_FILE.unlink(missing_ok=True)
        return {"success": True, "already_stopped": True, "running": False, "pid": None}
    try:
        if os.name == "nt":
            for pid in sorted(pids):
                subprocess.run(
                    ["taskkill", "/PID", str(pid), "/T", "/F"],
                    capture_output=True,
                    timeout=10,
                )
        else:
            for pid in sorted(pids):
                os.kill(pid, signal.SIGTERM)
        CORE_PID_FILE.unlink(missing_ok=True)
        return {
            "success": True,
            "running": False,
            "pid": None,
            "stopped_pids": sorted(pids),
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e),
            "running": True,
            "pid": status.get("pid"),
        }


def _stop_core_at_exit():
    try:
        result = _stop_core_process()
        print(f"[DASHBOARD] exit cleanup stopped core: {result}")
    except Exception:
        pass


atexit.register(_stop_core_at_exit)


def _number(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _format_paper_time(value) -> str:
    timestamp = _number(value)
    if timestamp <= 0:
        return ""
    return datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S")


def _fallback_paper_state(path: Path, settings: dict | None = None) -> dict:
    """Build dashboard data from the durable Paper file when Redis/core is offline."""
    data = _load_json(path, {})
    if not isinstance(data, dict):
        data = {}
    balance = _number(data.get("balance"), INITIAL_PAPER_BALANCE)
    margin_used = max(0.0, _number(data.get("margin_used")))
    total_trades = int(_number(data.get("total_trades")))
    wins = int(_number(data.get("wins")))
    losses = int(_number(data.get("losses")))

    positions = []
    for raw_position in data.get("open_positions", []) or []:
        if not isinstance(raw_position, dict):
            continue
        position = dict(raw_position)
        entry_price = _number(position.get("entry_price"))
        opened_at = _number(position.get("open_time"))
        position.update(
            {
                "current_price": entry_price,
                "pnl": 0.0,
                "pnl_percent": 0.0,
                "age": max(0.0, time.time() - opened_at) if opened_at else 0.0,
                "open_time": _format_paper_time(opened_at),
            }
        )
        positions.append(position)

    trade_history = []
    for raw_trade in reversed((data.get("trades", []) or [])[-100:]):
        if not isinstance(raw_trade, dict):
            continue
        trade = dict(raw_trade)
        entry_price = _number(trade.get("entry_price"))
        exit_price = _number(trade.get("exit_price"))
        entry_binance = _number(trade.get("entry_binance_price"))
        exit_binance = _number(trade.get("exit_binance_price"))
        trade.update(
            {
                "open_time": _format_paper_time(trade.get("open_time")),
                "close_time": _format_paper_time(trade.get("close_time")),
                "entry_deviation_pct": (
                    (entry_binance - entry_price) / entry_price * 100
                    if entry_price and entry_binance
                    else None
                ),
                "exit_deviation_pct": (
                    (exit_binance - exit_price) / exit_price * 100
                    if exit_price and exit_binance
                    else None
                ),
            }
        )
        trade_history.append(trade)

    return {
        "enabled": False,
        "balance": round(balance, 2),
        "equity": round(balance, 2),
        "margin_used": round(margin_used, 2),
        "available_margin": round(balance - margin_used, 2),
        "total_trades": total_trades,
        "wins": wins,
        "losses": losses,
        "winrate": round(wins / total_trades * 100, 1) if total_trades else 0,
        "initial_balance": INITIAL_PAPER_BALANCE,
        "settings": settings or {},
        "positions": positions,
        "trade_history": trade_history,
        "pending_orders": [],
        "recent_orders": [],
    }


async def _fallback_state() -> dict:
    settings = _load_json(SETTINGS_FILE, DEFAULT_SETTINGS)
    paper_settings = _load_json(PAPER_SETTINGS_FILE, DEFAULT_PAPER_SETTINGS)
    return {
        "bot_status": "stopped",
        "trading": False,
        "account": {"equity": 0, "balance": 0, "available": 0, "day_pnl": 0},
        "positions": [],
        "total_pnl": 0,
        "total_trades": 0,
        "wins": 0,
        "losses": 0,
        "coins": [],
        "mexc_prices": {},
        "trading_coins": _load_coins(TRADING_COINS_FILE),
        "paper2_trading_coins": _load_coins(PAPER2_TRADING_COINS_FILE),
        "paper3_trading_coins": _load_coins(PAPER3_TRADING_COINS_FILE),
        "daily_trades": 0,
        "session_orders": 0,
        "orders_last_hour": 0,
        "settings": settings,
        "real_strategy": {
            "settings": {},
            "effective_settings": settings,
            "auto_bans": [],
        },
        "fee_kill": {"triggered": False, "reason": ""},
        "paper": _fallback_paper_state(PAPER_DATA_FILE, paper_settings),
        "paper2": _fallback_paper_state(PAPER2_DATA_FILE),
        "paper3": _fallback_paper_state(PAPER3_DATA_FILE),
        "updated_at": datetime.utcnow().strftime("%H:%M:%S UTC"),
    }


@asynccontextmanager
async def lifespan(app_: FastAPI):
    try:
        await db.init_db_async()
    except Exception as e:
        print(f"[DB] dashboard history unavailable: {e}")
    try:
        yield
    finally:
        result = _stop_core_process()
        print(f"[DASHBOARD] shutdown cleanup stopped core: {result}")


app = FastAPI(title="CryptoBot Dashboard", lifespan=lifespan)


@app.get("/")
async def index():
    return Response(LIVE_HTML, media_type="text/html")


@app.get("/api/live")
async def api_live():
    state = await _read_live_state() or await _fallback_state()
    core = _core_status()
    state["core"] = core
    state["trading"] = bool(core["running"] and state.get("trading"))
    state["bot_status"] = (
        "running" if state["trading"] else ("paused" if core["running"] else "stopped")
    )
    return JSONResponse(state)


@app.post("/api/trading/start")
async def trading_start():
    status = _core_status()
    if not status["running"]:
        result = _start_core_process(live_autostart=True)
        return JSONResponse({**result, "message": "Trading core started"})
    result = await _send_core_command("resume")
    return JSONResponse({**result, **_core_status(), "message": "Trading resumed"})


@app.post("/api/trading/stop")
async def trading_stop():
    result = await _send_core_command("pause")
    return JSONResponse({**result, **_core_status(), "message": "Trading paused"})


@app.post("/api/emergency_stop")
async def emergency_stop():
    return JSONResponse({**_stop_core_process(), "message": "Trading core stopped"})


@app.get("/api/trade_history")
async def api_trade_history(limit: int = 100):
    return JSONResponse(
        {"trades": await db.get_trade_history_async(limit=min(limit, 1000))}
    )


@app.get("/api/paper2/history")
async def api_paper2_history(limit: int = 500):
    return JSONResponse(
        {"trades": await db.get_paper2_trade_history_async(limit=min(limit, 5000))}
    )


@app.get("/api/paper3/history")
async def api_paper3_history(limit: int = 500):
    return JSONResponse(
        {"trades": await db.get_paper3_trade_history_async(limit=min(limit, 5000))}
    )


@app.get("/api/paper/db_history")
async def api_paper_db_history(limit: int = 500):
    return JSONResponse(
        {"trades": await db.get_paper_trade_history_async(limit=min(limit, 5000))}
    )


@app.get("/api/trading_coins")
async def api_get_trading_coins():
    return JSONResponse({"coins": _load_coins(TRADING_COINS_FILE)})


@app.post("/api/trading_coins")
async def api_set_trading_coins(req: Request):
    body = await req.json()
    coins = [str(c).upper() for c in body.get("coins", [])]
    _save_json(TRADING_COINS_FILE, coins)
    return JSONResponse({"success": True, "coins": coins})


@app.get("/api/paper2/trading_coins")
async def api_get_paper2_trading_coins():
    return JSONResponse({"coins": _load_coins(PAPER2_TRADING_COINS_FILE)})


@app.post("/api/paper2/trading_coins")
async def api_set_paper2_trading_coins(req: Request):
    body = await req.json()
    coins = [str(c).upper() for c in body.get("coins", [])]
    _save_json(PAPER2_TRADING_COINS_FILE, coins)
    return JSONResponse({"success": True, "coins": coins})


@app.get("/api/paper3/trading_coins")
async def api_get_paper3_trading_coins():
    return JSONResponse({"coins": _load_coins(PAPER3_TRADING_COINS_FILE)})


@app.post("/api/paper3/trading_coins")
async def api_set_paper3_trading_coins(req: Request):
    body = await req.json()
    coins = [str(c).upper() for c in body.get("coins", [])]
    _save_json(PAPER3_TRADING_COINS_FILE, coins)
    return JSONResponse({"success": True, "coins": coins})


@app.get("/api/settings")
async def api_get_settings():
    return JSONResponse(_load_json(SETTINGS_FILE, DEFAULT_SETTINGS))


@app.post("/api/settings")
async def api_set_settings(req: Request):
    body = await req.json()
    settings = dict(DEFAULT_SETTINGS)
    settings.update(body)
    _save_json(SETTINGS_FILE, settings)
    return JSONResponse({"success": True, "settings": settings})


@app.get("/api/paper/settings")
async def api_get_paper_settings():
    return JSONResponse(_load_json(PAPER_SETTINGS_FILE, DEFAULT_PAPER_SETTINGS))


@app.post("/api/paper/settings")
async def api_set_paper_settings(req: Request):
    body = await req.json()
    settings = dict(DEFAULT_PAPER_SETTINGS)
    settings.update(body)
    _save_json(PAPER_SETTINGS_FILE, settings)
    return JSONResponse({"success": True, "settings": settings})


@app.post("/api/close_position")
async def api_close_position():
    return JSONResponse(
        {
            "success": False,
            "error": "Close positions from live_trading_core, not dashboard",
        }
    )


@app.post("/api/bans/clear")
async def api_clear_bans():
    return JSONResponse(
        {"success": False, "error": "Ban management belongs to live_trading_core"}
    )


async def _send_paper_command(mode: str, action: str) -> JSONResponse:
    status = _core_status()
    if not status["running"]:
        started = _start_core_process(live_autostart=False)
        if not started.get("success"):
            return JSONResponse(started)
    command = f"{mode}_{action}"
    result = await _send_core_command(command)
    return JSONResponse(
        {**result, **_core_status(), "message": f"{mode} {action} requested"}
    )


@app.post("/api/paper/start")
async def api_paper_start():
    return await _send_paper_command("paper", "start")


@app.post("/api/paper/stop")
async def api_paper_stop():
    return await _send_paper_command("paper", "stop")


@app.post("/api/paper/reset")
async def api_paper_reset():
    return await _send_paper_command("paper", "reset")


@app.post("/api/paper2/start")
async def api_paper2_start():
    return await _send_paper_command("paper2", "start")


@app.post("/api/paper2/stop")
async def api_paper2_stop():
    return await _send_paper_command("paper2", "stop")


@app.post("/api/paper2/reset")
async def api_paper2_reset():
    return await _send_paper_command("paper2", "reset")


@app.post("/api/paper3/start")
async def api_paper3_start():
    return await _send_paper_command("paper3", "start")


@app.post("/api/paper3/stop")
async def api_paper3_stop():
    return await _send_paper_command("paper3", "stop")


@app.post("/api/paper3/reset")
async def api_paper3_reset():
    return await _send_paper_command("paper3", "reset")


@app.get("/api/trades/csv")
async def real_trades_csv():
    import csv
    import io

    trades = await db.get_trade_history_async(limit=10000)
    output = io.StringIO()
    writer = csv.writer(output)
    if trades:
        columns = list(trades[0].keys())
        writer.writerow(columns)
        for trade in trades:
            writer.writerow([trade.get(column, "") for column in columns])
    return Response(
        output.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=real_trades.csv"},
    )


if __name__ == "__main__":
    dashboard_url = "http://localhost:5000"
    print(f"CryptoBot dashboard is starting: {dashboard_url}", flush=True)
    if os.getenv("DASHBOARD_OPEN_BROWSER", "true").lower() in {
        "1",
        "true",
        "yes",
        "on",
    }:
        import socket
        import threading
        import webbrowser

        def open_browser_when_ready():
            for _ in range(120):
                try:
                    with socket.create_connection(("127.0.0.1", 5000), timeout=0.2):
                        webbrowser.open(dashboard_url)
                        return
                except OSError:
                    time.sleep(0.25)

        threading.Thread(target=open_browser_when_ready, daemon=True).start()
    uvicorn.run(
        "web_dashboard:app",
        host="0.0.0.0",
        port=5000,
        log_level="info",
        reload=False,
    )
