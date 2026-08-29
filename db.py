import asyncio
import os
from functools import partial
from datetime import datetime, timezone
from dotenv import load_dotenv
from pathlib import Path

from utils.logging_config import get_logger

load_dotenv(Path(__file__).parent / ".env")
logger = get_logger(__name__)
MAX_REASON_LEN = 160

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", 5432)),
    "dbname": os.getenv("DB_NAME", "cryptobot"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres"),
}

_conn = None


def _get_conn():
    global _conn
    if _conn is None or _conn.closed:
        import psycopg2

        _conn = psycopg2.connect(**DB_CONFIG)
        _conn.autocommit = True
    return _conn


def init_db():
    import psycopg2

    try:
        conn = psycopg2.connect(**DB_CONFIG)
    except psycopg2.OperationalError:
        # Maybe DB doesn't exist — try creating it via postgres db
        try:
            base = {**DB_CONFIG, "dbname": "postgres"}
            tmp = psycopg2.connect(**base)
            tmp.autocommit = True
            cur = tmp.cursor()
            cur.execute(f'CREATE DATABASE "{DB_CONFIG["dbname"]}"')
            cur.close()
            tmp.close()
            logger.info("[DB] Database %s created", DB_CONFIG["dbname"])
            conn = psycopg2.connect(**DB_CONFIG)
        except Exception:
            raise
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS closed_trades (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(20) NOT NULL,
            side VARCHAR(10) NOT NULL,
            entry_price DOUBLE PRECISION,
            exit_price DOUBLE PRECISION,
            volume DOUBLE PRECISION,
            pnl DOUBLE PRECISION,
            pnl_percent DOUBLE PRECISION,
            reason VARCHAR(50),
            opened_at TIMESTAMP,
            closed_at TIMESTAMP DEFAULT NOW(),
            entry_binance_price DOUBLE PRECISION DEFAULT NULL,
            entry_binance_bid DOUBLE PRECISION DEFAULT NULL,
            entry_binance_ask DOUBLE PRECISION DEFAULT NULL,
            exit_binance_price DOUBLE PRECISION DEFAULT NULL,
            entry_mexc_bid DOUBLE PRECISION DEFAULT NULL,
            entry_mexc_ask DOUBLE PRECISION DEFAULT NULL,
            entry_mexc_bid_qty DOUBLE PRECISION DEFAULT NULL,
            entry_mexc_ask_qty DOUBLE PRECISION DEFAULT NULL,
            exit_mexc_bid DOUBLE PRECISION DEFAULT NULL,
            exit_mexc_ask DOUBLE PRECISION DEFAULT NULL,
            exit_mexc_bid_qty DOUBLE PRECISION DEFAULT NULL,
            exit_mexc_ask_qty DOUBLE PRECISION DEFAULT NULL,
            exit_binance_bid DOUBLE PRECISION DEFAULT NULL,
            exit_binance_ask DOUBLE PRECISION DEFAULT NULL,
            intended_exit_price DOUBLE PRECISION DEFAULT NULL,
            intended_exit_bid DOUBLE PRECISION DEFAULT NULL,
            intended_exit_ask DOUBLE PRECISION DEFAULT NULL,
            entry_fee DOUBLE PRECISION DEFAULT 0,
            exit_fee DOUBLE PRECISION DEFAULT 0,
            total_fee DOUBLE PRECISION DEFAULT 0
        )
    """)
    # Додаємо нові колонки для старих БД (не ламає, якщо вже є)
    columns = {
        "entry_binance_price": "DOUBLE PRECISION DEFAULT NULL",
        "entry_binance_bid": "DOUBLE PRECISION DEFAULT NULL",
        "entry_binance_ask": "DOUBLE PRECISION DEFAULT NULL",
        "exit_binance_price": "DOUBLE PRECISION DEFAULT NULL",
        "entry_mexc_bid": "DOUBLE PRECISION DEFAULT NULL",
        "entry_mexc_ask": "DOUBLE PRECISION DEFAULT NULL",
        "entry_mexc_bid_qty": "DOUBLE PRECISION DEFAULT NULL",
        "entry_mexc_ask_qty": "DOUBLE PRECISION DEFAULT NULL",
        "exit_mexc_bid": "DOUBLE PRECISION DEFAULT NULL",
        "exit_mexc_ask": "DOUBLE PRECISION DEFAULT NULL",
        "exit_mexc_bid_qty": "DOUBLE PRECISION DEFAULT NULL",
        "exit_mexc_ask_qty": "DOUBLE PRECISION DEFAULT NULL",
        "exit_binance_bid": "DOUBLE PRECISION DEFAULT NULL",
        "exit_binance_ask": "DOUBLE PRECISION DEFAULT NULL",
        "intended_exit_price": "DOUBLE PRECISION DEFAULT NULL",
        "intended_exit_bid": "DOUBLE PRECISION DEFAULT NULL",
        "intended_exit_ask": "DOUBLE PRECISION DEFAULT NULL",
        "entry_fee": "DOUBLE PRECISION DEFAULT 0",
        "exit_fee": "DOUBLE PRECISION DEFAULT 0",
        "total_fee": "DOUBLE PRECISION DEFAULT 0",
    }
    for col, ddl in columns.items():
        try:
            cur.execute(
                f"ALTER TABLE closed_trades ADD COLUMN IF NOT EXISTS {col} {ddl}"
            )
        except Exception:
            pass
    try:
        cur.execute("ALTER TABLE closed_trades ALTER COLUMN reason TYPE VARCHAR(160)")
    except Exception:
        pass
    cur.execute("""
        CREATE TABLE IF NOT EXISTS paper_trades (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(20) NOT NULL,
            side VARCHAR(10) NOT NULL,
            entry_price DOUBLE PRECISION,
            exit_price DOUBLE PRECISION,
            entry_binance_price DOUBLE PRECISION DEFAULT NULL,
            exit_binance_price DOUBLE PRECISION DEFAULT NULL,
            entry_deviation_pct DOUBLE PRECISION DEFAULT NULL,
            exit_deviation_pct DOUBLE PRECISION DEFAULT NULL,
            volume DOUBLE PRECISION,
            margin DOUBLE PRECISION,
            leverage INTEGER,
            pnl DOUBLE PRECISION,
            pnl_percent DOUBLE PRECISION,
            reason VARCHAR(80),
            hold_seconds DOUBLE PRECISION,
            entry_fee DOUBLE PRECISION DEFAULT 0,
            exit_fee DOUBLE PRECISION DEFAULT 0,
            total_fee DOUBLE PRECISION DEFAULT 0,
            opened_at TIMESTAMP,
            closed_at TIMESTAMP DEFAULT NOW()
        )
    """)
    paper_columns = {
        "entry_binance_price": "DOUBLE PRECISION DEFAULT NULL",
        "exit_binance_price": "DOUBLE PRECISION DEFAULT NULL",
        "entry_deviation_pct": "DOUBLE PRECISION DEFAULT NULL",
        "exit_deviation_pct": "DOUBLE PRECISION DEFAULT NULL",
        "margin": "DOUBLE PRECISION",
        "leverage": "INTEGER",
        "hold_seconds": "DOUBLE PRECISION",
        "entry_fee": "DOUBLE PRECISION DEFAULT 0",
        "exit_fee": "DOUBLE PRECISION DEFAULT 0",
        "total_fee": "DOUBLE PRECISION DEFAULT 0",
    }
    for col, ddl in paper_columns.items():
        try:
            cur.execute(
                f"ALTER TABLE paper_trades ADD COLUMN IF NOT EXISTS {col} {ddl}"
            )
        except Exception:
            pass
    _ensure_paper2_table(cur)
    _ensure_paper3_table(cur)
    cur.close()
    global _conn
    _conn = conn
    logger.info("[DB] Trade tables initialized")


def _ensure_paper2_table(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS paper2_trades (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(20) NOT NULL,
            side VARCHAR(10) NOT NULL,
            entry_price DOUBLE PRECISION,
            exit_price DOUBLE PRECISION,
            entry_binance_price DOUBLE PRECISION DEFAULT NULL,
            exit_binance_price DOUBLE PRECISION DEFAULT NULL,
            entry_deviation_pct DOUBLE PRECISION DEFAULT NULL,
            exit_deviation_pct DOUBLE PRECISION DEFAULT NULL,
            volume DOUBLE PRECISION,
            margin DOUBLE PRECISION,
            leverage INTEGER,
            pnl DOUBLE PRECISION,
            pnl_percent DOUBLE PRECISION,
            reason VARCHAR(80),
            hold_seconds DOUBLE PRECISION,
            stop_against_pct DOUBLE PRECISION DEFAULT 0.1,
            entry_fee DOUBLE PRECISION DEFAULT 0,
            exit_fee DOUBLE PRECISION DEFAULT 0,
            total_fee DOUBLE PRECISION DEFAULT 0,
            opened_at TIMESTAMP,
            closed_at TIMESTAMP DEFAULT NOW()
        )
    """)
    paper2_columns = {
        "entry_binance_price": "DOUBLE PRECISION DEFAULT NULL",
        "exit_binance_price": "DOUBLE PRECISION DEFAULT NULL",
        "entry_deviation_pct": "DOUBLE PRECISION DEFAULT NULL",
        "exit_deviation_pct": "DOUBLE PRECISION DEFAULT NULL",
        "margin": "DOUBLE PRECISION",
        "leverage": "INTEGER",
        "hold_seconds": "DOUBLE PRECISION",
        "stop_against_pct": "DOUBLE PRECISION DEFAULT 0.1",
        "entry_fee": "DOUBLE PRECISION DEFAULT 0",
        "exit_fee": "DOUBLE PRECISION DEFAULT 0",
        "total_fee": "DOUBLE PRECISION DEFAULT 0",
    }
    for col, ddl in paper2_columns.items():
        try:
            cur.execute(
                f"ALTER TABLE paper2_trades ADD COLUMN IF NOT EXISTS {col} {ddl}"
            )
        except Exception:
            pass


def _ensure_paper3_table(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS paper3_trades (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(20) NOT NULL,
            side VARCHAR(10) NOT NULL,
            entry_price DOUBLE PRECISION,
            exit_price DOUBLE PRECISION,
            entry_binance_price DOUBLE PRECISION DEFAULT NULL,
            exit_binance_price DOUBLE PRECISION DEFAULT NULL,
            entry_deviation_pct DOUBLE PRECISION DEFAULT NULL,
            exit_deviation_pct DOUBLE PRECISION DEFAULT NULL,
            volume DOUBLE PRECISION,
            margin DOUBLE PRECISION,
            leverage INTEGER,
            pnl DOUBLE PRECISION,
            pnl_percent DOUBLE PRECISION,
            reason VARCHAR(120),
            hold_seconds DOUBLE PRECISION,
            stop_against_pct DOUBLE PRECISION DEFAULT 0.12,
            entry_fee DOUBLE PRECISION DEFAULT 0,
            exit_fee DOUBLE PRECISION DEFAULT 0,
            total_fee DOUBLE PRECISION DEFAULT 0,
            opened_at TIMESTAMP,
            closed_at TIMESTAMP DEFAULT NOW()
        )
    """)
    paper3_columns = {
        "entry_binance_price": "DOUBLE PRECISION DEFAULT NULL",
        "exit_binance_price": "DOUBLE PRECISION DEFAULT NULL",
        "entry_deviation_pct": "DOUBLE PRECISION DEFAULT NULL",
        "exit_deviation_pct": "DOUBLE PRECISION DEFAULT NULL",
        "margin": "DOUBLE PRECISION",
        "leverage": "INTEGER",
        "hold_seconds": "DOUBLE PRECISION",
        "stop_against_pct": "DOUBLE PRECISION DEFAULT 0.12",
        "entry_fee": "DOUBLE PRECISION DEFAULT 0",
        "exit_fee": "DOUBLE PRECISION DEFAULT 0",
        "total_fee": "DOUBLE PRECISION DEFAULT 0",
    }
    for col, ddl in paper3_columns.items():
        try:
            cur.execute(
                f"ALTER TABLE paper3_trades ADD COLUMN IF NOT EXISTS {col} {ddl}"
            )
        except Exception:
            pass


def save_trade(
    symbol: str,
    side: str,
    entry_price: float,
    exit_price: float,
    volume: float,
    pnl: float,
    pnl_percent: float,
    reason: str,
    opened_at: float,
    entry_binance_price: float = None,
    exit_binance_price: float = None,
    entry_binance_bid: float = None,
    entry_binance_ask: float = None,
    entry_fee: float = 0.0,
    exit_fee: float = 0.0,
    entry_mexc_bid: float = None,
    entry_mexc_ask: float = None,
    entry_mexc_bid_qty: float = None,
    entry_mexc_ask_qty: float = None,
    exit_mexc_bid: float = None,
    exit_mexc_ask: float = None,
    exit_mexc_bid_qty: float = None,
    exit_mexc_ask_qty: float = None,
    exit_binance_bid: float = None,
    exit_binance_ask: float = None,
    intended_exit_price: float = None,
    intended_exit_bid: float = None,
    intended_exit_ask: float = None,
):
    try:
        total_fee = (entry_fee or 0.0) + (exit_fee or 0.0)
        reason = str(reason or "")[:MAX_REASON_LEN]
        conn = _get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                "ALTER TABLE closed_trades ALTER COLUMN reason TYPE VARCHAR(160)"
            )
        except Exception:
            pass
        cur.execute(
            """
            INSERT INTO closed_trades
                (symbol, side, entry_price, exit_price, volume, pnl, pnl_percent, reason, opened_at,
                 entry_binance_price, entry_binance_bid, entry_binance_ask, exit_binance_price,
                 entry_mexc_bid, entry_mexc_ask, entry_mexc_bid_qty, entry_mexc_ask_qty,
                 exit_mexc_bid, exit_mexc_ask, exit_mexc_bid_qty, exit_mexc_ask_qty,
                 exit_binance_bid, exit_binance_ask,
                 intended_exit_price, intended_exit_bid, intended_exit_ask,
                 entry_fee, exit_fee, total_fee)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
            (
                symbol,
                side,
                entry_price,
                exit_price,
                volume,
                pnl,
                pnl_percent,
                reason,
                datetime.fromtimestamp(opened_at, tz=timezone.utc).replace(tzinfo=None)
                if opened_at
                else None,
                entry_binance_price,
                entry_binance_bid,
                entry_binance_ask,
                exit_binance_price,
                entry_mexc_bid,
                entry_mexc_ask,
                entry_mexc_bid_qty,
                entry_mexc_ask_qty,
                exit_mexc_bid,
                exit_mexc_ask,
                exit_mexc_bid_qty,
                exit_mexc_ask_qty,
                exit_binance_bid,
                exit_binance_ask,
                intended_exit_price,
                intended_exit_bid,
                intended_exit_ask,
                entry_fee,
                exit_fee,
                total_fee,
            ),
        )
        cur.close()
    except Exception as e:
        logger.exception("[DB] Trade save error: %s", e)


def get_trade_history(limit: int = 100) -> list[dict]:
    try:
        conn = _get_conn()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT id, symbol, side, entry_price, exit_price, volume,
                   pnl, pnl_percent, reason, opened_at, closed_at,
                   entry_binance_price, entry_binance_bid, entry_binance_ask, exit_binance_price,
                   entry_mexc_bid, entry_mexc_ask, entry_mexc_bid_qty, entry_mexc_ask_qty,
                   exit_mexc_bid, exit_mexc_ask, exit_mexc_bid_qty, exit_mexc_ask_qty,
                   exit_binance_bid, exit_binance_ask,
                   intended_exit_price, intended_exit_bid, intended_exit_ask,
                   entry_fee, exit_fee, total_fee
            FROM closed_trades
            ORDER BY closed_at DESC
            LIMIT %s
        """,
            (limit,),
        )
        rows = cur.fetchall()
        cur.close()
        return [
            {
                "id": r[0],
                "symbol": r[1],
                "side": r[2],
                "entry_price": r[3],
                "exit_price": r[4],
                "volume": r[5],
                "pnl": r[6],
                "pnl_percent": r[7],
                "reason": r[8],
                "opened_at": r[9].strftime("%Y-%m-%d %H:%M:%S") if r[9] else "",
                "closed_at": r[10].strftime("%Y-%m-%d %H:%M:%S") if r[10] else "",
                "entry_binance_price": r[11],
                "entry_binance_bid": r[12],
                "entry_binance_ask": r[13],
                "exit_binance_price": r[14],
                "entry_mexc_bid": r[15],
                "entry_mexc_ask": r[16],
                "entry_mexc_bid_qty": r[17],
                "entry_mexc_ask_qty": r[18],
                "exit_mexc_bid": r[19],
                "exit_mexc_ask": r[20],
                "exit_mexc_bid_qty": r[21],
                "exit_mexc_ask_qty": r[22],
                "exit_binance_bid": r[23],
                "exit_binance_ask": r[24],
                "intended_exit_price": r[25],
                "intended_exit_bid": r[26],
                "intended_exit_ask": r[27],
                "entry_fee": r[28],
                "exit_fee": r[29],
                "total_fee": r[30],
            }
            for r in rows
        ]
    except Exception as e:
        logger.exception("[DB] Trade history read error: %s", e)
        return []


def _save_paper_trade_to_table(
    table: str,
    symbol: str,
    side: str,
    entry_price: float,
    exit_price: float,
    volume: float,
    margin: float,
    leverage: int,
    pnl: float,
    pnl_percent: float,
    reason: str,
    opened_at: float,
    closed_at: float,
    entry_binance_price: float = None,
    exit_binance_price: float = None,
    entry_fee: float = 0.0,
    exit_fee: float = 0.0,
    stop_against_pct: float = None,
):
    if table not in {"paper_trades", "paper2_trades", "paper3_trades"}:
        raise ValueError(f"Unsupported paper trade table: {table}")
    try:
        entry_deviation_pct = None
        exit_deviation_pct = None
        if entry_binance_price and entry_price:
            entry_deviation_pct = (
                (entry_binance_price - entry_price) / entry_price * 100
            )
        if exit_binance_price and exit_price:
            exit_deviation_pct = (exit_binance_price - exit_price) / exit_price * 100
        total_fee = (entry_fee or 0.0) + (exit_fee or 0.0)
        hold_seconds = (closed_at - opened_at) if opened_at and closed_at else None
        conn = _get_conn()
        cur = conn.cursor()
        if table in {"paper2_trades", "paper3_trades"}:
            cur.execute(
                """
                INSERT INTO """
                + table
                + """
                    (symbol, side, entry_price, exit_price, entry_binance_price, exit_binance_price,
                     entry_deviation_pct, exit_deviation_pct, volume, margin, leverage,
                     pnl, pnl_percent, reason, hold_seconds, stop_against_pct,
                     entry_fee, exit_fee, total_fee, opened_at, closed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    symbol,
                    side,
                    entry_price,
                    exit_price,
                    entry_binance_price,
                    exit_binance_price,
                    entry_deviation_pct,
                    exit_deviation_pct,
                    volume,
                    margin,
                    leverage,
                    pnl,
                    pnl_percent,
                    reason,
                    hold_seconds,
                    stop_against_pct,
                    entry_fee,
                    exit_fee,
                    total_fee,
                    datetime.fromtimestamp(opened_at) if opened_at else None,
                    datetime.fromtimestamp(closed_at) if closed_at else None,
                ),
            )
        else:
            cur.execute(
                """
                INSERT INTO paper_trades
                (symbol, side, entry_price, exit_price, entry_binance_price, exit_binance_price,
                 entry_deviation_pct, exit_deviation_pct, volume, margin, leverage,
                 pnl, pnl_percent, reason, hold_seconds, entry_fee, exit_fee, total_fee,
                 opened_at, closed_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    symbol,
                    side,
                    entry_price,
                    exit_price,
                    entry_binance_price,
                    exit_binance_price,
                    entry_deviation_pct,
                    exit_deviation_pct,
                    volume,
                    margin,
                    leverage,
                    pnl,
                    pnl_percent,
                    reason,
                    hold_seconds,
                    entry_fee,
                    exit_fee,
                    total_fee,
                    datetime.fromtimestamp(opened_at) if opened_at else None,
                    datetime.fromtimestamp(closed_at) if closed_at else None,
                ),
            )
        cur.close()
    except Exception as e:
        logger.exception("[DB] %s save error: %s", table, e)


def save_paper_trade(
    symbol: str,
    side: str,
    entry_price: float,
    exit_price: float,
    volume: float,
    margin: float,
    leverage: int,
    pnl: float,
    pnl_percent: float,
    reason: str,
    opened_at: float,
    closed_at: float,
    entry_binance_price: float = None,
    exit_binance_price: float = None,
    entry_fee: float = 0.0,
    exit_fee: float = 0.0,
):
    _save_paper_trade_to_table(
        "paper_trades",
        symbol,
        side,
        entry_price,
        exit_price,
        volume,
        margin,
        leverage,
        pnl,
        pnl_percent,
        reason,
        opened_at,
        closed_at,
        entry_binance_price,
        exit_binance_price,
        entry_fee,
        exit_fee,
    )


def save_paper2_trade(
    symbol: str,
    side: str,
    entry_price: float,
    exit_price: float,
    volume: float,
    margin: float,
    leverage: int,
    pnl: float,
    pnl_percent: float,
    reason: str,
    opened_at: float,
    closed_at: float,
    entry_binance_price: float = None,
    exit_binance_price: float = None,
    entry_fee: float = 0.0,
    exit_fee: float = 0.0,
    stop_against_pct: float = 0.1,
):
    _save_paper_trade_to_table(
        "paper2_trades",
        symbol,
        side,
        entry_price,
        exit_price,
        volume,
        margin,
        leverage,
        pnl,
        pnl_percent,
        reason,
        opened_at,
        closed_at,
        entry_binance_price,
        exit_binance_price,
        entry_fee,
        exit_fee,
        stop_against_pct,
    )


def save_paper3_trade(
    symbol: str,
    side: str,
    entry_price: float,
    exit_price: float,
    volume: float,
    margin: float,
    leverage: int,
    pnl: float,
    pnl_percent: float,
    reason: str,
    opened_at: float,
    closed_at: float,
    entry_binance_price: float = None,
    exit_binance_price: float = None,
    entry_fee: float = 0.0,
    exit_fee: float = 0.0,
    stop_against_pct: float = 0.12,
):
    _save_paper_trade_to_table(
        "paper3_trades",
        symbol,
        side,
        entry_price,
        exit_price,
        volume,
        margin,
        leverage,
        pnl,
        pnl_percent,
        reason,
        opened_at,
        closed_at,
        entry_binance_price,
        exit_binance_price,
        entry_fee,
        exit_fee,
        stop_against_pct,
    )


def get_paper_trade_history(limit: int = 100) -> list[dict]:
    return _get_paper_trade_history_from_table("paper_trades", limit)


def get_paper2_trade_history(limit: int = 100) -> list[dict]:
    return _get_paper_trade_history_from_table("paper2_trades", limit)


def get_paper3_trade_history(limit: int = 100) -> list[dict]:
    return _get_paper_trade_history_from_table("paper3_trades", limit)


def _get_paper_trade_history_from_table(table: str, limit: int = 100) -> list[dict]:
    if table not in {"paper_trades", "paper2_trades", "paper3_trades"}:
        raise ValueError(f"Unsupported paper trade table: {table}")
    try:
        conn = _get_conn()
        cur = conn.cursor()
        stop_col = (
            ", stop_against_pct" if table in {"paper2_trades", "paper3_trades"} else ""
        )
        cur.execute(
            f"""
            SELECT id, symbol, side, entry_price, exit_price,
                   entry_binance_price, exit_binance_price,
                   entry_deviation_pct, exit_deviation_pct,
                   volume, margin, leverage, pnl, pnl_percent, reason,
                   hold_seconds{stop_col}, entry_fee, exit_fee, total_fee, opened_at, closed_at
            FROM {table}
            ORDER BY closed_at DESC
            LIMIT %s
        """,
            (limit,),
        )
        rows = cur.fetchall()
        cur.close()
        result = []
        for r in rows:
            offset = 1 if table in {"paper2_trades", "paper3_trades"} else 0
            item = {
                "id": r[0],
                "symbol": r[1],
                "side": r[2],
                "entry_price": r[3],
                "exit_price": r[4],
                "entry_binance_price": r[5],
                "exit_binance_price": r[6],
                "entry_deviation_pct": r[7],
                "exit_deviation_pct": r[8],
                "volume": r[9],
                "margin": r[10],
                "leverage": r[11],
                "pnl": r[12],
                "pnl_percent": r[13],
                "reason": r[14],
                "hold_seconds": r[15],
                "entry_fee": r[16 + offset],
                "exit_fee": r[17 + offset],
                "total_fee": r[18 + offset],
                "opened_at": r[19 + offset].strftime("%Y-%m-%d %H:%M:%S")
                if r[19 + offset]
                else "",
                "closed_at": r[20 + offset].strftime("%Y-%m-%d %H:%M:%S")
                if r[20 + offset]
                else "",
            }
            if table in {"paper2_trades", "paper3_trades"}:
                item["stop_against_pct"] = r[16]
            result.append(item)
        return result
    except Exception as e:
        logger.exception("[DB] %s history read error: %s", table, e)
        return []


async def _to_thread(func, *args, **kwargs):
    return await asyncio.to_thread(partial(func, *args, **kwargs))


async def init_db_async():
    return await _to_thread(init_db)


async def get_trade_history_async(limit: int = 100) -> list[dict]:
    return await _to_thread(get_trade_history, limit)


async def get_paper_trade_history_async(limit: int = 100) -> list[dict]:
    return await _to_thread(get_paper_trade_history, limit)


async def get_paper2_trade_history_async(limit: int = 100) -> list[dict]:
    return await _to_thread(get_paper2_trade_history, limit)


async def get_paper3_trade_history_async(limit: int = 100) -> list[dict]:
    return await _to_thread(get_paper3_trade_history, limit)
