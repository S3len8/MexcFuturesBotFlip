import os
import time
from datetime import datetime
from dotenv import load_dotenv
from pathlib import Path

load_dotenv(Path(__file__).parent / ".env")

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
            print(f"[DB] Базу {DB_CONFIG['dbname']} створено")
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
            exit_binance_price DOUBLE PRECISION DEFAULT NULL
        )
    """)
    # Додаємо нові колонки для старих БД (не ламає, якщо вже є)
    for col in ("entry_binance_price", "exit_binance_price"):
        try:
            cur.execute(f"ALTER TABLE closed_trades ADD COLUMN IF NOT EXISTS {col} DOUBLE PRECISION DEFAULT NULL")
        except Exception:
            pass
    cur.close()
    global _conn
    _conn = conn
    print("[DB] Таблицю closed_trades ініціалізовано")


def save_trade(symbol: str, side: str, entry_price: float, exit_price: float,
               volume: float, pnl: float, pnl_percent: float,
               reason: str, opened_at: float,
               entry_binance_price: float = None, exit_binance_price: float = None):
    try:
        conn = _get_conn()
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO closed_trades
                (symbol, side, entry_price, exit_price, volume, pnl, pnl_percent, reason, opened_at,
                 entry_binance_price, exit_binance_price)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            symbol, side, entry_price, exit_price, volume,
            round(pnl, 2), round(pnl_percent, 2),
            reason, datetime.fromtimestamp(opened_at) if opened_at else None,
            entry_binance_price, exit_binance_price,
        ))
        cur.close()
    except Exception as e:
        print(f"[DB] Помилка збереження угоди: {e}")


def get_trade_history(limit: int = 100) -> list[dict]:
    try:
        conn = _get_conn()
        cur = conn.cursor()
        cur.execute("""
            SELECT id, symbol, side, entry_price, exit_price, volume,
                   pnl, pnl_percent, reason, opened_at, closed_at,
                   entry_binance_price, exit_binance_price
            FROM closed_trades
            ORDER BY closed_at DESC
            LIMIT %s
        """, (limit,))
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
                "opened_at": r[9].strftime("%H:%M:%S") if r[9] else "",
                "closed_at": r[10].strftime("%Y-%m-%d %H:%M:%S") if r[10] else "",
                "entry_binance_price": r[11],
                "exit_binance_price": r[12],
            }
            for r in rows
        ]
    except Exception as e:
        print(f"[DB] Помилка читання історії: {e}")
        return []
