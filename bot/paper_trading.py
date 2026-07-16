import asyncio
import time
import os
from pathlib import Path
from datetime import datetime
from dataclasses import dataclass, asdict
from typing import Optional

from api.mexc import calc_volume
from utils import json_compat as json
from utils.logging_config import get_logger

logger = get_logger(__name__)

DATA_FILE = str(Path(__file__).parent.parent / "logs_paper_bot" / "paper_trades.json")

INITIAL_BALANCE = 20.0
MARGIN_PER_TRADE = 5.0
LEVERAGE = 50
STALE_TIMEOUT = 180      # close if position held too long without convergence
MAX_HOLD_TIME = 180
STOP_LOSS_PCT = -5.0     # close if P&L drops below this %
TAKE_PROFIT_PCT = 5.0    # close if P&L exceeds this %


@dataclass
class PaperPosition:
    symbol: str
    side: str  # LONG / SHORT
    entry_price: float
    margin: float
    leverage: int
    volume: float
    open_time: float
    entry_binance_price: Optional[float] = None
    close_time: Optional[float] = None
    exit_price: Optional[float] = None
    exit_binance_price: Optional[float] = None
    pnl: Optional[float] = None
    pnl_percent: Optional[float] = None
    entry_fee: float = 0.0
    exit_fee: float = 0.0
    total_fee: float = 0.0
    reason: str = ""


class PaperAccount:
    def __init__(self, data_file: str = DATA_FILE, persist_db: bool = True,
                 db_save_func: str = "save_paper_trade", db_extra: dict | None = None):
        self.data_file = data_file
        self.persist_db = persist_db
        self.db_save_func = db_save_func
        self.db_extra = db_extra or {}
        self.balance = INITIAL_BALANCE
        self.equity = INITIAL_BALANCE
        self.margin_used = 0.0
        self.open_positions: dict[str, PaperPosition] = {}
        self.trade_history: list[PaperPosition] = []
        self.total_trades = 0
        self.wins = 0
        self.losses = 0
        self._last_mexc_prices: dict[str, float] = {}
        self.load()

    @property
    def available_margin(self) -> float:
        return self.balance - self.margin_used

    def _margin_for_trade(self, equity: Optional[float] = None) -> float:
        account_value = self.equity if equity is None else equity
        return max(2.0, min(account_value * 0.50, 12.0))

    def open_long(
        self,
        symbol: str,
        price: float,
        *,
        leverage: Optional[int] = None,
        entry_binance_price: Optional[float] = None,
        margin: Optional[float] = None,
    ) -> bool:
        margin = self._margin_for_trade() if margin is None else margin
        if self.available_margin < margin:
            return False
        if symbol in self.open_positions:
            return False
        lev = leverage or LEVERAGE
        vol = calc_volume(f"{symbol}_USDT", margin * lev, price)
        pos = PaperPosition(
            symbol=symbol,
            side="LONG",
            entry_price=price,
            margin=margin,
            leverage=lev,
            volume=vol,
            open_time=time.time(),
            entry_binance_price=entry_binance_price,
        )
        self.open_positions[symbol] = pos
        self.margin_used += margin
        return True

    def open_short(
        self,
        symbol: str,
        price: float,
        *,
        leverage: Optional[int] = None,
        entry_binance_price: Optional[float] = None,
        margin: Optional[float] = None,
    ) -> bool:
        margin = self._margin_for_trade() if margin is None else margin
        if self.available_margin < margin:
            return False
        if symbol in self.open_positions:
            return False
        lev = leverage or LEVERAGE
        vol = calc_volume(f"{symbol}_USDT", margin * lev, price)
        pos = PaperPosition(
            symbol=symbol,
            side="SHORT",
            entry_price=price,
            margin=margin,
            leverage=lev,
            volume=vol,
            open_time=time.time(),
            entry_binance_price=entry_binance_price,
        )
        self.open_positions[symbol] = pos
        self.margin_used += margin
        return True

    def close_position(
        self,
        symbol: str,
        price: float,
        reason: str = "convergence",
        *,
        exit_binance_price: Optional[float] = None,
    ):
        pos = self.open_positions.pop(symbol, None)
        if not pos:
            return

        if pos.side == "LONG":
            change = (price - pos.entry_price) / pos.entry_price
        else:
            change = (pos.entry_price - price) / pos.entry_price

        pos.pnl = pos.margin * pos.leverage * change
        pos.pnl_percent = change * 100
        pos.exit_price = price
        pos.exit_binance_price = exit_binance_price
        pos.close_time = time.time()
        pos.entry_fee = 0.0
        pos.exit_fee = 0.0
        pos.total_fee = 0.0
        pos.reason = reason

        self.balance += pos.pnl
        self.margin_used -= pos.margin
        self.total_trades += 1
        if pos.pnl > 0:
            self.wins += 1
        else:
            self.losses += 1

        self.trade_history.append(pos)
        if self.persist_db:
            try:
                import db
                save_func = getattr(db, self.db_save_func)
                save_func(
                    symbol=pos.symbol,
                    side=pos.side,
                    entry_price=pos.entry_price,
                    exit_price=pos.exit_price,
                    volume=pos.volume,
                    margin=pos.margin,
                    leverage=pos.leverage,
                    pnl=pos.pnl,
                    pnl_percent=pos.pnl_percent,
                    reason=pos.reason,
                    opened_at=pos.open_time,
                    closed_at=pos.close_time,
                    entry_binance_price=pos.entry_binance_price,
                    exit_binance_price=pos.exit_binance_price,
                    entry_fee=pos.entry_fee,
                    exit_fee=pos.exit_fee,
                    **self.db_extra,
                )
            except Exception as e:
                logger.exception("[PAPER][DB] save failed: %s", e)
        self.save()

    async def close_position_async(
        self,
        symbol: str,
        price: float,
        reason: str = "convergence",
        *,
        exit_binance_price: Optional[float] = None,
    ):
        await asyncio.to_thread(
            self.close_position,
            symbol,
            price,
            reason,
            exit_binance_price=exit_binance_price,
        )

    def update_prices(self, prices: dict[str, float]):
        unrealized = 0.0
        for sym, pos in self.open_positions.items():
            cur = prices.get(sym)
            if not cur:
                continue
            if pos.side == "LONG":
                change = (cur - pos.entry_price) / pos.entry_price
            else:
                change = (pos.entry_price - cur) / pos.entry_price
            unrealized += pos.margin * pos.leverage * change
        self.equity = self.balance + unrealized
        self._last_mexc_prices.update({sym: price for sym, price in prices.items() if price})

    def close_stale_positions(self, prices: dict[str, float]):
        now = time.time()
        for sym, pos in list(self.open_positions.items()):
            cur = prices.get(sym) or pos.entry_price
            age = now - pos.open_time
            if age >= STALE_TIMEOUT:
                self.close_position(sym, cur, f"stale {int(age)}s")

    def close_tp_sl(self, prices: dict[str, float]):
        now = time.time()
        for sym, pos in list(self.open_positions.items()):
            cur = prices.get(sym)
            age = now - pos.open_time
            if cur:
                if pos.side == "LONG":
                    change_pct = (cur - pos.entry_price) / pos.entry_price * 100
                else:
                    change_pct = (pos.entry_price - cur) / pos.entry_price * 100
                if change_pct <= STOP_LOSS_PCT:
                    self.close_position(sym, cur, f"stop-loss {change_pct:.1f}%")
                    continue
                if change_pct >= TAKE_PROFIT_PCT:
                    self.close_position(sym, cur, f"take-profit {change_pct:.1f}%")
                    continue
            if age >= MAX_HOLD_TIME:
                self.close_position(sym, cur or pos.entry_price, f"max-hold {int(age)}s")

    def get_unrealized_pnl(self, prices: dict[str, float]) -> float:
        total = 0.0
        for sym, pos in self.open_positions.items():
            cur = prices.get(sym)
            if not cur:
                continue
            if pos.side == "LONG":
                change = (cur - pos.entry_price) / pos.entry_price
            else:
                change = (pos.entry_price - cur) / pos.entry_price
            total += pos.margin * pos.leverage * change
        return total

    def save(self):
        data = {
            "balance": self.balance,
            "margin_used": self.margin_used,
            "total_trades": self.total_trades,
            "wins": self.wins,
            "losses": self.losses,
            "trades": [asdict(t) for t in self.trade_history[-1000:]],
        }
        with open(self.data_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, default=str)
        self._save_csv()

    def _save_csv(self):
        csv_file = Path(self.data_file).with_suffix(".csv")
        import csv
        with open(csv_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "symbol", "side", "entry_price", "exit_price",
                "entry_binance_price", "exit_binance_price",
                "entry_deviation_pct", "exit_deviation_pct",
                "pnl", "pnl_percent", "volume", "margin",
                "leverage", "reason", "hold_seconds",
                "entry_fee", "exit_fee", "total_fee",
                "open_time", "close_time",
            ])
            for t in self.trade_history:
                entry_deviation = (
                    (t.entry_binance_price - t.entry_price) / t.entry_price * 100
                    if t.entry_binance_price and t.entry_price else ""
                )
                exit_deviation = (
                    (t.exit_binance_price - t.exit_price) / t.exit_price * 100
                    if t.exit_binance_price and t.exit_price else ""
                )
                hold_seconds = (t.close_time - t.open_time) if t.open_time and t.close_time else ""
                writer.writerow([
                    t.symbol,
                    t.side,
                    t.entry_price,
                    t.exit_price or "",
                    t.entry_binance_price or "",
                    t.exit_binance_price or "",
                    entry_deviation,
                    exit_deviation,
                    round(t.pnl, 2) if t.pnl is not None else "",
                    round(t.pnl_percent, 4) if t.pnl_percent is not None else "",
                    t.volume,
                    t.margin,
                    t.leverage,
                    t.reason,
                    hold_seconds,
                    0.0,
                    0.0,
                    0.0,
                    datetime.fromtimestamp(t.open_time).strftime("%Y-%m-%d %H:%M:%S") if t.open_time else "",
                    datetime.fromtimestamp(t.close_time).strftime("%Y-%m-%d %H:%M:%S") if t.close_time else "",
                ])

    def load(self):
        if not os.path.exists(self.data_file):
            return
        try:
            with open(self.data_file, encoding="utf-8") as f:
                data = json.load(f)
            self.balance = data.get("balance", INITIAL_BALANCE)
            self.margin_used = data.get("margin_used", 0.0)
            self.total_trades = data.get("total_trades", 0)
            self.wins = data.get("wins", 0)
            self.losses = data.get("losses", 0)
            for t in data.get("trades", []):
                self.trade_history.append(PaperPosition(**t))
        except Exception:
            pass
