import time
import json
import os
from pathlib import Path
from datetime import datetime
from dataclasses import dataclass, asdict
from typing import Optional

DATA_FILE = str(Path(__file__).parent.parent / "paper_trades.json")

INITIAL_BALANCE = 20.0
MARGIN_PER_TRADE = 5.0
LEVERAGE = 50
STALE_TIMEOUT = 180      # close if position held > 180s without convergence
MAX_HOLD_TIME = 180      # approx. historical p90 hold time from MEXC exports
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
    close_time: Optional[float] = None
    exit_price: Optional[float] = None
    pnl: Optional[float] = None
    pnl_percent: Optional[float] = None
    reason: str = ""


class PaperAccount:
    def __init__(self):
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

    def _margin_for_trade(self) -> float:
        bal = self.balance
        if bal <= 20:
            return bal * 0.25
        elif bal >= 50:
            return bal * 0.20
        else:
            return 5 + (bal - 20) * 5 / 30

    def open_long(self, symbol: str, price: float) -> bool:
        margin = self._margin_for_trade()
        if self.available_margin < margin:
            return False
        if symbol in self.open_positions:
            return False
        vol = (margin * LEVERAGE) / price
        pos = PaperPosition(
            symbol=symbol,
            side="LONG",
            entry_price=price,
            margin=margin,
            leverage=LEVERAGE,
            volume=vol,
            open_time=time.time(),
        )
        self.open_positions[symbol] = pos
        self.margin_used += margin
        return True

    def open_short(self, symbol: str, price: float) -> bool:
        margin = self._margin_for_trade()
        if self.available_margin < margin:
            return False
        if symbol in self.open_positions:
            return False
        vol = (margin * LEVERAGE) / price
        pos = PaperPosition(
            symbol=symbol,
            side="SHORT",
            entry_price=price,
            margin=margin,
            leverage=LEVERAGE,
            volume=vol,
            open_time=time.time(),
        )
        self.open_positions[symbol] = pos
        self.margin_used += margin
        return True

    def close_position(self, symbol: str, price: float, reason: str = "convergence"):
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
        pos.close_time = time.time()
        pos.reason = reason

        self.balance += pos.pnl
        self.margin_used -= pos.margin
        self.total_trades += 1
        if pos.pnl > 0:
            self.wins += 1
        else:
            self.losses += 1

        self.trade_history.append(pos)
        self.save()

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
        self._last_mexc_prices = dict(prices)

    def close_stale_positions(self, prices: dict[str, float]):
        now = time.time()
        for sym, pos in list(self.open_positions.items()):
            cur = prices.get(sym) or pos.entry_price
            age = now - pos.open_time
            if age > STALE_TIMEOUT:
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
            if age > MAX_HOLD_TIME:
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
        with open(DATA_FILE, "w") as f:
            json.dump(data, f, indent=2, default=str)
        self._save_csv()

    def _save_csv(self):
        csv_file = Path(DATA_FILE).parent / "paper_trades.csv"
        import csv
        with open(csv_file, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "symbol", "side", "entry_price", "exit_price",
                "pnl", "pnl_percent", "volume", "margin",
                "leverage", "reason", "open_time", "close_time",
            ])
            for t in self.trade_history:
                writer.writerow([
                    t.symbol,
                    t.side,
                    t.entry_price,
                    t.exit_price or "",
                    round(t.pnl, 2) if t.pnl else "",
                    round(t.pnl_percent, 2) if t.pnl_percent else "",
                    t.volume,
                    t.margin,
                    t.leverage,
                    t.reason,
                    datetime.fromtimestamp(t.open_time).strftime("%Y-%m-%d %H:%M:%S") if t.open_time else "",
                    datetime.fromtimestamp(t.close_time).strftime("%Y-%m-%d %H:%M:%S") if t.close_time else "",
                ])

    def load(self):
        if not os.path.exists(DATA_FILE):
            return
        try:
            with open(DATA_FILE) as f:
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
