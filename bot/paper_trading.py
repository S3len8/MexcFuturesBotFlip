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
LEVERAGE = 50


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
    contract_size: float = 1.0
    taker_fee_rate: float = 0.0
    maker_fee_rate: float = 0.0
    initial_spread: Optional[float] = None
    target_exit_spread: Optional[float] = None
    take_profit_price: Optional[float] = None
    liquidation_price: Optional[float] = None
    reason: str = ""


class PaperAccount:
    def __init__(
        self,
        data_file: str = DATA_FILE,
        persist_db: bool = True,
        db_save_func: str = "save_paper_trade",
        db_extra: dict | None = None,
    ):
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

    @staticmethod
    def _gross_pnl(pos: PaperPosition, price: float) -> float:
        price_delta = (
            price - pos.entry_price
            if pos.side == "LONG"
            else pos.entry_price - price
        )
        return pos.volume * pos.contract_size * price_delta

    @staticmethod
    def _fee(notional: float, fee_rate: float) -> float:
        return max(0.0, float(notional)) * max(0.0, float(fee_rate))

    @staticmethod
    def _liquidation_price(
        side: str,
        entry_price: float,
        volume: float,
        contract_size: float,
        margin: float,
        maintenance_margin_rate: float = 0.005,
    ) -> Optional[float]:
        quantity = volume * contract_size
        notional = quantity * entry_price
        if quantity <= 0 or notional <= 0:
            return None
        loss_capacity = max(0.0, margin - notional * maintenance_margin_rate)
        distance = loss_capacity / quantity
        if side == "LONG":
            return max(0.0, entry_price - distance)
        return entry_price + distance

    def _open_position(
        self,
        symbol: str,
        side: str,
        price: float,
        *,
        leverage: Optional[int] = None,
        entry_binance_price: Optional[float] = None,
        margin: Optional[float] = None,
        volume: Optional[float] = None,
        contract_size: Optional[float] = None,
        taker_fee_rate: Optional[float] = None,
        maker_fee_rate: Optional[float] = None,
        initial_spread: Optional[float] = None,
        target_exit_spread: Optional[float] = None,
        take_profit_price: Optional[float] = None,
    ) -> bool:
        if price <= 0 or symbol in self.open_positions:
            return False

        contract = None
        if volume is None or contract_size is None or taker_fee_rate is None:
            from api.mexc import get_contract_size

            contract = get_contract_size(f"{symbol}_USDT")
        lev = max(1, int(leverage or LEVERAGE))
        desired_margin = self._margin_for_trade() if margin is None else float(margin)
        cs = float(
            contract_size
            if contract_size is not None
            else (contract or {}).get("contractSize", 1.0)
        )
        vol = (
            float(volume)
            if volume is not None
            else float(calc_volume(f"{symbol}_USDT", desired_margin * lev, price))
        )
        if cs <= 0 or vol <= 0:
            return False

        entry_notional = vol * cs * price
        actual_margin = entry_notional / lev
        taker_rate = float(
            taker_fee_rate
            if taker_fee_rate is not None
            else (contract or {}).get("takerFeeRate", 0.0006)
        )
        maker_rate = float(
            maker_fee_rate
            if maker_fee_rate is not None
            else (contract or {}).get("makerFeeRate", 0.0002)
        )
        entry_fee = self._fee(entry_notional, taker_rate)
        if self.available_margin < actual_margin + entry_fee:
            return False

        pos = PaperPosition(
            symbol=symbol,
            side=side,
            entry_price=price,
            margin=actual_margin,
            leverage=lev,
            volume=vol,
            open_time=time.time(),
            entry_binance_price=entry_binance_price,
            entry_fee=entry_fee,
            total_fee=entry_fee,
            contract_size=cs,
            taker_fee_rate=taker_rate,
            maker_fee_rate=maker_rate,
            initial_spread=initial_spread,
            target_exit_spread=target_exit_spread,
            take_profit_price=take_profit_price,
            liquidation_price=self._liquidation_price(
                side, price, vol, cs, actual_margin
            ),
        )
        self.open_positions[symbol] = pos
        self.margin_used += actual_margin
        self.balance -= entry_fee
        self.equity = self.balance
        self.save()
        return True

    def open_long(
        self,
        symbol: str,
        price: float,
        *,
        leverage: Optional[int] = None,
        entry_binance_price: Optional[float] = None,
        margin: Optional[float] = None,
        volume: Optional[float] = None,
        contract_size: Optional[float] = None,
        taker_fee_rate: Optional[float] = None,
        maker_fee_rate: Optional[float] = None,
        initial_spread: Optional[float] = None,
        target_exit_spread: Optional[float] = None,
        take_profit_price: Optional[float] = None,
    ) -> bool:
        return self._open_position(
            symbol,
            "LONG",
            price,
            leverage=leverage,
            entry_binance_price=entry_binance_price,
            margin=margin,
            volume=volume,
            contract_size=contract_size,
            taker_fee_rate=taker_fee_rate,
            maker_fee_rate=maker_fee_rate,
            initial_spread=initial_spread,
            target_exit_spread=target_exit_spread,
            take_profit_price=take_profit_price,
        )

    def open_short(
        self,
        symbol: str,
        price: float,
        *,
        leverage: Optional[int] = None,
        entry_binance_price: Optional[float] = None,
        margin: Optional[float] = None,
        volume: Optional[float] = None,
        contract_size: Optional[float] = None,
        taker_fee_rate: Optional[float] = None,
        maker_fee_rate: Optional[float] = None,
        initial_spread: Optional[float] = None,
        target_exit_spread: Optional[float] = None,
        take_profit_price: Optional[float] = None,
    ) -> bool:
        return self._open_position(
            symbol,
            "SHORT",
            price,
            leverage=leverage,
            entry_binance_price=entry_binance_price,
            margin=margin,
            volume=volume,
            contract_size=contract_size,
            taker_fee_rate=taker_fee_rate,
            maker_fee_rate=maker_fee_rate,
            initial_spread=initial_spread,
            target_exit_spread=target_exit_spread,
            take_profit_price=take_profit_price,
        )

    def close_position(
        self,
        symbol: str,
        price: float,
        reason: str = "convergence",
        *,
        exit_binance_price: Optional[float] = None,
        fee_rate: Optional[float] = None,
    ):
        pos = self.open_positions.get(symbol)
        if not pos or price <= 0:
            return False

        self.open_positions.pop(symbol, None)
        gross_pnl = self._gross_pnl(pos, price)
        exit_rate = pos.taker_fee_rate if fee_rate is None else float(fee_rate)
        exit_notional = pos.volume * pos.contract_size * price
        pos.exit_fee = self._fee(exit_notional, exit_rate)
        pos.total_fee = pos.entry_fee + pos.exit_fee
        pos.pnl = gross_pnl - pos.entry_fee - pos.exit_fee
        entry_notional = pos.volume * pos.contract_size * pos.entry_price
        pos.pnl_percent = (pos.pnl / entry_notional * 100) if entry_notional else 0.0
        pos.exit_price = price
        pos.exit_binance_price = exit_binance_price
        pos.close_time = time.time()
        pos.reason = reason

        # The entry fee was already debited when the position was opened.
        self.balance += gross_pnl - pos.exit_fee
        self.margin_used = max(0.0, self.margin_used - pos.margin)
        self.equity = self.balance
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
        return True

    async def close_position_async(
        self,
        symbol: str,
        price: float,
        reason: str = "convergence",
        *,
        exit_binance_price: Optional[float] = None,
        fee_rate: Optional[float] = None,
    ):
        await asyncio.to_thread(
            self.close_position,
            symbol,
            price,
            reason,
            exit_binance_price=exit_binance_price,
            fee_rate=fee_rate,
        )

    def update_prices(self, prices: dict[str, float]):
        unrealized = 0.0
        for sym, pos in self.open_positions.items():
            cur = prices.get(sym) or self._last_mexc_prices.get(sym)
            if not cur:
                continue
            gross_pnl = self._gross_pnl(pos, cur)
            estimated_exit_fee = self._fee(
                pos.volume * pos.contract_size * cur, pos.taker_fee_rate
            )
            unrealized += gross_pnl - estimated_exit_fee
        self.equity = self.balance + unrealized
        self._last_mexc_prices.update(
            {sym: price for sym, price in prices.items() if price}
        )

    def save(self):
        data = {
            "balance": self.balance,
            "margin_used": self.margin_used,
            "total_trades": self.total_trades,
            "wins": self.wins,
            "losses": self.losses,
            "open_positions": [asdict(t) for t in self.open_positions.values()],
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
            writer.writerow(
                [
                    "symbol",
                    "side",
                    "entry_price",
                    "exit_price",
                    "entry_binance_price",
                    "exit_binance_price",
                    "entry_deviation_pct",
                    "exit_deviation_pct",
                    "pnl",
                    "pnl_percent",
                    "volume",
                    "margin",
                    "leverage",
                    "reason",
                    "hold_seconds",
                    "entry_fee",
                    "exit_fee",
                    "total_fee",
                    "open_time",
                    "close_time",
                ]
            )
            for t in self.trade_history:
                entry_deviation = (
                    (t.entry_binance_price - t.entry_price) / t.entry_price * 100
                    if t.entry_binance_price and t.entry_price
                    else ""
                )
                exit_deviation = (
                    (t.exit_binance_price - t.exit_price) / t.exit_price * 100
                    if t.exit_binance_price and t.exit_price
                    else ""
                )
                hold_seconds = (
                    (t.close_time - t.open_time) if t.open_time and t.close_time else ""
                )
                writer.writerow(
                    [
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
                        t.entry_fee,
                        t.exit_fee,
                        t.total_fee,
                        datetime.fromtimestamp(t.open_time).strftime(
                            "%Y-%m-%d %H:%M:%S"
                        )
                        if t.open_time
                        else "",
                        datetime.fromtimestamp(t.close_time).strftime(
                            "%Y-%m-%d %H:%M:%S"
                        )
                        if t.close_time
                        else "",
                    ]
                )

    def load(self):
        if not os.path.exists(self.data_file):
            return
        try:
            with open(self.data_file, encoding="utf-8") as f:
                data = json.load(f)
            self.balance = data.get("balance", INITIAL_BALANCE)
            self.total_trades = data.get("total_trades", 0)
            self.wins = data.get("wins", 0)
            self.losses = data.get("losses", 0)
            for item in data.get("open_positions", []):
                pos = PaperPosition(**item)
                self.open_positions[pos.symbol] = pos
            self.margin_used = sum(pos.margin for pos in self.open_positions.values())
            for t in data.get("trades", []):
                self.trade_history.append(PaperPosition(**t))
            self.equity = self.balance
        except Exception:
            logger.exception("[PAPER] failed to load %s", self.data_file)
