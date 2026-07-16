#!/usr/bin/env python3
"""Backtest the fixed 0.12% GRAM MEXC-only spread strategy."""

from __future__ import annotations

import argparse
import csv
import json
import statistics
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class Rules:
    entry_pct: float
    exit_pct: float
    stop_pct: float
    max_bars: int


@dataclass
class Result:
    side: str
    entry_time: int
    exit_time: int
    entry_spread_pct: float
    exit_spread_pct: float
    entry_price: float
    exit_price: float
    pnl_pct: float
    bars: int
    reason: str


LONG = Rules(entry_pct=-0.12, exit_pct=-0.04, stop_pct=0.30, max_bars=6)
SHORT = Rules(entry_pct=0.12, exit_pct=0.02, stop_pct=0.10, max_bars=48)


def load_rows(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as handle:
        return [{"timestamp": int(row["timestamp"]), "spread_pct": float(row["spread_pct"]),
                 "mexc_close": float(row["mexc_close"])} for row in csv.DictReader(handle)]


def backtest(rows: list[dict], side: str, rules: Rules) -> list[Result]:
    results: list[Result] = []
    entry = None
    entry_index = 0
    for index, row in enumerate(rows):
        spread = row["spread_pct"]
        if entry is None:
            triggered = spread <= rules.entry_pct if side == "LONG" else spread >= rules.entry_pct
            if triggered:
                entry, entry_index = row, index
            continue
        pnl = ((row["mexc_close"] / entry["mexc_close"] - 1) * 100 if side == "LONG"
               else (entry["mexc_close"] - row["mexc_close"]) / entry["mexc_close"] * 100)
        converged = spread >= rules.exit_pct if side == "LONG" else spread <= rules.exit_pct
        reason = "convergence" if converged else None
        if pnl <= -rules.stop_pct:
            reason = "stop"
        elif index - entry_index >= rules.max_bars:
            reason = "timeout"
        if reason:
            results.append(Result(side, entry["timestamp"], row["timestamp"], entry["spread_pct"],
                                  spread, entry["mexc_close"], row["mexc_close"], pnl,
                                  index - entry_index, reason))
            entry = None
    return results


def backtest_combined(rows: list[dict]) -> list[Result]:
    """Allow only one GRAM position at a time, as the live strategy does."""
    results: list[Result] = []
    entry = None
    entry_index = 0
    side = ""
    rules = LONG
    for index, row in enumerate(rows):
        spread = row["spread_pct"]
        if entry is None:
            if spread <= LONG.entry_pct:
                side, rules = "LONG", LONG
            elif spread >= SHORT.entry_pct:
                side, rules = "SHORT", SHORT
            else:
                continue
            entry, entry_index = row, index
            continue
        pnl = ((row["mexc_close"] / entry["mexc_close"] - 1) * 100 if side == "LONG"
               else (entry["mexc_close"] - row["mexc_close"]) / entry["mexc_close"] * 100)
        converged = spread >= rules.exit_pct if side == "LONG" else spread <= rules.exit_pct
        reason = "convergence" if converged else None
        if pnl <= -rules.stop_pct:
            reason = "stop"
        elif index - entry_index >= rules.max_bars:
            reason = "timeout"
        if reason:
            results.append(Result(side, entry["timestamp"], row["timestamp"], entry["spread_pct"],
                                  spread, entry["mexc_close"], row["mexc_close"], pnl,
                                  index - entry_index, reason))
            entry = None
    return results


def summary(items: list[Result]) -> dict:
    pnl = [item.pnl_pct for item in items]
    return {"trades": len(items), "total_pnl_pct": sum(pnl),
            "average_pnl_pct": statistics.fmean(pnl) if pnl else 0,
            "median_pnl_pct": statistics.median(pnl) if pnl else 0,
            "win_rate_pct": 100 * sum(value > 0 for value in pnl) / len(pnl) if pnl else 0,
            "worst_trade_pct": min(pnl, default=0),
            "average_bars": statistics.fmean(item.bars for item in items) if items else 0}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=Path(__file__).parent / "output" / "gram_spread.csv")
    parser.add_argument("--output", type=Path, default=Path(__file__).parent / "output" / "strategy_012_report.json")
    args = parser.parse_args()
    rows = load_rows(args.input)
    split = int(len(rows) * 0.70)
    report = {"assumptions": {"mexc_only": True, "fees_pct": 0, "candle_interval": "5m"},
              "rules": {"long": asdict(LONG), "short": asdict(SHORT)}, "train_ratio": 0.70}
    for name, sample in (("train", rows[:split]), ("out_of_sample", rows[split:]), ("all", rows)):
        long_results = backtest(sample, "LONG", LONG)
        short_results = backtest(sample, "SHORT", SHORT)
        report[name] = {"long": summary(long_results), "short": summary(short_results),
                        "combined_one_position": summary(backtest_combined(sample))}
    args.output.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
