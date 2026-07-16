#!/usr/bin/env python3
"""Download GRAM perpetual candles and research a Binance/MEXC spread."""

from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


BINANCE_URL = "https://fapi.binance.com/fapi/v1/klines"
MEXC_URL = "https://contract.mexc.com/api/v1/contract/kline/{symbol}"
INTERVALS = {
    "1m": (60, "Min1"), "5m": (300, "Min5"), "15m": (900, "Min15"),
    "30m": (1800, "Min30"), "1h": (3600, "Min60"), "4h": (14400, "Hour4"),
    "1d": (86400, "Day1"),
}


def request_json(url: str, params: dict, retries: int = 4):
    query = urllib.parse.urlencode(params)
    request = urllib.request.Request(f"{url}?{query}", headers={"User-Agent": "GRAM-spread-research/1.0"})
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.loads(response.read().decode("utf-8"))
        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(1.5 * (attempt + 1))


def parse_utc(value: str) -> int:
    value = value.strip()
    if value.isdigit():
        return int(value)
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp())


def download_binance(symbol: str, interval: str, start: int, end: int) -> dict[int, dict]:
    rows: dict[int, dict] = {}
    cursor = start * 1000
    while cursor <= end * 1000:
        data = request_json(BINANCE_URL, {
            "symbol": symbol, "interval": interval, "startTime": cursor,
            "endTime": end * 1000, "limit": 1500,
        })
        if not data:
            break
        for item in data:
            ts = int(item[0]) // 1000
            rows[ts] = {"open": float(item[1]), "high": float(item[2]), "low": float(item[3]),
                        "close": float(item[4]), "volume": float(item[5])}
        next_cursor = int(data[-1][0]) + 1
        if next_cursor <= cursor:
            break
        cursor = next_cursor
        time.sleep(0.05)
    return rows


def download_mexc(symbol: str, mexc_interval: str, seconds: int, start: int, end: int) -> dict[int, dict]:
    rows: dict[int, dict] = {}
    cursor = start
    # The endpoint returns at most roughly 2,000 candles, so fetch bounded windows.
    window = seconds * 1900
    while cursor <= end:
        window_end = min(end, cursor + window)
        payload = request_json(MEXC_URL.format(symbol=symbol), {
            "interval": mexc_interval, "start": cursor, "end": window_end,
        })
        if not payload.get("success"):
            raise RuntimeError(f"MEXC API error: {payload}")
        data = payload.get("data") or {}
        for index, ts in enumerate(data.get("time", [])):
            rows[int(ts)] = {name: float(data[name][index]) for name in ("open", "high", "low", "close", "vol")}
            rows[int(ts)]["volume"] = rows[int(ts)].pop("vol")
        cursor = window_end + seconds
        time.sleep(0.05)
    return rows


def percentile(values: list[float], probability: float) -> float:
    ordered = sorted(values)
    position = (len(ordered) - 1) * probability
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    return ordered[lower] * (upper - position) + ordered[upper] * (position - lower)


def synchronize(binance: dict[int, dict], mexc: dict[int, dict]) -> list[dict]:
    output = []
    for ts in sorted(set(binance) & set(mexc)):
        b, m = binance[ts], mexc[ts]
        if b["close"] <= 0 or m["close"] <= 0:
            continue
        output.append({
            "timestamp": ts,
            "datetime_utc": datetime.fromtimestamp(ts, timezone.utc).isoformat(),
            "binance_close": b["close"], "mexc_close": m["close"],
            "spread_pct": (m["close"] / b["close"] - 1.0) * 100.0,
            "log_spread_pct": math.log(m["close"] / b["close"]) * 100.0,
            "binance_volume": b["volume"], "mexc_volume": m["volume"],
        })
    return output


@dataclass
class Trade:
    side: str
    entry_ts: int
    exit_ts: int
    entry_spread: float
    exit_spread: float
    net_pct: float
    bars: int


def backtest_mexc_only(rows: list[dict], entry_pct: float, exit_pct: float,
                       max_bars: int) -> list[Trade]:
    """Trade only MEXC; Binance is used solely to produce the spread signal."""
    trades: list[Trade] = []
    position = 0
    entry_i = 0
    entry_price = 0.0
    entry_spread = 0.0
    for i, row in enumerate(rows):
        spread = row["spread_pct"]
        if position == 0:
            if spread >= entry_pct:
                position = -1
            elif spread <= -entry_pct:
                position = 1
            else:
                continue
            entry_i, entry_price, entry_spread = i, row["mexc_close"], spread
            continue
        expired = i - entry_i >= max_bars
        reverted = ((position == -1 and spread <= exit_pct) or
                    (position == 1 and spread >= exit_pct))
        if reverted or expired:
            exit_price = row["mexc_close"]
            if position == 1:
                net = (exit_price / entry_price - 1.0) * 100.0
                side = "long_mexc"
            else:
                net = (entry_price - exit_price) / entry_price * 100.0
                side = "short_mexc"
            trades.append(Trade(side, rows[entry_i]["timestamp"], row["timestamp"],
                                entry_spread, spread, net, i - entry_i))
            position = 0
    return trades


def analyze_mexc_only(rows: list[dict], entry_pct: float, max_bars: int) -> dict:
    spreads = [row["spread_pct"] for row in rows]
    exit_pct = statistics.fmean(spreads)
    trades = backtest_mexc_only(rows, entry_pct, exit_pct, max_bars)
    profits = [trade.net_pct for trade in trades]
    longs = [trade for trade in trades if trade.side == "long_mexc"]
    shorts = [trade for trade in trades if trade.side == "short_mexc"]

    def side_stats(items: list[Trade]) -> dict:
        values = [item.net_pct for item in items]
        return {"trades": len(items),
                "win_rate_pct": 100 * sum(value > 0 for value in values) / len(values) if values else 0,
                "total_net_pct": sum(values),
                "avg_net_pct": statistics.fmean(values) if values else 0}

    return {
        "mode": "MEXC only; Binance is signal only",
        "candles": len(rows), "from_utc": rows[0]["datetime_utc"], "to_utc": rows[-1]["datetime_utc"],
        "entry_high_pct": entry_pct, "entry_low_pct": -entry_pct, "exit_pct": exit_pct,
        "fees_pct": 0.0, "trades": len(trades),
        "win_rate_pct": 100 * sum(value > 0 for value in profits) / len(profits) if profits else 0,
        "total_net_pct": sum(profits),
        "avg_net_pct": statistics.fmean(profits) if profits else 0,
        "median_net_pct": statistics.median(profits) if profits else 0,
        "avg_bars": statistics.fmean(trade.bars for trade in trades) if trades else 0,
        "long_mexc": side_stats(longs), "short_mexc": side_stats(shorts),
        "warning": "In-sample candle-close model; slippage, funding and execution latency are not included.",
    }


def backtest(values: list[float], timestamps: list[int], mean: float, std: float,
             entry_z: float, fee_per_leg_pct: float, max_bars: int) -> list[Trade]:
    trades: list[Trade] = []
    position = 0
    entry_i = 0
    entry = 0.0
    round_trip_cost = fee_per_leg_pct * 4  # two exchanges, entry and exit
    for i, value in enumerate(values):
        z = (value - mean) / std if std else 0.0
        if position == 0:
            if z >= entry_z:
                position, entry_i, entry = -1, i, value
            elif z <= -entry_z:
                position, entry_i, entry = 1, i, value
            continue
        expired = i - entry_i >= max_bars
        reverted = (position == -1 and value <= mean) or (position == 1 and value >= mean)
        if reverted or expired:
            gross = (entry - value) if position == -1 else (value - entry)
            trades.append(Trade("short_mexc" if position == -1 else "long_mexc",
                                timestamps[entry_i], timestamps[i], entry, value,
                                gross - round_trip_cost, i - entry_i))
            position = 0
    return trades


def analyze(rows: list[dict], fee: float, max_bars: int) -> dict:
    values = [row["log_spread_pct"] for row in rows]
    mean = statistics.fmean(values)
    std = statistics.stdev(values) if len(values) > 1 else 0.0
    candidates = []
    for entry_z in (0.75, 1.0, 1.25, 1.5, 1.75, 2.0, 2.5, 3.0):
        trades = backtest(values, [r["timestamp"] for r in rows], mean, std, entry_z, fee, max_bars)
        profits = [t.net_pct for t in trades]
        candidates.append({
            "entry_z": entry_z, "entry_high_pct": mean + entry_z * std,
            "entry_low_pct": mean - entry_z * std, "exit_pct": mean,
            "trades": len(trades), "win_rate_pct": 100 * sum(p > 0 for p in profits) / len(profits) if profits else 0,
            "total_net_pct": sum(profits), "avg_net_pct": statistics.fmean(profits) if profits else 0,
            "median_net_pct": statistics.median(profits) if profits else 0,
            "avg_bars": statistics.fmean(t.bars for t in trades) if trades else 0,
        })
    eligible = [item for item in candidates if item["trades"] >= 5]
    best = max(eligible, key=lambda x: x["total_net_pct"], default=None)
    return {
        "candles": len(rows), "from_utc": rows[0]["datetime_utc"], "to_utc": rows[-1]["datetime_utc"],
        "spread_definition": "100 * ln(MEXC close / Binance close)",
        "mean_pct": mean, "std_pct": std, "min_pct": min(values), "max_pct": max(values),
        "percentiles_pct": {str(p): percentile(values, p / 100) for p in (1, 5, 10, 25, 50, 75, 90, 95, 99)},
        "assumed_fee_per_leg_pct": fee, "round_trip_pair_fee_pct": fee * 4,
        "best_in_sample": best, "candidates": candidates,
        "warning": "In-sample exploratory result; validate out-of-sample before live trading.",
    }


def write_csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Research the GRAM perpetual spread between MEXC and Binance")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--start", help="UTC ISO date/time or Unix seconds; overrides --days")
    parser.add_argument("--end", help="UTC ISO date/time or Unix seconds; default: now")
    parser.add_argument("--interval", choices=INTERVALS, default="5m")
    parser.add_argument("--fee-per-leg", type=float, default=0.05, help="Fee in percent per order on one exchange")
    parser.add_argument("--max-hold-bars", type=int, default=288)
    parser.add_argument("--mexc-only", action="store_true", help="Trade only MEXC and use Binance only as a signal")
    parser.add_argument("--entry-pct", type=float, default=0.12, help="Absolute spread entry threshold for --mexc-only")
    parser.add_argument("--output", type=Path, default=Path(__file__).parent / "output")
    args = parser.parse_args()
    end = parse_utc(args.end) if args.end else int(time.time())
    start = parse_utc(args.start) if args.start else end - args.days * 86400
    if start >= end:
        parser.error("start must be earlier than end")
    seconds, mexc_interval = INTERVALS[args.interval]
    args.output.mkdir(parents=True, exist_ok=True)
    print(f"Downloading {args.interval} candles from {datetime.fromtimestamp(start, timezone.utc).isoformat()}...")
    binance = download_binance("GRAMUSDT", args.interval, start, end)
    mexc = download_mexc("GRAM_USDT", mexc_interval, seconds, start, end)
    rows = synchronize(binance, mexc)
    if len(rows) < 30:
        raise RuntimeError(f"Only {len(rows)} synchronized candles found; choose another period/interval")
    report = (analyze_mexc_only(rows, args.entry_pct, args.max_hold_bars)
              if args.mexc_only else analyze(rows, args.fee_per_leg, args.max_hold_bars))
    write_csv(args.output / "gram_spread.csv", rows)
    (args.output / "report.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"Saved {len(rows)} candles to {args.output.resolve()}")


if __name__ == "__main__":
    main()
