"""
Safe smoke check for the MEXC futures WEB_TOKEN integration.

By default this script does not change leverage and does not submit orders.
Use --live-leverage only when you intentionally want to call the leverage
endpoint on the configured account.
"""

import argparse
import json

from api.mexc import (
    MEXC_DEMO,
    WEB_TOKEN,
    MexcAuthError,
    get_account_asset,
    get_all_tickers,
    get_contract_info,
    get_depth,
    get_open_positions,
    get_ticker,
    get_zero_fee_symbols,
    set_leverage,
)

SYMBOL = "BTC_USDT"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--live-leverage", action="store_true")
    parser.add_argument("--symbol", default=SYMBOL)
    parser.add_argument("--leverage", type=int, default=50)
    args = parser.parse_args()

    print(f"MEXC_DEMO={MEXC_DEMO}")
    print(f"WEB_TOKEN configured={bool(WEB_TOKEN)}")
    print()

    ticker = get_ticker(args.symbol)
    print(f"[ticker] {args.symbol} price: {ticker.get('data', {}).get('lastPrice', '?')}")

    all_tickers = get_all_tickers()
    base_coin = args.symbol.replace("_USDT", "")
    print(f"[all_tickers] {len(all_tickers)} coins, {base_coin}={all_tickers.get(base_coin, '?')}")

    contract = get_contract_info(args.symbol)
    data = contract.get("data", {})
    if isinstance(data, list):
        data = data[0] if data else {}
    print(f"[contract] maxLeverage={data.get('maxLeverage', '?')}")

    depth = get_depth(args.symbol)
    depth_data = depth.get("data", depth)
    print(f"[depth] asks={len(depth_data.get('asks', []))}, bids={len(depth_data.get('bids', []))}")

    try:
        account = get_account_asset("USDT")
        print(f"[account] equity={account.get('data', {}).get('equity', '?')}")

        positions = get_open_positions(args.symbol)
        print(f"[positions] count={len(positions.get('data', []))}")
    except MexcAuthError as exc:
        print(f"[private] skipped: {exc}")
        return

    if args.live_leverage:
        result = set_leverage(args.symbol, args.leverage)
        print(f"[set_leverage] {json.dumps(result)}")
    else:
        print("[set_leverage] skipped; pass --live-leverage to run it")

    symbols = get_zero_fee_symbols()
    print(f"[zero_fee] {len(symbols)} symbols")
    print("\nSmoke check passed")


if __name__ == "__main__":
    main()
