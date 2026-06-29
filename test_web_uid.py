"""
Manual MEXC WEB_TOKEN order-flow check.

This script is intentionally gated. It will not place an order unless
--place-order is provided. WEB_TOKEN is loaded from .env by api.mexc.
"""

import argparse
import time

from api.mexc import (
    WEB_TOKEN,
    get_open_positions,
    set_leverage,
    submit_order,
    close_position,
)


def find_position_id(symbol: str, position_type: int):
    positions = get_open_positions(symbol)
    if not positions.get("success"):
        return None
    for item in positions.get("data", []):
        if item.get("symbol") != symbol:
            continue
        if item.get("positionType") != position_type:
            continue
        if float(item.get("holdVol", 0)) > 0:
            return item.get("positionId")
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--place-order", action="store_true")
    parser.add_argument("--symbol", default="ADA_USDT")
    parser.add_argument("--leverage", type=int, default=10)
    parser.add_argument("--vol", type=float, default=10)
    parser.add_argument("--hold-seconds", type=int, default=15)
    args = parser.parse_args()

    print(f"WEB_TOKEN configured={bool(WEB_TOKEN)}")
    print(f"symbol={args.symbol}, leverage={args.leverage}, vol={args.vol}")

    if not args.place_order:
        print("No order submitted. Pass --place-order to run the live order-flow check.")
        return

    print(f"Setting leverage {args.leverage}x for {args.symbol}")
    leverage_result = set_leverage(args.symbol, args.leverage, position_type=1)
    print(f"set_leverage: {leverage_result}")

    print(f"Opening LONG {args.symbol}")
    order_result = submit_order(
        args.symbol,
        side=1,
        vol=args.vol,
        price=0,
        order_type=5,
        leverage=args.leverage,
    )
    print(f"open_order: {order_result}")

    if not order_result.get("success"):
        print("Open order failed; stopping before close step.")
        return

    print(f"Waiting {args.hold_seconds} seconds before close")
    time.sleep(args.hold_seconds)

    position_id = find_position_id(args.symbol, position_type=1)
    print(f"Closing LONG {args.symbol}")
    close_result = close_position(
        args.symbol,
        side=4,
        vol=args.vol,
        price=0,
        position_id=position_id,
        order_type=5,
    )
    print(f"close_order: {close_result}")


if __name__ == "__main__":
    main()
