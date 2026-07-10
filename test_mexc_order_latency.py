"""
MEXC WEB_TOKEN two-order latency test.

Scenario:
1. Place BTC_USDT SHORT limit at 66000 and cancel it.
2. Wait a controlled pause.
3. Place BTC_USDT SHORT limit at 65000 and cancel it.

The test uses the project's WEB_TOKEN flow from api.mexc.

Run only when you intentionally want to send real orders:

    python test_mexc_order_latency.py --yes
"""

import argparse
import asyncio
import time

from api.mexc import (
    WEB_TOKEN,
    close_async_client,
    get_async_session_debug,
    get_contract_size_async,
    get_private_header_debug,
    _private_post_async,
)
from utils import json_compat as json


SYMBOL = "BTC_USDT"
PRICES = [66000.0, 65000.0]
SHORT_OPEN_SIDE = 3
LIMIT_ORDER_TYPE = 1
CROSS_MARGIN_OPEN_TYPE = 2
POSITION_MODE_HEDGE = 2


def ms(start_ns: int | None, end_ns: int | None) -> float:
    if start_ns is None or end_ns is None:
        return 0
    return round((end_ns - start_ns) / 1_000_000, 3)


def plain_number(value: float) -> int | float:
    return int(value) if float(value).is_integer() else value


def price_text(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else str(value)


async def submit_browser_like_limit_order(price: float, vol: float, leverage: int) -> dict:
    payload = {
        "symbol": SYMBOL,
        "side": SHORT_OPEN_SIDE,
        "openType": CROSS_MARGIN_OPEN_TYPE,
        "type": str(LIMIT_ORDER_TYPE),
        "vol": plain_number(vol),
        "positionMode": POSITION_MODE_HEDGE,
        "marketCeiling": False,
        "leverage": leverage,
        "price": price_text(price),
        "priceProtect": "0",
    }
    return await _private_post_async("/private/order/submit", payload)


async def cancel_order(order_id: int | str) -> dict:
    return await _private_post_async("/private/order/cancel", [int(order_id)])


async def main() -> int:
    parser = argparse.ArgumentParser(description="MEXC two-price submit/cancel latency test.")
    parser.add_argument("--yes", action="store_true", help="Send real MEXC orders.")
    parser.add_argument("--vol", type=float, default=None, help="Contract volume. Defaults to BTC_USDT minVol.")
    parser.add_argument("--pause-ms", type=int, default=3000, help="Pause between first cancel and second submit.")
    parser.add_argument("--leverage", type=int, default=50)
    args = parser.parse_args()

    if not args.yes:
        print("Add --yes to send real MEXC orders.")
        return 2
    if not WEB_TOKEN:
        print("WEB_TOKEN is not configured in .env")
        return 2

    contract = await get_contract_size_async(SYMBOL)
    vol = args.vol if args.vol is not None else float(contract.get("minVol", 1))
    initial_session = await get_async_session_debug()

    total_start = time.perf_counter_ns()
    runs = []
    ok = True

    for index, price in enumerate(PRICES, start=1):
        pause_start = None
        pause_end = None
        if index > 1:
            pause_start = time.perf_counter_ns()
            await asyncio.sleep(args.pause_ms / 1000)
            pause_end = time.perf_counter_ns()

        session_before = await get_async_session_debug()
        cycle_start = time.perf_counter_ns()

        submit_start = time.perf_counter_ns()
        submit_response = await submit_browser_like_limit_order(price, vol, args.leverage)
        submit_end = time.perf_counter_ns()
        submit_session = await get_async_session_debug()
        submit_headers = get_private_header_debug()

        order_id = submit_response.get("data")
        run = {
            "run": index,
            "price": price,
            "orderId": order_id,
            "session": {
                "before": session_before,
                "after_submit": submit_session,
            },
            "headers_debug": {
                "submit": submit_headers,
            },
            "latency_ms": {
                "pause_before_submit_requested": args.pause_ms if index > 1 else 0,
                "pause_before_submit_actual": ms(pause_start, pause_end),
                "submit_to_mexc": ms(submit_start, submit_end),
            },
            "submit_response": submit_response,
        }

        if not submit_response.get("success") or not order_id:
            ok = False
            runs.append(run)
            break

        cancel_start = time.perf_counter_ns()
        cancel_response = await cancel_order(order_id)
        cancel_end = time.perf_counter_ns()
        cancel_session = await get_async_session_debug()
        cancel_headers = get_private_header_debug()
        cycle_end = cancel_end

        run["latency_ms"]["cancel"] = ms(cancel_start, cancel_end)
        run["latency_ms"]["submit_and_cancel"] = ms(cycle_start, cycle_end)
        run["cancel_response"] = cancel_response
        run["session"]["after_cancel"] = cancel_session
        run["headers_debug"]["cancel"] = cancel_headers
        runs.append(run)

        if not cancel_response.get("success"):
            ok = False
            break

    total_end = time.perf_counter_ns()
    await close_async_client()

    result = {
        "symbol": SYMBOL,
        "side": "SHORT_LIMIT",
        "vol": vol,
        "prices": PRICES,
        "pause_ms": args.pause_ms,
        "initial_session": initial_session,
        "latency_ms": {
            "total_test": ms(total_start, total_end),
        },
        "runs": runs,
    }
    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
