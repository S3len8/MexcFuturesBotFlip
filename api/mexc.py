import json
import http.client
import hashlib
import os
import time
from pathlib import Path
from urllib.parse import urlencode

from dotenv import load_dotenv

load_dotenv(Path(__file__).parent.parent / ".env")

WEB_TOKEN = (
    os.getenv("WEB_TOKEN")
    or os.getenv("MEXC_WEB_TOKEN")
    or os.getenv("MEXC_AUTH_TOKEN")
    or ""
).strip()

# Kept for compatibility with existing imports in the dashboard.
MEXC_AUTH_TOKEN = WEB_TOKEN
MEXC_DEMO = os.getenv("MEXC_DEMO", "false").lower() == "true"

_PUBLIC_HOST = "contract.mexc.com"
_PRIVATE_HOST = "contract.mexc.com"
_contract_sizes: dict[str, dict] = {}

_BASE_HEADERS = {
    "accept": "*/*",
    "content-type": "application/json",
    "origin": "https://www.mexc.com",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}


class MexcAuthError(RuntimeError):
    pass


def _json_response(resp, raw: str):
    if resp.status == 401:
        raise MexcAuthError("WEB_TOKEN expired or invalid. Update WEB_TOKEN in .env")
    if resp.status != 200:
        raise RuntimeError(f"HTTP {resp.status}: {raw[:300]}")
    return json.loads(raw) if raw else {}


def _request(host: str, method: str, path: str, params: dict | None = None,
             data: dict | None = None, headers: dict | None = None,
             timeout: int = 10):
    qs = f"?{urlencode(params)}" if params else ""
    body = None if data is None else json.dumps(data, separators=(",", ":"))
    req_headers = dict(_BASE_HEADERS)
    if headers:
        req_headers.update(headers)
    if body is not None:
        req_headers["content-length"] = str(len(body.encode()))

    conn = http.client.HTTPSConnection(host, timeout=timeout)
    try:
        conn.request(method, f"/api/v1{path}{qs}", body=body, headers=req_headers)
        resp = conn.getresponse()
        raw = resp.read().decode()
        return _json_response(resp, raw)
    finally:
        conn.close()


def _public_get(path: str, params: dict | None = None, timeout: int = 10):
    return _request(_PUBLIC_HOST, "GET", path, params=params, timeout=timeout)


def _private_headers() -> dict:
    if not WEB_TOKEN:
        raise MexcAuthError("WEB_TOKEN is not configured. Add WEB_TOKEN to .env")
    return {"Authorization": WEB_TOKEN}


def _private_post_headers(data: dict | list) -> dict:
    headers = _private_headers()
    nonce = str(int(time.time() * 1000))
    body = json.dumps(data, separators=(",", ":"))
    key = hashlib.md5(f"{WEB_TOKEN}{nonce}".encode()).hexdigest()[7:]
    headers["x-mxc-nonce"] = nonce
    headers["x-mxc-sign"] = hashlib.md5(f"{nonce}{body}{key}".encode()).hexdigest()
    return headers


def _private_get(path: str, params: dict | None = None, timeout: int = 10):
    return _request(
        _PRIVATE_HOST,
        "GET",
        path,
        params=params,
        headers=_private_headers(),
        timeout=timeout,
    )


def _private_post(path: str, data: dict | None = None, timeout: int = 10):
    payload = data or {}
    return _request(
        _PRIVATE_HOST,
        "POST",
        path,
        data=payload,
        headers=_private_post_headers(payload),
        timeout=timeout,
    )


def is_auth_configured() -> bool:
    return bool(WEB_TOKEN)


def has_api_keys() -> bool:
    return False


def get_ticker(symbol: str):
    return _public_get("/contract/ticker", {"symbol": symbol})


def get_all_tickers() -> dict[str, float]:
    raw = _public_get("/contract/ticker")
    result = {}
    items = raw.get("data")
    if isinstance(items, dict):
        items = [items]
    if isinstance(items, list):
        for item in items:
            sym = item.get("symbol", "").replace("_USDT", "")
            if not sym:
                continue
            try:
                result[sym] = float(item["lastPrice"])
            except (KeyError, TypeError, ValueError):
                continue
    return result


def get_contract_info(symbol: str | None = None):
    params = {"symbol": symbol} if symbol else {}
    return _public_get("/contract/detail", params)


def get_account_asset(currency: str = "USDT"):
    return _private_get(f"/private/account/asset/{currency}")


def get_open_positions(symbol: str | None = None):
    params = {"symbol": symbol} if symbol else {}
    return _private_get("/private/position/open_positions", params)


def get_historical_positions(symbol: str | None = None,
                             start_time: int | None = None,
                             end_time: int | None = None,
                             page_num: int = 1,
                             page_size: int = 100):
    params = {"page_num": page_num, "page_size": page_size}
    if symbol:
        params["symbol"] = symbol
    if start_time:
        params["start_time"] = start_time
    if end_time:
        params["end_time"] = end_time
    return _private_get("/private/position/list/history_positions", params)


def get_order_info(order_id: str | int):
    return _private_get(f"/private/order/get/{order_id}")


def submit_order(symbol: str, side: int, vol: float, price: float,
                 order_type: int = 5, open_type: int = 2,
                 leverage: int | None = None, external_oid: str | None = None,
                 stop_loss_price: float | None = None,
                 take_profit_price: float | None = None):
    data = {
        "symbol": symbol,
        "price": price,
        "vol": vol,
        "side": side,
        "type": order_type,
        "openType": open_type,
    }
    if leverage:
        data["leverage"] = leverage
    if stop_loss_price:
        data["stopLossPrice"] = stop_loss_price
    if take_profit_price:
        data["takeProfitPrice"] = take_profit_price
    if external_oid:
        data["externalOid"] = external_oid
    return _private_post("/private/order/submit", data)


def close_position(symbol: str, side: int, vol: float, price: float,
                   position_id: int | None = None, order_type: int = 5,
                   open_type: int = 2):
    data = {
        "symbol": symbol,
        "side": side,
        "vol": vol,
        "price": price,
        "type": order_type,
        "openType": open_type,
    }
    if position_id:
        data["positionId"] = position_id
    return _private_post("/private/order/submit", data)


def set_leverage(symbol: str, leverage: int, open_type: int = 2,
                 position_type: int = 1):
    data = {
        "symbol": symbol,
        "leverage": leverage,
        "openType": open_type,
        "positionType": position_type,
    }
    return _private_post("/private/position/change_leverage", data)


def cancel_all_orders(symbol: str | None = None):
    data = {"symbol": symbol} if symbol else {}
    return _private_post("/private/order/cancel_all", data)


def load_contract_sizes():
    info = get_contract_info()
    items = info.get("data") or []
    if isinstance(items, dict):
        items = [items]
    for c in items:
        try:
            _contract_sizes[c["symbol"]] = {
                "contractSize": float(c["contractSize"]),
                "minVol": float(c.get("minVol", 1)),
                "volScale": int(c.get("volScale", 0)),
                "priceScale": int(c.get("priceScale", 2)),
                "takerFeeRate": float(c.get("takerFeeRate", 0.0006)),
                "makerFeeRate": float(c.get("makerFeeRate", 0.0002)),
                "quoteCurrency": c.get("quoteCurrency", "USDT"),
                "maxLeverage": int(c.get("maxLeverage", 50)),
            }
        except (KeyError, TypeError, ValueError):
            continue


def get_contract_size(symbol: str) -> dict:
    if not _contract_sizes:
        load_contract_sizes()
    return _contract_sizes.get(
        symbol,
        {"contractSize": 1, "minVol": 1, "volScale": 0, "maxLeverage": 50},
    )


def get_max_leverage(symbol: str) -> int:
    return get_contract_size(symbol).get("maxLeverage", 50)


def calc_volume(symbol: str, usdt_amount: float, current_price: float) -> float:
    cs = get_contract_size(symbol)
    raw_vol = usdt_amount / (current_price * cs["contractSize"])
    return max(round(raw_vol, cs["volScale"]), cs["minVol"])


def get_all_contracts():
    if not _contract_sizes:
        load_contract_sizes()
    return dict(_contract_sizes)


def get_depth(symbol: str, limit: int = 5):
    return _public_get(f"/contract/depth/{symbol}", {"limit": limit})


def get_orderbook_summary(symbol: str) -> dict | None:
    try:
        depth = get_depth(symbol, limit=10)
        data = depth.get("data", depth)
        asks = data.get("asks", [])
        bids = data.get("bids", [])
        if not asks or not bids:
            return None

        def _level_price(level) -> float:
            if isinstance(level, dict):
                return float(level.get("price") or level.get("p") or level.get("0"))
            return float(level[0])

        def _level_qty(level) -> float:
            if isinstance(level, dict):
                return float(level.get("vol") or level.get("quantity") or level.get("qty") or level.get("v") or level.get("1"))
            return float(level[1])

        best_ask = _level_price(asks[0])
        best_bid = _level_price(bids[0])
        if best_bid <= 0:
            return None
        spread_amount = best_ask - best_bid
        spread_pct = round(spread_amount / best_bid * 100, 3)
        ask_qty_2 = sum(_level_qty(a) for a in asks[:2])
        bid_qty_2 = sum(_level_qty(b) for b in bids[:2])
        ask_qty = sum(_level_qty(a) for a in asks[:5])
        bid_qty = sum(_level_qty(b) for b in bids[:5])
        return {
            "bid": best_bid,
            "ask": best_ask,
            "spread_amount": round(spread_amount, 8),
            "spread_pct": spread_pct,
            "bid_qty_2": round(bid_qty_2, 4),
            "ask_qty_2": round(ask_qty_2, 4),
            "bid_qty": round(bid_qty, 4),
            "ask_qty": round(ask_qty, 4),
        }
    except Exception:
        return None


def get_zero_fee_symbols():
    contracts = get_all_contracts()
    return [
        sym for sym, info in contracts.items()
        if info["takerFeeRate"] == 0.0 and sym.endswith("_USDT")
    ]
