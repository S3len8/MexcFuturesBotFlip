import os
import time
import json
import hashlib
import http.client
from urllib.parse import urlencode
from dotenv import load_dotenv
from pathlib import Path

load_dotenv(Path(__file__).parent.parent / ".env")

MEXC_AUTH_TOKEN = os.getenv("MEXC_AUTH_TOKEN")
MEXC_API_KEY = os.getenv("MEXC_API_KEY")
MEXC_SECRET_KEY = os.getenv("MEXC_SECRET_KEY")
MEXC_DEMO = os.getenv("MEXC_DEMO", "false").lower() == "true"

MEXC_BROWSER_COOKIES = os.getenv("MEXC_BROWSER_COOKIES", "")
if not MEXC_BROWSER_COOKIES:
    cookie_file = Path(__file__).parent.parent / "cookies.txt"
    if cookie_file.exists():
        MEXC_BROWSER_COOKIES = cookie_file.read_text(encoding="utf-8").strip()

_PUBLIC_HOST = "futures.testnet.mexc.com" if MEXC_DEMO else "futures.mexc.com"
_PRIVATE_HOST = "futures.testnet.mexc.com" if MEXC_DEMO else "www.mexc.com"
_PRIVATE_PREFIX = "" if MEXC_DEMO else "/api/platform/futures"

_has_api_keys = bool(MEXC_API_KEY and MEXC_SECRET_KEY)
_has_web_auth = bool(MEXC_AUTH_TOKEN and MEXC_BROWSER_COOKIES)
_contract_sizes = {}

_BASE_HEADERS = {
    "accept": "*/*",
    "content-type": "application/json",
    "origin": "https://www.mexc.com",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
}


def _sign_md5(secret: str, data: dict, ts: str) -> str:
    s = json.dumps(data, separators=(",", ":"))
    g = hashlib.md5((secret + ts).encode()).hexdigest()[7:]
    return hashlib.md5((ts + s + g).encode()).hexdigest()


def _public_get(path: str, params: dict = None, timeout: int = 10):
    """GET до публічного API (futures.mexc.com) — без авторизації."""
    qs = f"?{urlencode(params)}" if params else ""
    conn = http.client.HTTPSConnection(_PUBLIC_HOST, timeout=timeout)
    conn.request("GET", f"/api/v1{path}{qs}", headers=dict(_BASE_HEADERS))
    resp = conn.getresponse()
    raw = resp.read().decode()
    conn.close()
    if resp.status != 200:
        raise Exception(f"HTTP {resp.status}: {raw[:200]}")
    return json.loads(raw) if raw else {}


def _private_get(path: str, params: dict = None, timeout: int = 10):
    """GET до приватного API (www.mexc.com) — з WEB токеном + куками."""
    qs = f"?{urlencode(params)}" if params else ""
    headers = dict(_BASE_HEADERS)
    headers["authorization"] = MEXC_AUTH_TOKEN or ""
    headers["referer"] = "https://www.mexc.com/ru-RU/futures/BTC_USDT?type=linear_swap"
    headers["accept-language"] = "ru-RU,ru;q=0.9"
    if MEXC_BROWSER_COOKIES:
        headers["cookie"] = MEXC_BROWSER_COOKIES
    conn = http.client.HTTPSConnection(_PRIVATE_HOST, timeout=timeout)
    conn.request("GET", f"{_PRIVATE_PREFIX}/api/v1{path}{qs}", headers=headers)
    resp = conn.getresponse()
    raw = resp.read().decode()
    conn.close()
    if resp.status == 401:
        raise Exception("Термін дії токена минув. Онови MEXC_AUTH_TOKEN в .env")
    if resp.status != 200:
        raise Exception(f"HTTP {resp.status}: {raw[:200]}")
    return json.loads(raw) if raw else {}


def _private_post(path: str, data: dict = None, timeout: int = 10):
    """POST до приватного API (www.mexc.com) — з WEB токеном + куками + підписом."""
    data = data or {}
    ts = str(int(time.time() * 1000))
    body = json.dumps(data, separators=(",", ":"))
    sign = _sign_md5(MEXC_AUTH_TOKEN or "", data, ts)

    headers = dict(_BASE_HEADERS)
    headers["authorization"] = MEXC_AUTH_TOKEN or ""
    headers["referer"] = "https://www.mexc.com/ru-RU/futures/BTC_USDT?type=linear_swap"
    headers["accept-language"] = "ru-RU,ru;q=0.9"
    headers["x-mxc-nonce"] = ts
    headers["x-mxc-sign"] = sign
    headers["content-length"] = str(len(body.encode()))
    if MEXC_BROWSER_COOKIES:
        headers["cookie"] = MEXC_BROWSER_COOKIES

    conn = http.client.HTTPSConnection(_PRIVATE_HOST, timeout=timeout)
    conn.request("POST", f"{_PRIVATE_PREFIX}/api/v1{path}", body=body, headers=headers)
    resp = conn.getresponse()
    raw = resp.read().decode()
    conn.close()
    if resp.status == 401:
        raise Exception("Термін дії токена минув. Онови MEXC_AUTH_TOKEN в .env")
    if resp.status != 200:
        raise Exception(f"HTTP {resp.status}: {raw[:200]}")
    return json.loads(raw) if raw else {}


def _api_post_legacy(path: str, data: dict = None, timeout: int = 10):
    """POST через API ключі (futures.mexc.com) — fallback."""
    import requests
    data = data or {}
    ts = str(int(time.time() * 1000))
    sign = _sign_md5(MEXC_SECRET_KEY or "", data, ts)
    h = {"x-mxc-nonce": ts, "x-mxc-key": MEXC_API_KEY, "x-mxc-sign": sign}
    r = requests.post(f"https://{_PUBLIC_HOST}/api/v1{path}", json=data, headers={
        "accept": "*/*", "content-type": "application/json",
        "origin": "https://www.mexc.com",
        "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        **h,
    }, timeout=timeout)
    if not r.ok:
        print(f"[API_POST ERR] {path} -> {r.status_code} {r.text[:300]}")
    r.raise_for_status()
    return r.json()


# ── Публічні функції ──────────────────────────────────────────────


def is_auth_configured() -> bool:
    return bool(MEXC_AUTH_TOKEN)


def has_api_keys() -> bool:
    return _has_api_keys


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
            if sym:
                try:
                    result[sym] = float(item["lastPrice"])
                except Exception:
                    pass
    return result


def get_contract_info(symbol: str = None):
    params = {"symbol": symbol} if symbol else {}
    return _public_get("/contract/detail", params)


def get_account_asset(currency: str = "USDT"):
    return _private_get(f"/private/account/asset/{currency}")


def get_open_positions(symbol: str = None):
    params = {"symbol": symbol} if symbol else {}
    return _private_get("/private/position/open_positions", params)


def submit_order(symbol: str, side: int, vol: float, price: float,
                 order_type: int = 5, open_type: int = 1,
                 leverage: int = None, external_oid: str = None,
                 stop_loss_price: float = None, take_profit_price: float = None):
    data = {
        "symbol": symbol,
        "price": price,
        "vol": vol,
        "side": side,
        "type": order_type,
        "openType": open_type,
    }
    if leverage: data["leverage"] = leverage
    if stop_loss_price: data["stopLossPrice"] = stop_loss_price
    if take_profit_price: data["takeProfitPrice"] = take_profit_price
    if external_oid: data["externalOid"] = external_oid
    if _has_web_auth:
        return _private_post("/private/order/submit", data)
    if _has_api_keys:
        return _api_post_legacy("/private/order/submit", data)
    raise Exception("Немає авторизації")


def close_position(symbol: str, side: int, vol: float, price: float, position_id: int,
                   order_type: int = 5, open_type: int = 1):
    data = {
        "symbol": symbol, "side": side, "vol": vol, "price": price,
        "type": order_type, "openType": open_type, "positionId": position_id,
    }
    if _has_web_auth:
        return _private_post("/private/order/submit", data)
    if _has_api_keys:
        return _api_post_legacy("/private/order/submit", data)
    raise Exception("Немає авторизації")


def set_leverage(symbol: str, leverage: int, open_type: int = 1, position_type: int = 1):
    data = {
        "leverage": leverage,
        "openType": open_type,
        "positionType": position_type,
        "symbol": symbol,
        "leverageSelected": False,
    }
    if _has_web_auth:
        return _private_post("/private/position/change_leverage", data)
    if _has_api_keys:
        return _api_post_legacy("/private/position/change_leverage", data)
    raise Exception("Немає авторизації")


def cancel_all_orders(symbol: str = None):
    data = {"symbol": symbol} if symbol else {}
    if _has_web_auth:
        return _private_post("/private/order/cancel_all", data)
    if _has_api_keys:
        return _api_post_legacy("/private/order/cancel_all", data)
    raise Exception("Немає авторизації")


def load_contract_sizes():
    info = get_contract_info()
    for c in info["data"]:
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
        except Exception:
            pass


def get_contract_size(symbol: str) -> dict:
    if not _contract_sizes:
        load_contract_sizes()
    return _contract_sizes.get(symbol, {"contractSize": 1, "minVol": 1, "volScale": 0, "maxLeverage": 50})


def get_max_leverage(symbol: str) -> int:
    cs = get_contract_size(symbol)
    return cs.get("maxLeverage", 50)


def calc_volume(symbol: str, usdt_amount: float, current_price: float) -> float:
    cs = get_contract_size(symbol)
    raw_vol = usdt_amount / (current_price * cs["contractSize"])
    return max(round(raw_vol, cs["volScale"]), cs["minVol"])


def get_all_contracts():
    if not _contract_sizes:
        load_contract_sizes()
    return dict(_contract_sizes)


def get_depth(symbol: str, limit: int = 5):
    conn = http.client.HTTPSConnection("contract.mexc.com", timeout=10)
    conn.request("GET", f"/api/v1/contract/depth/{symbol}?limit={limit}", headers=dict(_BASE_HEADERS))
    resp = conn.getresponse()
    raw = resp.read().decode()
    conn.close()
    if resp.status != 200:
        raise Exception(f"HTTP {resp.status}: {raw[:200]}")
    data = json.loads(raw) if raw else {}
    if "data" in data:
        return data["data"]
    return data


def get_orderbook_summary(symbol: str) -> dict | None:
    try:
        depth = get_depth(symbol, limit=10)
        asks = depth.get("asks", [])
        bids = depth.get("bids", [])
        if not asks or not bids:
            return None
        best_ask = float(asks[0][0])
        best_bid = float(bids[0][0])
        if best_bid <= 0:
            return None
        spread_amount = best_ask - best_bid
        spread_pct = round(spread_amount / best_bid * 100, 3)
        ask_qty = sum(float(a[1]) for a in asks[:5])
        bid_qty = sum(float(b[1]) for b in bids[:5])
        return {
            "bid": best_bid,
            "ask": best_ask,
            "spread_amount": round(spread_amount, 8),
            "spread_pct": spread_pct,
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
