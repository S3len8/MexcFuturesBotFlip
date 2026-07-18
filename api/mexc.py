import asyncio
import hashlib
import os
import time
from http.cookies import SimpleCookie
from pathlib import Path
from urllib.parse import urlencode

import aiohttp
import httpx
from curl_cffi.requests import AsyncSession as CurlAsyncSession
from curl_cffi.requests import Session as CurlSession
from dotenv import load_dotenv

from bot_session import BOT_SESSION
from utils import json_compat as json
from utils.cache import cache
from utils.logging_config import get_logger

load_dotenv(Path(__file__).parent.parent / ".env")

logger = get_logger(__name__)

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
_last_private_nonce = 0
_last_private_header_debug: dict = {}
_REQUEST_JOURNAL_ENABLED = os.getenv("MEXC_REQUEST_JOURNAL", "true").lower() in {"1", "true", "yes", "on"}
_BROWSER_IMPERSONATE = os.getenv("MEXC_BROWSER_IMPERSONATE", "chrome120").strip() or "chrome120"
_RAW_SESSION_COOKIE = (os.getenv("MEXC_COOKIE") or os.getenv("MEXC_SESSION_COOKIE") or "").strip()
_browser_async_session: CurlAsyncSession | None = None
_browser_sync_session: CurlSession | None = None


def _make_sync_client() -> httpx.Client:
    try:
        return httpx.Client(timeout=10, http2=True)
    except ImportError:
        return httpx.Client(timeout=10)


_client = _make_sync_client()

_BASE_HEADERS = {
    "accept": "*/*",
    "accept-language": "uk-UA,uk;q=0.9,en-US;q=0.8,en;q=0.7",
    "cache-control": "no-cache",
    "content-type": "application/json",
    "origin": "https://www.mexc.com",
    "pragma": "no-cache",
    "priority": "u=1, i",
    "referer": "https://www.mexc.com/",
    "sec-ch-ua": '"Not_A Brand";v="8", "Chromium";v="120", "Google Chrome";v="120"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-site",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
}


def _cookie_dict() -> dict[str, str]:
    if not _RAW_SESSION_COOKIE:
        return {}
    parsed = SimpleCookie()
    parsed.load(_RAW_SESSION_COOKIE)
    return {key: morsel.value for key, morsel in parsed.items()}


def _get_browser_sync_session() -> CurlSession:
    global _browser_sync_session
    if _browser_sync_session is None:
        _browser_sync_session = CurlSession(
            headers=dict(_BASE_HEADERS),
            cookies=_cookie_dict(),
            impersonate=_BROWSER_IMPERSONATE,
        )
    return _browser_sync_session


def _get_browser_async_session() -> CurlAsyncSession:
    global _browser_async_session
    if _browser_async_session is None:
        _browser_async_session = CurlAsyncSession(
            headers=dict(_BASE_HEADERS),
            cookies=_cookie_dict(),
            impersonate=_BROWSER_IMPERSONATE,
        )
    return _browser_async_session


class MexcAuthError(RuntimeError):
    pass


async def _get_session() -> aiohttp.ClientSession:
    return await BOT_SESSION.http_session()


async def close_async_client() -> None:
    global _browser_async_session, _browser_sync_session
    await BOT_SESSION.close()
    if _browser_async_session is not None:
        await _browser_async_session.close()
        _browser_async_session = None
    if _browser_sync_session is not None:
        _browser_sync_session.close()
        _browser_sync_session = None


async def get_async_session_debug() -> dict:
    session = await _get_session()
    browser = _browser_async_session
    return {
        "session_id": id(session),
        "closed": session.closed,
        "cookie_count": len(session.cookie_jar),
        "browser_session_id": id(browser) if browser is not None else None,
        "browser_cookie_count": len(browser.cookies) if browser is not None else len(_cookie_dict()),
        "browser_impersonate": _BROWSER_IMPERSONATE,
    }


def get_private_header_debug() -> dict:
    return dict(_last_private_header_debug)


def _safe_journal_body(data):
    if isinstance(data, dict):
        return {
            key: ("<present>" if key in {"k0", "p0", "mtoken", "chash"} else value)
            for key, value in data.items()
        }
    return data


def _log_private_request_journal(method: str, url: str, path: str, data, headers: dict,
                                 started_ns: int, status: int, raw: str) -> None:
    if not _REQUEST_JOURNAL_ENABLED:
        return
    is_private = "/private/" in path or "/private/" in url or "Authorization" in headers
    if not is_private:
        return
    latency_ms = round((time.perf_counter_ns() - started_ns) / 1_000_000, 3)
    response = None
    if raw:
        try:
            response = json.loads(raw)
        except Exception:
            response = raw[:300]
    entry = {
        "method": method,
        "url": url,
        "path": path,
        "latency_ms": latency_ms,
        "status": status,
        "request": {
            "body": _safe_journal_body(data),
            "header_names": sorted(headers.keys()),
            "nonce": headers.get("x-mxc-nonce"),
            "has_auth": bool(headers.get("Authorization")),
            "has_sign": bool(headers.get("x-mxc-sign")),
        },
        "response": response,
    }
    logger.info("[MEXC_REQ] %s", json.dumps(entry, ensure_ascii=False, separators=(",", ":")))


def _json_response(resp, raw: str):
    status = getattr(resp, "status_code", getattr(resp, "status", 0))
    if status == 401:
        raise MexcAuthError("WEB_TOKEN expired or invalid. Update WEB_TOKEN in .env")
    if status != 200:
        raise RuntimeError(f"HTTP {status}: {raw[:300]}")
    return json.loads(raw) if raw else {}


def _curl_request(method: str, url: str, params: dict | None = None,
                  data: dict | list | None = None, headers: dict | None = None,
                  timeout: int = 10):
    body = None if data is None else json.dumps(data, separators=(",", ":"))
    req_headers = dict(headers or {})
    if body is not None:
        req_headers["content-length"] = str(len(body.encode()))
    started_ns = time.perf_counter_ns()
    resp = _get_browser_sync_session().request(
        method,
        url,
        params=params,
        data=body,
        headers=req_headers,
        timeout=timeout,
    )
    _log_private_request_journal(method, url, url, data, req_headers, started_ns, resp.status_code, resp.text)
    return _json_response(resp, resp.text)


async def _curl_request_async(method: str, url: str, params: dict | None = None,
                              data: dict | list | None = None, headers: dict | None = None,
                              timeout: int = 10):
    body = None if data is None else json.dumps(data, separators=(",", ":"))
    req_headers = dict(headers or {})
    if body is not None:
        req_headers["content-length"] = str(len(body.encode()))
    started_ns = time.perf_counter_ns()
    resp = await _get_browser_async_session().request(
        method,
        url,
        params=params,
        data=body,
        headers=req_headers,
        timeout=timeout,
    )
    _log_private_request_journal(method, url, url, data, req_headers, started_ns, resp.status_code, resp.text)
    return _json_response(resp, resp.text)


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
    _last_private_header_debug["request_header_names"] = sorted(req_headers.keys())

    url = f"https://{host}/api/v1{path}{qs}"
    started_ns = time.perf_counter_ns()
    resp = _client.request(method, url, content=body, headers=req_headers, timeout=timeout)
    _log_private_request_journal(method, url, path, data, req_headers, started_ns, resp.status_code, resp.text)
    return _json_response(resp, resp.text)


async def _request_async(host: str, method: str, path: str, params: dict | None = None,
                         data: dict | None = None, headers: dict | None = None,
                         timeout: int = 10):
    qs = f"?{urlencode(params)}" if params else ""
    body = None if data is None else json.dumps(data, separators=(",", ":"))
    req_headers = dict(_BASE_HEADERS)
    if headers:
        req_headers.update(headers)
    if body is not None:
        req_headers["content-length"] = str(len(body.encode()))
    _last_private_header_debug["request_header_names"] = sorted(req_headers.keys())

    session = await _get_session()
    url = f"https://{host}/api/v1{path}{qs}"
    started_ns = time.perf_counter_ns()
    async with session.request(method, url, data=body, headers=req_headers, timeout=timeout) as resp:
        raw = await resp.text()
        _log_private_request_journal(method, url, path, data, req_headers, started_ns, resp.status, raw)
        return _json_response(resp, raw)


def _public_get(path: str, params: dict | None = None, timeout: int = 10):
    return _request(_PUBLIC_HOST, "GET", path, params=params, timeout=timeout)


async def _public_get_async(path: str, params: dict | None = None, timeout: int = 10):
    return await _request_async(_PUBLIC_HOST, "GET", path, params=params, timeout=timeout)


def _private_headers() -> dict:
    if not WEB_TOKEN:
        raise MexcAuthError("WEB_TOKEN is not configured. Add WEB_TOKEN to .env")
    return {"Authorization": WEB_TOKEN}


async def _request_url_async(url: str, data: dict | list | None = None,
                             headers: dict | None = None, timeout: int = 10):
    global _last_private_header_debug
    body = None if data is None else json.dumps(data, separators=(",", ":"))
    req_headers = dict(_BASE_HEADERS)
    if headers:
        req_headers.update(headers)
    if body is not None:
        req_headers["content-length"] = str(len(body.encode()))
    safe_data = None
    if isinstance(data, dict):
        safe_data = {
            key: ("<present>" if key in {"k0", "p0", "mtoken", "chash"} else value)
            for key, value in data.items()
        }
    _last_private_header_debug = {
        "browser_endpoint": True,
        "body": json.dumps(safe_data, separators=(",", ":")) if safe_data is not None else None,
        "body_md5": hashlib.md5(body.encode()).hexdigest() if body is not None else None,
        "body_length": len(body.encode()) if body is not None else 0,
        "request_header_names": sorted(req_headers.keys()),
    }

    started_ns = time.perf_counter_ns()
    resp = await _get_browser_async_session().post(
        url,
        data=body,
        headers=req_headers,
        timeout=timeout,
    )
    _log_private_request_journal("POST", url, url, data, req_headers, started_ns, resp.status_code, resp.text)
    return _json_response(resp, resp.text)


async def browser_create_order_async(payload: dict, mhash: str):
    url = f"https://www.mexc.com/api/platform/futures/api/v1/private/order/create?mhash={mhash}"
    return await _request_url_async(url, payload, headers=_private_headers())


def _next_private_nonce() -> str:
    global _last_private_nonce
    now = int(time.time() * 1000)
    if now <= _last_private_nonce:
        now = _last_private_nonce + 1
    _last_private_nonce = now
    return str(now)


def _private_post_headers(data: dict | list) -> dict:
    global _last_private_header_debug
    headers = _private_headers()
    nonce = _next_private_nonce()
    body = json.dumps(data, separators=(",", ":"))
    key = hashlib.md5(f"{WEB_TOKEN}{nonce}".encode()).hexdigest()[7:]
    headers["x-mxc-nonce"] = nonce
    headers["x-mxc-sign"] = hashlib.md5(f"{nonce}{body}{key}".encode()).hexdigest()
    _last_private_header_debug = {
        "nonce": nonce,
        "body": body,
        "body_md5": hashlib.md5(body.encode()).hexdigest(),
        "body_length": len(body.encode()),
        "header_names": sorted(headers.keys()),
    }
    return headers


def _private_get(path: str, params: dict | None = None, timeout: int = 10):
    return _curl_request(
        "GET",
        f"https://{_PRIVATE_HOST}/api/v1{path}",
        params=params,
        headers=_private_headers(),
        timeout=timeout,
    )


async def _private_get_async(path: str, params: dict | None = None, timeout: int = 10):
    return await _curl_request_async(
        "GET",
        f"https://{_PRIVATE_HOST}/api/v1{path}",
        params=params,
        headers=_private_headers(),
        timeout=timeout,
    )


def _private_post(path: str, data: dict | list | None = None, timeout: int = 10):
    payload = data or {}
    return _curl_request(
        "POST",
        f"https://{_PRIVATE_HOST}/api/v1{path}",
        data=payload,
        headers=_private_post_headers(payload),
        timeout=timeout,
    )


async def _private_post_async(path: str, data: dict | list | None = None, timeout: int = 10):
    payload = data or {}
    return await _curl_request_async(
        "POST",
        f"https://{_PRIVATE_HOST}/api/v1{path}",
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


async def get_ticker_async(symbol: str):
    key = f"mexc:ticker:{symbol}"
    return await cache.get_or_set(
        key,
        ttl=float(os.getenv("TICKER_CACHE_TTL", "0.25")),
        loader=lambda: _public_get_async("/contract/ticker", {"symbol": symbol}),
    )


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


async def get_all_tickers_async() -> dict[str, float]:
    async def _load():
        raw = await _public_get_async("/contract/ticker")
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

    return await cache.get_or_set(
        "mexc:all_tickers",
        ttl=float(os.getenv("TICKER_CACHE_TTL", "0.25")),
        loader=_load,
    )


def get_contract_info(symbol: str | None = None):
    params = {"symbol": symbol} if symbol else {}
    return _public_get("/contract/detail", params)


async def get_contract_info_async(symbol: str | None = None):
    params = {"symbol": symbol} if symbol else {}
    key = f"mexc:contract_info:{symbol or 'all'}"
    return await cache.get_or_set(
        key,
        ttl=float(os.getenv("CONTRACT_CACHE_TTL", "300")),
        loader=lambda: _public_get_async("/contract/detail", params),
    )


def get_account_asset(currency: str = "USDT"):
    return _private_get(f"/private/account/asset/{currency}")


async def get_account_asset_async(currency: str = "USDT"):
    return await _private_get_async(f"/private/account/asset/{currency}")


def get_open_positions(symbol: str | None = None):
    params = {"symbol": symbol} if symbol else {}
    return _private_get("/private/position/open_positions", params)


async def get_open_positions_async(symbol: str | None = None):
    params = {"symbol": symbol} if symbol else {}
    return await _private_get_async("/private/position/open_positions", params)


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


async def get_historical_positions_async(symbol: str | None = None,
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
    return await _private_get_async("/private/position/list/history_positions", params)


def get_order_info(order_id: str | int):
    return _private_get(f"/private/order/get/{order_id}")


async def get_order_info_async(order_id: str | int):
    return await _private_get_async(f"/private/order/get/{order_id}")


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


async def submit_order_async(symbol: str, side: int, vol: float, price: float,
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
    logger.info("submit order %s side=%s vol=%s price=%s", symbol, side, vol, price)
    return await _private_post_async("/private/order/submit", data)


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


async def close_position_async(symbol: str, side: int, vol: float, price: float,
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
    logger.info("close position %s side=%s vol=%s price=%s", symbol, side, vol, price)
    return await _private_post_async("/private/order/submit", data)


def set_leverage(symbol: str, leverage: int, open_type: int = 2,
                 position_type: int = 1):
    data = {
        "symbol": symbol,
        "leverage": leverage,
        "openType": open_type,
        "positionType": position_type,
    }
    return _private_post("/private/position/change_leverage", data)


async def set_leverage_async(symbol: str, leverage: int, open_type: int = 2,
                             position_type: int = 1):
    data = {
        "symbol": symbol,
        "leverage": leverage,
        "openType": open_type,
        "positionType": position_type,
    }
    return await _private_post_async("/private/position/change_leverage", data)


def cancel_all_orders(symbol: str | None = None):
    data = {"symbol": symbol} if symbol else {}
    return _private_post("/private/order/cancel_all", data)


async def cancel_all_orders_async(symbol: str | None = None):
    data = {"symbol": symbol} if symbol else {}
    return await _private_post_async("/private/order/cancel_all", data)


def cancel_orders(order_ids: list[str | int]):
    return _private_post("/private/order/cancel", list(order_ids))


async def cancel_orders_async(order_ids: list[str | int]):
    return await _private_post_async("/private/order/cancel", list(order_ids))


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


async def load_contract_sizes_async():
    info = await get_contract_info_async()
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


async def get_contract_size_async(symbol: str) -> dict:
    if not _contract_sizes:
        await load_contract_sizes_async()
    return _contract_sizes.get(
        symbol,
        {"contractSize": 1, "minVol": 1, "volScale": 0, "maxLeverage": 50},
    )


def get_max_leverage(symbol: str) -> int:
    return get_contract_size(symbol).get("maxLeverage", 50)


async def get_max_leverage_async(symbol: str) -> int:
    return (await get_contract_size_async(symbol)).get("maxLeverage", 50)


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


async def get_depth_async(symbol: str, limit: int = 5):
    key = f"mexc:depth:{symbol}:{limit}"
    return await cache.get_or_set(
        key,
        ttl=float(os.getenv("ORDERBOOK_CACHE_TTL", "0.2")),
        loader=lambda: _public_get_async(f"/contract/depth/{symbol}", {"limit": limit}),
    )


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

        clean_asks = [level for level in asks if _level_price(level) > 0 and _level_qty(level) > 0]
        clean_bids = [level for level in bids if _level_price(level) > 0 and _level_qty(level) > 0]
        if not clean_asks or not clean_bids:
            return None
        clean_asks.sort(key=_level_price)
        clean_bids.sort(key=_level_price, reverse=True)
        best_ask = _level_price(clean_asks[0])
        best_bid = _level_price(clean_bids[0])
        if best_bid <= 0 or best_ask <= best_bid:
            return None
        spread_amount = best_ask - best_bid
        spread_pct = round(spread_amount / best_bid * 100, 3)
        ask_qty_2 = sum(_level_qty(a) for a in clean_asks[:2])
        bid_qty_2 = sum(_level_qty(b) for b in clean_bids[:2])
        ask_qty = sum(_level_qty(a) for a in clean_asks[:5])
        bid_qty = sum(_level_qty(b) for b in clean_bids[:5])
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


async def get_orderbook_summary_async(symbol: str) -> dict | None:
    try:
        depth = await get_depth_async(symbol, limit=10)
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

        clean_asks = [level for level in asks if _level_price(level) > 0 and _level_qty(level) > 0]
        clean_bids = [level for level in bids if _level_price(level) > 0 and _level_qty(level) > 0]
        if not clean_asks or not clean_bids:
            return None
        clean_asks.sort(key=_level_price)
        clean_bids.sort(key=_level_price, reverse=True)
        best_ask = _level_price(clean_asks[0])
        best_bid = _level_price(clean_bids[0])
        if best_bid <= 0 or best_ask <= best_bid:
            return None
        spread_amount = best_ask - best_bid
        spread_pct = round(spread_amount / best_bid * 100, 3)
        ask_qty_2 = sum(_level_qty(a) for a in clean_asks[:2])
        bid_qty_2 = sum(_level_qty(b) for b in clean_bids[:2])
        ask_qty = sum(_level_qty(a) for a in clean_asks[:5])
        bid_qty = sum(_level_qty(b) for b in clean_bids[:5])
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
    except Exception as exc:
        logger.debug("orderbook summary failed for %s: %s", symbol, exc)
        return None


def get_zero_fee_symbols():
    contracts = get_all_contracts()
    return [
        sym for sym, info in contracts.items()
        if info["takerFeeRate"] == 0.0 and sym.endswith("_USDT")
    ]


async def get_zero_fee_symbols_async():
    if not _contract_sizes:
        await load_contract_sizes_async()
    return [
        sym for sym, info in _contract_sizes.items()
        if info["takerFeeRate"] == 0.0 and sym.endswith("_USDT")
    ]
