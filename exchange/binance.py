import asyncio
import os

import aiohttp
import httpx

from utils import json_compat as json
from utils.cache import cache
from utils.logging_config import get_logger

BINANCE_API = "https://fapi.binance.com"
logger = get_logger(__name__)
_session: aiohttp.ClientSession | None = None


def _make_sync_client() -> httpx.Client:
    try:
        return httpx.Client(timeout=10, http2=True)
    except ImportError:
        return httpx.Client(timeout=10)


_sync_client = _make_sync_client()


async def _get_session() -> aiohttp.ClientSession:
    global _session
    if _session is None or _session.closed:
        timeout = aiohttp.ClientTimeout(total=10)
        connector = aiohttp.TCPConnector(ttl_dns_cache=300, limit=200, enable_cleanup_closed=True)
        _session = aiohttp.ClientSession(timeout=timeout, connector=connector)
    return _session


async def close_async_client() -> None:
    global _session
    if _session is not None and not _session.closed:
        await _session.close()
    _session = None


async def fetch_prices_async(symbols: list[str]) -> dict:
    if not symbols:
        return {}

    normalized = sorted({s.upper().replace("USDT", "") for s in symbols})
    key = "binance:prices:" + ",".join(normalized)

    async def _load():
        syms = [f"{s}USDT" for s in normalized]
        session = await _get_session()
        async with session.get(
            f"{BINANCE_API}/fapi/v1/ticker/price",
            params={"symbols": json.dumps(syms)},
        ) as resp:
            raw = await resp.text()
            resp.raise_for_status()
            return {item["symbol"]: float(item["price"]) for item in json.loads(raw)}

    try:
        return await cache.get_or_set(
            key,
            ttl=float(os.getenv("TICKER_CACHE_TTL", "0.25")),
            loader=_load,
        )
    except Exception as exc:
        logger.warning("Binance price fetch failed: %s", exc)
        return {}


async def fetch_exchange_info_async(symbols: list[str] | None = None) -> dict:
    params = {}
    if symbols:
        normalized = sorted({s.upper().replace("USDT", "") for s in symbols})
        params["symbols"] = json.dumps([f"{s}USDT" for s in normalized])

    session = await _get_session()
    async with session.get(f"{BINANCE_API}/fapi/v1/exchangeInfo", params=params) as resp:
        raw = await resp.text()
        resp.raise_for_status()
        return json.loads(raw)


def _tick_size_from_symbol_info(item: dict) -> float:
    for rule in item.get("filters", []):
        if rule.get("filterType") == "PRICE_FILTER":
            try:
                return float(rule.get("tickSize") or 0.0)
            except (TypeError, ValueError):
                return 0.0
    return 0.0


async def fetch_tick_sizes_async(symbols: list[str]) -> dict[str, float]:
    if not symbols:
        return {}
    try:
        info = await fetch_exchange_info_async(symbols)
        return {
            item["symbol"]: _tick_size_from_symbol_info(item)
            for item in info.get("symbols", [])
            if item.get("symbol")
        }
    except Exception as exc:
        logger.warning("Binance tick size fetch failed: %s", exc)
        return {}


def fetch_prices(symbols: list[str]) -> dict:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(fetch_prices_async(symbols))
    if not symbols:
        return {}
    logger.warning("fetch_prices called inside running event loop; use fetch_prices_async instead")
    try:
        syms = [f"{s.upper().replace('USDT', '')}USDT" for s in symbols]
        resp = _sync_client.get(
            f"{BINANCE_API}/fapi/v1/ticker/price",
            params={"symbols": json.dumps(syms)},
        )
        resp.raise_for_status()
        return {item["symbol"]: float(item["price"]) for item in json.loads(resp.text)}
    except Exception as exc:
        logger.warning("Binance sync fallback failed: %s", exc)
        return {}
