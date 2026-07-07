import asyncio

from exchange.mexc import (
    get_all_tickers,
    get_all_tickers_async,
    get_ticker,
    get_ticker_async,
    get_zero_fee_symbols,
    get_zero_fee_symbols_async,
)
from utils.logging_config import get_logger

logger = get_logger(__name__)

NON_CRYPTO = {
    "SPX500", "NAS100", "JP225", "US30",
    "USOIL", "UKOIL", "NGAS", "HK50", "XLE", "SOXX", "EWJ", "EWY",
    "COPPER", "ALUMINUM", "ZINC", "NICKEL", "LEAD", "XPD", "XPT",
}


def is_crypto(name: str) -> bool:
    u = name.upper()
    if u.endswith("STOCK"):
        return False
    return u not in NON_CRYPTO


SYMBOL_MAP = {"TONCOIN": "GRAM"}


def _canonical(name: str) -> str:
    return SYMBOL_MAP.get(name, name)


def load_coins() -> list[str]:
    raw = get_zero_fee_symbols()
    all_coins = sorted([s.replace("_USDT", "") for s in raw], key=lambda x: x)
    return [c for c in all_coins if is_crypto(c)]


async def load_coins_async() -> list[str]:
    raw = await get_zero_fee_symbols_async()
    all_coins = sorted([s.replace("_USDT", "") for s in raw], key=lambda x: x)
    return [c for c in all_coins if is_crypto(c)]


_mexc_batch_ok = True
_mexc_batch_logged = False


def fetch_mexc_prices(symbols: list[str]) -> dict:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(fetch_mexc_prices_async(symbols))
    else:
        return _fetch_mexc_prices_sync(symbols)


def _fetch_mexc_prices_sync(symbols: list[str]) -> dict:
    global _mexc_batch_ok, _mexc_batch_logged
    if _mexc_batch_ok:
        try:
            all_prices = get_all_tickers()
            found = {c: all_prices[c] for c in symbols if c in all_prices}
            if not _mexc_batch_logged:
                logger.info("[TICKER] Batch отримав %s всього, %s з %s", len(all_prices), len(found), len(symbols))
                _mexc_batch_logged = True
            if found:
                return found
            logger.info("[TICKER] Batch повернув 0 співпадінь, fallback")
        except Exception as exc:
            logger.warning("[TICKER] Batch помилка: %s, fallback", exc)
        _mexc_batch_ok = False

    result = {}
    for coin in symbols:
        try:
            result[coin] = float(get_ticker(f"{coin}_USDT")["data"]["lastPrice"])
        except Exception:
            continue
    if not _mexc_batch_logged:
        logger.info("[TICKER] Fallback отримав %s цін з %s", len(result), len(symbols))
        _mexc_batch_logged = True
    return result


async def fetch_mexc_prices_async(symbols: list[str]) -> dict:
    global _mexc_batch_ok, _mexc_batch_logged
    if _mexc_batch_ok:
        try:
            all_prices = await get_all_tickers_async()
            found = {c: all_prices[c] for c in symbols if c in all_prices}
            if not _mexc_batch_logged:
                logger.info("[TICKER] Batch отримав %s всього, %s з %s", len(all_prices), len(found), len(symbols))
                _mexc_batch_logged = True
            if found:
                return found
            logger.info("[TICKER] Batch повернув 0 співпадінь, fallback")
        except Exception as exc:
            logger.warning("[TICKER] Batch помилка: %s, fallback", exc)
        _mexc_batch_ok = False

    async def _fetch_one(coin: str):
        try:
            ticker = await get_ticker_async(f"{coin}_USDT")
            return coin, float(ticker["data"]["lastPrice"])
        except Exception:
            return coin, None

    pairs = await asyncio.gather(*(_fetch_one(c) for c in symbols))
    result = {coin: price for coin, price in pairs if price is not None}
    if not _mexc_batch_logged:
        logger.info("[TICKER] Fallback отримав %s цін з %s", len(result), len(symbols))
        _mexc_batch_logged = True
    return result
