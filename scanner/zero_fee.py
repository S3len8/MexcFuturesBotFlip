from concurrent.futures import ThreadPoolExecutor, as_completed
from exchange.mexc import get_zero_fee_symbols, get_ticker, get_all_tickers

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


_mexc_batch_ok = True
_mexc_batch_logged = False


def fetch_mexc_prices(symbols: list[str]) -> dict:
    global _mexc_batch_ok, _mexc_batch_logged
    if _mexc_batch_ok:
        try:
            all_prices = get_all_tickers()
            found = {c: all_prices[c] for c in symbols if c in all_prices}
            if not _mexc_batch_logged:
                print(f"[TICKER] Batch отримав {len(all_prices)} всього, {len(found)} з {len(symbols)}")
                _mexc_batch_logged = True
            if found:
                return found
            print("[TICKER] Batch 0 співпадінь — fallback")
        except Exception as e:
            print(f"[TICKER] Batch помилка: {e} — fallback")
        _mexc_batch_ok = False
    result = {}
    with ThreadPoolExecutor(max_workers=30) as pool:
        def _fetch_one(c):
            try:
                return c, float(get_ticker(f"{c}_USDT")["data"]["lastPrice"])
            except Exception:
                return c, None
        fut = {pool.submit(_fetch_one, c): c for c in symbols}
        for f in as_completed(fut):
            try:
                _, price = f.result(timeout=6)
                if price is not None:
                    result[fut[f]] = price
            except Exception:
                pass
    if not _mexc_batch_logged:
        print(f"[TICKER] Fallback отримав {len(result)} цін з {len(symbols)}")
        _mexc_batch_logged = True
    return result
