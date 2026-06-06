import json
import requests

BINANCE_API = "https://fapi.binance.com"


def fetch_prices(symbols: list[str]) -> dict:
    if not symbols:
        return {}
    try:
        syms = [f"{s}USDT" for s in symbols]
        r = requests.get(
            f"{BINANCE_API}/fapi/v1/ticker/price",
            params={"symbols": json.dumps(syms)},
            timeout=10
        )
        r.raise_for_status()
        return {item["symbol"]: float(item["price"]) for item in r.json()}
    except Exception:
        return {}
