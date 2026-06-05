import os
import json
import time
import hashlib
import requests
from dotenv import load_dotenv
from pathlib import Path

load_dotenv(Path(__file__).parent.parent / ".env")

MEXC_AUTH_TOKEN = os.getenv("MEXC_AUTH_TOKEN")
MEXC_API_KEY = os.getenv("MEXC_API_KEY")
MEXC_SECRET_KEY = os.getenv("MEXC_SECRET_KEY")
MEXC_UID = os.getenv("MEXC_UID")
MEXC_DEMO = os.getenv("MEXC_DEMO", "false").lower() == "true"

BASE_URL = "https://futures.testnet.mexc.com/api/v1" if MEXC_DEMO else "https://futures.mexc.com/api/v1"

_session = requests.Session()
_session.headers.update({
    "accept": "*/*",
    "accept-language": "en-US,en;q=0.9,ru;q=0.8",
    "content-type": "application/json",
    "origin": "https://www.mexc.com",
    "referer": "https://www.mexc.com/",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
})
# Таймаути — щоб жоден запит не блокував цикл
for adapter in (_session.adapters.get("https://"), _session.adapters.get("http://")):
    if adapter:
        adapter.max_retries = 0
        adapter.pool_connections = 20
        adapter.pool_maxsize = 40

if MEXC_UID:
    _session.cookies.set("MEXC-UID", MEXC_UID)

# Auth config — not added to session; added per-request for private endpoints
if MEXC_AUTH_TOKEN:
    # Також ставимо кукі uid=WEB... (як у браузері F12 → Application → Cookies → uid)
    _session.cookies.set("uid", MEXC_AUTH_TOKEN)
    _AUTH_SECRET = MEXC_AUTH_TOKEN
    _AUTH_KEY = MEXC_AUTH_TOKEN
    _AUTH_MODE = "web_token"
elif MEXC_API_KEY and MEXC_SECRET_KEY:
    _AUTH_SECRET = MEXC_SECRET_KEY
    _AUTH_KEY = MEXC_API_KEY
    _AUTH_MODE = "api_key"
else:
    _AUTH_SECRET = ""
    _AUTH_KEY = ""
    _AUTH_MODE = "none"

_contract_sizes = {}


def _sign(body: dict) -> tuple[str, str]:
    ts = str(int(time.time() * 1000))
    g = hashlib.md5((_AUTH_SECRET + ts).encode()).hexdigest()[7:]
    s = json.dumps(body, separators=(",", ":"))
    sign = hashlib.md5((ts + s + g).encode()).hexdigest()
    return ts, sign


def _private_headers() -> dict:
    h = {"x-mxc-nonce": str(int(time.time() * 1000))}
    if _AUTH_MODE == "web_token":
        h["authorization"] = _AUTH_KEY
    elif _AUTH_MODE == "api_key":
        h["x-mxc-key"] = _AUTH_KEY
    return h


def _get(path: str, params: dict = None, timeout: int = 10):
    headers = _private_headers() if path.startswith("/private") else {}
    r = _session.get(f"{BASE_URL}{path}", params=params, headers=headers or None, timeout=timeout)
    if r.status_code == 401:
        raise Exception("Термін дії токена минув. Онови MEXC_AUTH_TOKEN або API ключі")
    r.raise_for_status()
    return r.json()


def _post(path: str, data: dict = None, timeout: int = 10):
    data = data or {}
    ts, sign = _sign(data)
    headers = _private_headers()
    headers.update({"x-mxc-nonce": ts, "x-mxc-sign": sign})
    r = _session.post(f"{BASE_URL}{path}", json=data, headers=headers, timeout=timeout)
    if r.status_code == 401:
        raise Exception("Термін дії токена минув. Онови MEXC_AUTH_TOKEN або API ключі")
    r.raise_for_status()
    return r.json()


def is_auth_configured() -> bool:
    return _AUTH_MODE != "none"


def get_ticker(symbol: str):
    return _get("/contract/ticker", {"symbol": symbol})


def get_all_tickers() -> dict[str, float]:
    raw = _get("/contract/ticker")
    result = {}
    # MEXC повертає data як список об'єктів або як dict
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
    return _get("/contract/detail", params)


def get_account_asset(currency: str = "USDT"):
    return _get(f"/private/account/asset/{currency}")


def get_open_positions(symbol: str = None):
    params = {"symbol": symbol} if symbol else {}
    return _get("/private/position/open_positions", params)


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
    return _post("/private/order/submit", data)


def close_position(symbol: str, side: int, vol: float, price: float, position_id: int,
                   order_type: int = 5, open_type: int = 1):
    data = {
        "symbol": symbol, "side": side, "vol": vol, "price": price,
        "type": order_type, "openType": open_type, "positionId": position_id,
    }
    return _post("/private/order/submit", data)


def set_leverage(symbol: str, leverage: int, open_type: int = 1, position_type: int = 1):
    data = {
        "symbol": symbol,
        "leverage": leverage,
        "openType": open_type,
        "positionType": position_type,
    }
    return _post("/private/position/change_leverage", data)


def cancel_all_orders(symbol: str = None):
    data = {"symbol": symbol} if symbol else {}
    return _post("/private/order/cancel_all", data)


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
            pass  # skip one bad contract, don't break the batch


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
    raw = _get("/contract/depth", {"symbol": symbol, "limit": limit})
    if "data" in raw:
        return raw["data"]
    return raw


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
