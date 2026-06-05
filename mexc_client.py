import os
import json
import time
import hashlib
import requests
from dotenv import load_dotenv

load_dotenv()

MEXC_AUTH_TOKEN = os.getenv("MEXC_AUTH_TOKEN")
MEXC_UID = os.getenv("MEXC_UID")
MEXC_DEMO = os.getenv("MEXC_DEMO", "false").lower() == "true"

BASE_URL = "https://futures.testnet.mexc.com/api/v1" if MEXC_DEMO else "https://futures.mexc.com/api/v1"

_session = requests.Session()
_session.headers.update({
    "authorization": MEXC_AUTH_TOKEN,
    "accept": "*/*",
    "accept-language": "en-US,en;q=0.9,ru;q=0.8",
    "content-type": "application/json",
    "origin": "https://www.mexc.com",
    "referer": "https://www.mexc.com/",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
})
if MEXC_UID:
    _session.cookies.set("MEXC-UID", MEXC_UID)

_contract_sizes = {}


def _sign(body: dict) -> tuple[str, str]:
    ts = str(int(time.time() * 1000))
    g = hashlib.md5((MEXC_AUTH_TOKEN + ts).encode()).hexdigest()[7:]
    s = json.dumps(body, separators=(",", ":"))
    sign = hashlib.md5((ts + s + g).encode()).hexdigest()
    return ts, sign


def _get(path: str, params: dict = None):
    r = _session.get(f"{BASE_URL}{path}", params=params)
    if r.status_code == 401:
        raise Exception("Термін дії токена минув. Онови MEXC_AUTH_TOKEN")
    r.raise_for_status()
    return r.json()


def _post(path: str, data: dict = None):
    data = data or {}
    ts, sign = _sign(data)
    _session.headers.update({"x-mxc-nonce": ts, "x-mxc-sign": sign})
    r = _session.post(f"{BASE_URL}{path}", json=data)
    if r.status_code == 401:
        raise Exception("Термін дії токена минув. Онови MEXC_AUTH_TOKEN")
    r.raise_for_status()
    return r.json()


def get_ticker(symbol: str):
    return _get("/contract/ticker", {"symbol": symbol})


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
        _contract_sizes[c["symbol"]] = {
            "contractSize": float(c["contractSize"]),
            "minVol": float(c.get("minVol", 1)),
            "volScale": int(c.get("volScale", 0)),
            "priceScale": int(c.get("priceScale", 2)),
        }


def get_contract_size(symbol: str) -> dict:
    if not _contract_sizes:
        load_contract_sizes()
    return _contract_sizes.get(symbol, {"contractSize": 1, "minVol": 1, "volScale": 0})


def calc_volume(symbol: str, usdt_amount: float, current_price: float) -> float:
    cs = get_contract_size(symbol)
    raw_vol = usdt_amount / (current_price * cs["contractSize"])
    return max(round(raw_vol, cs["volScale"]), cs["minVol"])
