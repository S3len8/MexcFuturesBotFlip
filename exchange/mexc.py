import os
import requests
import time
from dotenv import load_dotenv

load_dotenv()

AUTH_TOKEN = os.getenv("MEXC_AUTH_TOKEN", "")
BASE_URL = "https://futures.mexc.com"

HEADERS = {
    "Authorization": AUTH_TOKEN,
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "x-mexc-token": AUTH_TOKEN
}

def is_auth_configured():
    return AUTH_TOKEN.startswith("WEB")

def _request(method, path, params=None, json_data=None):
    url = f"{BASE_URL}{path}"
    try:
        response = requests.request(method, url, params=params, json=json_data, headers=HEADERS, timeout=10)
        return response.json()
    except Exception as e:
        print(f"[MEXC API Error] {e}")
        return {"success": False, "code": 500, "message": str(e)}

def get_ticker(symbol: str):
    url = f"https://contract.mexc.com/api/v1/contract/ticker?symbol={symbol}"
    r = requests.get(url, timeout=5).json()
    return r

def get_all_tickers():
    url = "https://contract.mexc.com/api/v1/contract/ticker"
    r = requests.get(url, timeout=5).json()
    if r.get("success"):
        return {item["symbol"].replace("_USDT", ""): float(item["lastPrice"]) for item in r["data"]}
    return {}

def get_account_asset():
    return _request("GET", "/api/v1/private/account/asset/USDT")

def get_open_positions():
    return _request("GET", "/api/v1/private/position/open_positions")

def get_zero_fee_symbols():
    url = "https://contract.mexc.com/api/v1/contract/detail"
    r = requests.get(url, timeout=5).json()
    if r.get("success"):
        return [item["symbol"] for item in r["data"] if item["quoteCoin"] == "USDT"]
    return []

def get_orderbook_summary(symbol: str):
    url = f"https://contract.mexc.com/api/v1/contract/depth/{symbol}"
    r = requests.get(url, timeout=5).json()
    if r.get("success") and r.get("data"):
        d = r["data"]
        bid = float(d["bids"][0][0]) if d["bids"] else 0
        ask = float(d["asks"][0][0]) if d["asks"] else 0
        spread = ask - bid
        return {
            "bid": bid, "ask": ask,
            "spread_pct": (spread / bid * 100) if bid > 0 else 0,
            "spread_amount": spread
        }
    return None

MEXC_DEMO = False
