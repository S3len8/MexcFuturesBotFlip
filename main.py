from mexc_client import get_ticker, get_account_asset
from arbitrage_bot import run


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "check":
        ticker = get_ticker("BTC_USDT")
        print(f"BTC price: {ticker['data']['lastPrice']}")
        asset = get_account_asset()
        print(f"USDT balance: {asset['data']['availableBalance']}")
    else:
        run()
