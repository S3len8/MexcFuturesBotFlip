COINS = [
    "BTC",
    "ETH",
    "BNB",
    "SOL",
    "XRP",
    "ADA",
    "DOGE",
    "TRX",
    "LINK",
    "AVAX",
    "DOT",
    "MATIC",
    "LTC",
    "BCH",
    "ATOM",
    "TAO",
    "ASTR",
    "TON",
]


def binance_symbol(name: str) -> str:
    return name + "USDT"


def mexc_symbol(name: str) -> str:
    return name + "_USDT"
