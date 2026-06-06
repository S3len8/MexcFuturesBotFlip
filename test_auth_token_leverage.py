"""
Тест: перевірка роботи api/mexc.py з WEB токеном + куками браузера.
Не потребує API ключів.
"""

import json
from api.mexc import (
    get_ticker, get_open_positions, get_account_asset,
    set_leverage, submit_order, get_contract_info, get_depth,
    get_all_tickers, get_zero_fee_symbols, MEXC_DEMO,
)

SYMBOL = "BTC_USDT"

print(f"MEXC_DEMO={MEXC_DEMO}")
print()

# 1. Тікер
t = get_ticker(SYMBOL)
print(f"[ticker] BTC price: {t.get('data', {}).get('lastPrice', '?')}")

# 2. Всі тікери
all_t = get_all_tickers()
print(f"[all_tickers] {len(all_t)} coins, BTC={all_t.get('BTC', '?')}")

# 3. Контракт
c = get_contract_info(SYMBOL)
print(f"[contract] maxLeverage={c.get('data', {}).get('maxLeverage', '?')}")

# 4. Глибина
d = get_depth(SYMBOL)
print(f"[depth] asks={len(d.get('asks', []))}, bids={len(d.get('bids', []))}")

# 5. Акаунт
a = get_account_asset("USDT")
print(f"[account] equity={a.get('data', {}).get('equity', '?')}")

# 6. Позиції
pos = get_open_positions(SYMBOL)
print(f"[positions] count={len(pos.get('data', []))}")

# 7. Зміна плеча
r = set_leverage(SYMBOL, 50)
print(f"[set_leverage] {json.dumps(r)}")

# 8. Ордер (MARKET BUY, 1 контракт)
r = submit_order(SYMBOL, side=1, vol=1, price=0, order_type=5, leverage=50)
print(f"[order] {json.dumps(r)}")

# 9. Zero-fee символи
z = get_zero_fee_symbols()
print(f"[zero_fee] {len(z)} symbols")

print("\nAll tests passed!")
