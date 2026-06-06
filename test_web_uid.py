import asyncio
import httpx
import time

# ----------------- НАЛАШТУВАННЯ -----------------
WEB_TOKEN = "WEB546a069e235b5df027ef50d0803c567b23c4cdc447993cb605c2b456169893ef"
SYMBOL = "ADA_USDT"  # На ф'ючерсах MEXC пари зазвичай пишуться через підкреслення
LEVERAGE = 10  # Яке плече встановити (наприклад, 10х)
VOL = 10  # Кількість контрактів (контрактна вартість ADA)
# ------------------------------------------------

# Базові заголовки для імітації браузера
HEADERS = {
    "Authorization": WEB_TOKEN,
    "Content-Type": "application/json",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "X-MEXC-SOURCE": "WEB"
}

BASE_URL = "https://contract.mexc.com/api/v1/private"


async def set_leverage(client: httpx.AsyncClient):
    """Крок 1: Налаштування кредитного плеча"""
    url = f"{BASE_URL}/position/change_leverage"
    payload = {
        "symbol": SYMBOL,
        "leverage": LEVERAGE,
        "openType": 1  # 1 - ізольована маржа, 2 - кросс (може відрізнятися в API)
    }

    print(f"⚙️ Встановлюємо плече {LEVERAGE}x для {SYMBOL}...")
    response = await client.post(url, json=payload, headers=HEADERS)

    if response.status_code == 200 and response.json().get("success", False):
        print("✅ Плече успішно змінено!")
    else:
        print(f"⚠️ Не вдалося змінити плече (можливо, воно вже встановлено). Відповідь: {response.text}")


async def open_position(client: httpx.AsyncClient):
    """Крок 2: Відкриття позиції (Ринковий ордер на покупку / Long)"""
    url = f"{BASE_URL}/order/submit"
    payload = {
        "symbol": SYMBOL,
        "price": 0,  # 0 означає ринковий ордер (Market)
        "vol": VOL,  # Об'єм в контрактах
        "side": 1,  # 1 - Open Long (відкрити лонг), 2 - Open Short
        "type": 5,  # 5 - зазвичай означає ринковий тип ордера (Market)
        "leverage": LEVERAGE
    }

    print(f"🚀 Відкриваємо позицію LONG по {SYMBOL} (Ринковий ордер)...")
    response = await client.post(url, json=payload, headers=HEADERS)
    res_json = response.json()

    if response.status_code == 200 and res_json.get("success", False):
        order_id = res_json.get("data")
        print(f"✅ Позицію відкрито! ID Ордера: {order_id}")
        return order_id
    else:
        print(f"❌ Помилка відкриття позиції: {response.text}")
        return None


async def close_position(client: httpx.AsyncClient):
    """Крок 3: Закриття позиції (Ринковий ордер на продаж / Close Long)"""
    url = f"{BASE_URL}/order/submit"
    payload = {
        "symbol": SYMBOL,
        "price": 0,
        "vol": VOL,
        "side": 3,  # 3 - Close Long (закрити лонг), 4 - Close Short
        "type": 5,
        "leverage": LEVERAGE
    }

    print(f"🛑 Закриваємо позицію по {SYMBOL} (Ринковий ордер)...")
    response = await client.post(url, json=payload, headers=HEADERS)

    if response.status_code == 200 and response.json().get("success", False):
        print("✅ Позицію успішно закрито!")
    else:
        print(f"❌ Помилка закриття позиції: {response.text}")


async def main():
    # Використовуємо один клієнт для швидкості та збереження з'єднання (Keep-Alive)
    async with httpx.AsyncClient(timeout=5.0) as client:
        # 1. Зміна плеча
        await set_leverage(client)

        # 2. Відкриття
        order_id = await open_position(client)

        if order_id:
            # 3. Очікування 15 секунд
            print("⏱️ Очікуємо 15 секунд перед закриттям...")
            await asyncio.sleep(15)

            # 4. Закриття
            await close_position(client)
        else:
            print("🔕 Процес перервано, оскільки ордер не був відкритий.")


if __name__ == "__main__":
    asyncio.run(main())