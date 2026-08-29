# MEXC Futures Bot Flip

Арбітражний бот для ф’ючерсів, який порівнює виконувані ціни та глибину стаканів Binance Futures і MEXC Futures. Проєкт підтримує реальну торгівлю на MEXC, latency-aware Paper Trading, два експериментальні paper-режими, автоматичне керування позиціями та вебдашборд.

> Увага: live-режим надсилає реальні ордери на MEXC. Перед увімкненням перевірте ключі, список монет, ліміти, комісії та правила біржі. Paper Trading не є гарантією результатів реальної торгівлі.

## Можливості

- отримання market data через WebSocket із Binance Futures і MEXC Futures;
- використання bid/ask і multi-level order book замість last price;
- пошук крос-біржової різниці для напрямків LONG і SHORT;
- rolling Z-Score, динамічний поріг, перевірка волатильності та toxic-flow confirmation;
- preflight-симуляція VWAP за кількома рівнями стакана та контроль очікуваного slippage;
- live FOK limit entry, захисний limit take-profit і market close;
- Paper Trading із тією самою підтвердженою live-сигнальною логікою, затримкою REST і симуляцією виконання за актуальним стаканом;
- окремі Paper2 і Paper3 стратегії з власними балансами, монетами, історією та правилами виходу;
- ліміти позицій, маржі, угод і submit-спроб, anti-spam guard та fee kill switch;
- відновлення paper-позицій після перезапуску;
- збереження real-історії в PostgreSQL і paper-історії у JSON/CSV та PostgreSQL;
- вебдашборд для перегляду стану, керування режимами, монетами й налаштуваннями та експорту історії в CSV.

## Як працює стратегія

### Вхід

Для кожної монети бот розраховує виконувану різницю:

- LONG: `Binance bid - MEXC ask` — купівля на MEXC і очікування зближення ціни;
- SHORT: `MEXC bid - Binance ask` — продаж на MEXC і очікування зближення ціни.

Сигнал допускається лише після всіх перевірок:

1. Дані Binance та MEXC свіжі. Для торгового рішення REST ticker fallback не використовується.
2. Різниця перевищує базовий і динамічний поріг; поріг розширюється зі зростанням волатильності.
3. Сигнал має достатній Z-Score і підтверджений двома послідовними пакетами Binance depth.
4. Toxic-flow перевірка бачить sweep щонайменше двох рівнів reference order book і достатню видиму глибину.
5. Стакан MEXC має допустимий spread, достатній обсяг і не перевищує ліміти ризику.
6. Preflight проходить multi-level VWAP та перевірку, що slippage не забирає занадто велику частину edge.
7. Розрахований обсяг округлено за контрактними правилами MEXC і він не менший за мінімальну вартість ордера 5 USDT.

Розмір входу береться з equity і margin risk cap. За замовчуванням використовується до 50% equity як база розрахунку та максимум 12 USDT маржі; фактичні обмеження додатково задаються `settings.json`. Фінальний обсяг обмежено 65% свіжої видимої глибини MEXC.

### Вихід

- Після успішного live-входу одразу ставиться захисний limit close за ціною reference-біржі.
- Якщо захисний ордер не вдалося поставити, позиція примусово закривається.
- При convergence спочатку скасовується TP, потім надсилається market close.
- Hard time-stop має діапазон 3–5 секунд і за замовчуванням дорівнює 4 секундам. Він працює навіть за відсутності свіжих market data.
- Після успішного закриття автоматичний скан монети призупиняється на випадкові 15–20 секунд.
- У paper-режимі захисний TP використовує maker fee, а convergence/time-stop close споживає протилежну сторону стакана та використовує taker fee.

### Захист від дублювання та перевантаження

- Для однієї монети й напрямку одночасно дозволено лише один entry request.
- Одна divergence episode дає лише одну submit-спробу — незалежно від того, чи ордер успішний, відхилений або завершився мережевою помилкою.
- Сигнал re-arm відбувається після падіння edge нижче 50% trigger і нового перетину trigger.
- Entry та exit використовують спільний exchange-wide limiter: за поточними налаштуваннями не більше 4 submit-спроб за хвилину та 360 успішних ордерів за годину.
- Невдале автоматичне закриття тієї самої монети повторюється не раніше ніж через 5 секунд.
- Відповідь MEXC code `10014` ставить усі submit на коротку паузу 60 секунд, а нові входи — на 15 хвилин; protective close може відновитися після короткої паузи.
- За `fee_kill_switch=true` аномалія комісій вимикає live-торгівлю та, за потреби, закриває позиції.

## Режими роботи

### Real Trading

Реальний режим торгує на MEXC через private REST із browser-like `curl_cffi` session, WEB token, browser headers і, за потреби, cookies. Стан ордерів, fills, позицій та account asset надходить через private MEXC WebSocket. Private REST використовується для bootstrap, submit/cancel/close та recovery.

Позиції real зберігаються в PostgreSQL після завершення. У записі зберігаються entry/exit, обсяг, PnL, причина виходу, обидві сторони обох стаканів, intended exit, комісії та timestamps.

### Paper Trading

Основний Paper стартує з балансом 20 USDT і не надсилає біржових ордерів. Він використовує:

- ті самі підтверджені WebSocket-сигнали та свіжі executable Binance/MEXC books;
- видиму multi-level MEXC VWAP для входу та виходу;
- віртуальну REST latency 0,3–0,5 секунди без блокування потоку цін;
- FOK-логіку: відкладений entry заповнюється або відхиляється за актуальним стаканом;
- контрактний розмір, округлення volume, leverage, entry/exit fees, liquidation check і net PnL;
- збереження відкритих позицій після перезапуску core.

Paper account зберігається у `logs_paper_bot/paper_trades.json`, CSV — у `logs_paper_bot/paper_trades.csv`. Paper також пише завершені угоди в PostgreSQL, якщо база доступна.

### Paper2

Paper2 — окрема експериментальна стратегія з власним account/history та списком монет. Поточні параметри:

- `stop_against_pct=0.1%`;
- optimizer на останніх 40 угодах;
- автоматичний ban пари після трьох stop-подій, stop rate від 25% або PnL нижче `-1 USDT`;
- тривалість ban — 45 хвилин;
- сильні пари можуть отримати multiplier маржі 1.5, слабкі — 0.5;
- максимальна маржа режиму — 18 USDT.

Дані Paper2: `logs_paper_bot/paper2_trades.json`, `paper2_trades.csv`, `paper2_trading_coins.json` та PostgreSQL table `paper2_trades`.

### Paper3

Paper3 — окремий експериментальний режим:

- `stop_against_pct=0.12%`;
- мінімальна сила сигналу `1.2`;
- TAO дозволений лише в SHORT;
- cooldown після stop — 300 секунд;
- індивідуальні multiplier маржі для ADA, GRAM, SOL та TAO;
- для ADA: trailing стартує після прибутку 0.15% і закриває позицію після giveback 0.05%;
- максимальна маржа режиму — 18 USDT.

Дані Paper3: `logs_paper_bot/paper3_trades.json`, `paper3_trades.csv`, `paper3_trading_coins.json` та PostgreSQL table `paper3_trades`.

## Архітектура

| Компонент | Призначення |
|---|---|
| `live_trading_core.py` | Основний процес: WebSocket-и, сигнали, real execution, Paper/Paper2/Paper3, guard-и та Redis state. |
| `web_dashboard.py` | FastAPI dashboard/process controller на `http://localhost:5000`. |
| `templates/live_dashboard.html` | UI дашборда, графіки, таблиці, модальні вікна та керування режимами. |
| `api/mexc.py` | Публічний/private MEXC REST, auth headers/signature, контракти, обсяг, стакан, ордери та позиції. |
| `bot/paper_trading.py` | Paper account, position model, fees, liquidation, PnL, JSON/CSV persistence. |
| `db.py` | PostgreSQL schema, migrations для нових колонок, збереження та читання історії. |
| `bot_session.py` | Спільні aiohttp sessions для HTTP/WebSocket у межах event loop. |
| `settings.json` | Активні real та спільні runtime-налаштування. |
| `trading_coins.json` | Allow-list монет; порожній список означає відсутність фільтра. |
| `logs_paper_bot/` | Paper-файли, CSV та логи. |
| `docker-compose.redis.yml` | Redis 7.2 з AOF persistence на локальному порту `6381`. |

Потік даних виглядає так:

```text
Binance Futures WebSocket ─┐
                            ├─> order books -> signal/Z-Score -> risk/preflight
MEXC Futures WebSocket ────┘                                  ├─> Real MEXC orders
                                                               ├─> Paper execution
MEXC private WebSocket ──> positions/orders/fills/account ────┘
                                      │
                                      └─> Redis live state -> FastAPI dashboard
```

## Встановлення та запуск

### 1. Залежності

Потрібні Python 3.10+ із залежностями з `requirements.txt`, локальний Redis і PostgreSQL для повної функціональності історії.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
docker compose -f docker-compose.redis.yml up -d
```

Redis у compose доступний як `redis://127.0.0.1:6381/0`.

### 2. `.env`

Створіть `.env` у корені проєкту. Секрети не додавайте до Git.

Обов’язкові для live/private API:

```dotenv
WEB_TOKEN=...
```

Також код розпізнає `MEXC_WEB_TOKEN` або `MEXC_AUTH_TOKEN` як fallback для WEB token. Для PostgreSQL і Redis використовуйте:

```dotenv
DB_HOST=127.0.0.1
DB_PORT=5432
DB_NAME=...
DB_USER=...
DB_PASSWORD=...
REDIS_URL=redis://127.0.0.1:6381/0
```

Додаткові змінні:

- `MEXC_API_KEY`, `MEXC_SECRET_KEY`, `MEXC_DEMO` — сумісні налаштування MEXC;
- `MEXC_COOKIE` або `MEXC_SESSION_COOKIE` — browser session cookies для private browser-like requests;
- `MEXC_BROWSER_IMPERSONATE` — профіль `curl_cffi`, за замовчуванням `chrome120`;
- `MEXC_REQUEST_JOURNAL` — журнал private request latency/response metadata, за замовчуванням увімкнений;
- `REDIS_LIVE_STATE_KEY`, `REDIS_CORE_COMMAND_KEY` — ключі обміну state/commands;
- `DASHBOARD_OPEN_BROWSER` — автоматично відкрити браузер під час старту dashboard;
- `CONTRACT_CACHE_TTL`, `ORDERBOOK_CACHE_TTL` — TTL кешів REST-даних;
- `WS_CHANNEL_IDLE_TIMEOUT` — timeout idle channel MEXC WebSocket.

### 3. Монети та налаштування

Відредагуйте `trading_coins.json`, наприклад:

```json
["GRAM", "ASTER", "TAO", "BCH"]
```

Або залиште `[]`, щоб не обмежуватися цим allow-list. Paper2 і Paper3 мають окремі файли списків у `logs_paper_bot/`.

Поточний `settings.json`:

| Ключ | Поточне значення | Значення |
|---|---:|---|
| `margin_fraction` | `0.5` | Частка equity для розрахунку ризикової маржі. |
| `target_leverage` | `50` | Цільове cross leverage, обмежується контрактом MEXC. |
| `max_trades_per_day` | `5000` | Ліміт нових угод за UTC-добу. |
| `fee_kill_switch` | `true` | Вимкнення торгівлі при проблемі з комісіями. |
| `stale_timeout_sec` | `60` | Загальний timeout старих даних/позицій. |
| `session_order_limit` | `12000` | Ліміт успішних real orders за сесію. |
| `max_orders_per_hour` | `360` | Ліміт успішних orders за годину. |
| `max_margin_usdt` | `12` | Максимальна маржа однієї позиції. |
| `manual_position_value_enabled` | `false` | Увімкнення фіксованої вартості позиції. |
| `manual_position_value_usdt` | `40` | Бажана вартість позиції, додатково обмежується risk cap. |
| `use_paper2_preset_for_real` | `true` | Використання preset Paper2 для real strategy. |
| `fetch_trade_coins_only` | `true` | Обмеження market subscriptions активними торговими монетами. |

Дашборд також керує параметрами Z-Score, toxic-flow, preflight і time-stop; відсутні в JSON ключі доповнюються внутрішніми defaults core.

### 4. Запуск dashboard

```powershell
python web_dashboard.py
```

Або у Windows:

```text
start_dashboard.cmd
```

Відкрийте [http://localhost:5000](http://localhost:5000). Dashboard запускає окремий `live_trading_core.py`, записує PID у `live_trading_core.pid`, відправляє команди через Redis і зупиняє core під час завершення.

Кнопка **Start Trading** запускає/resume real-режим. Кнопки **Start Paper**, **Start Paper2** і **Start Paper3** запускають відповідні симуляції; для paper core стартує без автоматичного real trading.

## Dashboard та API

Dashboard показує real account, позиції, PnL, угоди, ліміти, order/pending state, WebSocket diagnostics, Paper/Paper2/Paper3 balances, позиції та історію. Доступні керуючі дії — start/stop, emergency stop, reset paper account, зміна списків монет і налаштувань, очищення внутрішніх ban/cooldown станів.

Основні endpoints:

| Метод | Endpoint | Призначення |
|---|---|---|
| `GET` | `/` | HTML dashboard. |
| `GET` | `/api/live` | Поточний state core/dashboard. |
| `POST` | `/api/trading/start` | Запуск або resume real trading. |
| `POST` | `/api/trading/stop` | Pause real trading без зупинки core. |
| `POST` | `/api/emergency_stop` | Примусова зупинка core-процесу. |
| `GET` | `/api/trade_history` | Real history. |
| `GET` | `/api/paper/db_history` | Основний Paper history з PostgreSQL. |
| `GET` | `/api/paper2/history` | Paper2 history. |
| `GET` | `/api/paper3/history` | Paper3 history. |
| `GET/POST` | `/api/trading_coins` | Real/primary Paper allow-list. |
| `GET/POST` | `/api/paper2/trading_coins` | Paper2 allow-list. |
| `GET/POST` | `/api/paper3/trading_coins` | Paper3 allow-list. |
| `GET/POST` | `/api/settings` | Real settings. |
| `GET/POST` | `/api/paper/settings` | Primary Paper settings. |
| `POST` | `/api/paper/start|stop|reset` | Керування основним Paper. |
| `POST` | `/api/paper2/start|stop|reset` | Керування Paper2. |
| `POST` | `/api/paper3/start|stop|reset` | Керування Paper3. |
| `GET` | `/api/trades/csv` | CSV real history. |

Endpoint `/api/close_position` навмисно не закриває real-позицію напряму: закриття належить `live_trading_core`, де застосовуються всі safety checks. Аналогічно `/api/bans/clear` є stub для UI; фактичне очищення відправляється core-командою.

## Зберігання даних

- `settings.json` і `trading_coins.json` — runtime-конфігурація.
- `logs_paper_bot/paper_settings.json` — налаштування основного Paper.
- `logs_paper_bot/*_trades.json` — balance, open positions, counters і остання paper history.
- `logs_paper_bot/*_trades.csv` — плоский експорт paper угод із fees, PnL, причиною та часом утримання.
- PostgreSQL tables `closed_trades`, `paper_trades`, `paper2_trades`, `paper3_trades` — історія для dashboard та аналізу.
- Redis key live state має TTL 5 секунд у core; якщо core/Redis недоступні, dashboard піднімає fallback state, а paper account читає durable JSON.
- `logs_paper_bot/bot.log` — application log.

## Тестування

```powershell
python -m unittest discover -v
```

Поточний набір перевіряє 20 сценаріїв: paper PnL та fees, відновлення позицій, VWAP/FOK latency, WebSocket depth merge, відсутність REST fallback для trading order book, anti-spam, rate limits, code 10014, dynamic Z-Score, toxic-flow confirmation, slippage, time-stop, TP submit і dashboard fallback без Redis.

## Обмеження та операційні зауваження

- Це single-process strategy core із dashboard controller; для одного робочого каталогу не запускайте кілька dashboard/core незалежно.
- Для real trading потрібен дійсний `WEB_TOKEN`; без нього public market data можуть працювати, але private state та orders — ні.
- Відмова або застаріння WebSocket даних блокує нові торгові рішення; hard time-stop залишається окремим safety path.
- Відсутність Redis погіршує IPC/state dashboard, а відсутність PostgreSQL вимикає DB history; локальні paper JSON/CSV можуть залишатися доступними.
- Перед live запуском перевірте, що контрактні metadata, fee rates, min volume та max leverage коректно завантажилися з MEXC.

