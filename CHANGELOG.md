# Changelog

Цей файл описує поточну реалізацію проєкту в робочому каталозі станом на 2026-08-06. Окремі історичні релізи або semantic versions у проєкті не ведуться, тому нижче зафіксовано не лише останню зміну, а повний функціональний стан системи.

## [Unreleased] — поточний стан

### Торгова модель

- Реалізовано крос-біржовий ф’ючерсний arbitrage між Binance Futures і MEXC Futures.
- Для входу використовуються executable prices:
  - LONG edge = Binance bid − MEXC ask;
  - SHORT edge = MEXC bid − Binance ask.
- Last price не є джерелом для фінального entry decision.
- Для кожної пари підтримується rolling distribution edge із mean, standard deviation, dynamic threshold і Z-Score.
- Dynamic threshold збільшується разом із волатильністю.
- Мінімальна базова умова сигналу — щонайменше 30 samples, Z-Score від 2.5; обидва параметри змінюються налаштуваннями.
- Сигнал має пройти підтвердження двома послідовними пакетами Binance depth.
- Toxic-flow confirmation вимагає sweep щонайменше двох reference-book levels і не менше 1000 USDT реальної видимої глибини.
- Для розрахунку входу використовується MEXC WebSocket order book, зібраний з snapshot/top update та incremental depth updates.
- Incremental updates відкидаються при некоректній послідовності версій; order book будується з рівнів ask/bid і очищається при stale/reconnect.
- Торгові рішення приймаються лише за свіжими WebSocket book/price даними; REST order book fallback заборонений для live та realistic Paper.
- Live signal dispatcher має polling interval 20 ms; окремо вимірюються signal dispatch latency та network order latency.

### Ринкові WebSocket-и

- Binance Futures stream підписується на bookTicker/depth для активних USDT-символів.
- MEXC market stream підписується на ticker/top depth та incremental depth.
- MEXC private stream отримує login/filter events для:
  - позицій;
  - orders;
  - deals/fills;
  - account asset/balance.
- Private REST використовується для bootstrap, recovery, contract metadata, submit/cancel/close і перевірки відкритих позицій.
- Є freshness checks і stale-symbol очищення; stale market data не може відкрити нову позицію.
- Реалізовані ping/pong, heartbeat, reconnect і diagnostics стану stream-ів.
- Для HTTP/WebSocket використовується спільний `BotSession` із DNS cache, timeout і connector limit.

### Entry preflight і sizing

- Спочатку визначається target notional на основі account equity, `margin_fraction`, leverage та `max_margin_usdt`.
- Leverage обмежується одночасно `target_leverage` і `maxLeverage` конкретного MEXC-контракту.
- Volume розраховується через contractSize, current price, minVol і volScale.
- Кінцевий volume обмежується 65% свіжої видимої MEXC depth.
- Preflight проходить до 20 рівнів стакана та розраховує weighted average fill price.
- Limit price входу обмежується найгіршою ціною рівня, який буде спожито preflight-симуляцією.
- Якщо slippage з’їдає понад 35% очікуваного edge, entry відхиляється.
- MEXC spread понад 0.09% блокує entry.
- Ордер із notional менше 5 USDT не надсилається.
- Real entry надсилається як FOK limit order із cross/open type та leverage.
- Для private request використовується WEB token, MEXC nonce/sign headers, browser headers, `curl_cffi` Chrome 120 impersonation і cookies із `MEXC_COOKIE`/`MEXC_SESSION_COOKIE`.

### Entry anti-spam і order safety

- Для `(symbol, direction)` існує лише один in-flight entry.
- `_entry_signal_armed` блокує повторне надсилання в межах тієї самої divergence episode.
- Після reject signal re-arm тільки коли edge падає нижче 50% trigger і знову перетинає trigger.
- Entry і exit ділять exchange-wide submit rate limiter.
- Поточні safety defaults: максимум 4 submit attempts/minute, close retry cooldown 5 секунд, session successful-order limit 12000, hourly successful-order limit із `settings.json`.
- MEXC response code 10014 створює 60-секундну загальну submit pause і 900-секундну entry pause.
- Protective close може бути дозволений після короткої 60-секундної паузи, навіть якщо нові entry ще заборонені.
- До submit перевіряються trading pause, daily trade limit, open-position limit, order budget, fresh book, spread, minimum order і account risk cap.

### Exit і real persistence

- Після real entry core одразу ставить limit close TP на сторону reference exchange.
- TP price округлюється до MEXC tick size і не може бути гіршою за мінімальний один tick від entry.
- Невдале встановлення TP запускає flatten unprotected entry.
- Convergence exit скасовує конкретний TP; при проблемі cancellation використовується cancel-all для символу.
- Market close надсилається через MEXC close-position order type.
- Exit перевіряє фактичну відкриту позицію через private state/REST recovery, а не довіряє лише локальному кешу.
- Hard time-stop clamp: мінімум 3 секунди, максимум 5 секунд, default 4 секунди.
- Failed automatic close не повторюється швидше 5 секунд для того самого символу.
- Після close position локальний scanner отримує random pause 15–20 секунд.
- Real closed trades записуються у PostgreSQL `closed_trades`.
- Зберігаються entry/exit prices, volume, PnL, PnL percent, reason, timestamps, Binance bid/ask, MEXC bid/ask і quantities, intended exit та entry/exit/total fees.
- `fee_kill_switch` зупиняє live trading при небезпечній fee-ситуації та може ініціювати захисне закриття.

### Основний Paper Trading

- Початковий balance — 20 USDT.
- Paper споживає ті самі confirmed live signals і ті самі свіжі executable books, що й real logic.
- Paper entry створюється як віртуальний REST request із випадковою latency 0.3–0.5 секунди.
- Price stream не блокується під час очікування virtual REST response.
- FOK entry перевіряється після latency проти нового актуального MEXC book; при зміні ціни або недостатній depth request rejected.
- Entry fill використовує multi-level VWAP.
- Protective TP є відкладеним virtual limit event і використовує maker fee.
- Convergence та emergency time-stop надсилають virtual close, який заповнюється за протилежною стороною стакана й використовує taker fee.
- Перевіряються available margin, actual rounded notional, contract size, min volume, leverage, fees та liquidation price.
- При liquidation price position закривається з reason `liquidation`.
- Відкриті позиції переживають перезапуск core через JSON persistence.
- Balance, margin used, equity, total trades, wins/losses, open positions і до 1000 останніх trades записуються в JSON.
- Кожне збереження також оновлює CSV.
- Paper account може дублювати завершені trade у PostgreSQL `paper_trades`.

### Paper2

- Paper2 зберігає окремий account, counters, pending state, список монет і trade history.
- Використовує стандартну spread strategy з окремим `stop_against_pct=0.1%`.
- Має optimizer за останніми 40 trades.
- Candidate rating має minimum 6 trades.
- Auto-ban спрацьовує після stop streak 3, stop rate 25% або loss PnL `-1 USDT`.
- Ban триває 45 хвилин.
- Strong pair визначається winrate від 60% та PnL від 1 USDT; для неї дозволений margin multiplier 1.5.
- Weak pair використовує multiplier 0.5.
- Максимальна Paper2 margin — 18 USDT.
- Угода зберігається в JSON/CSV і PostgreSQL `paper2_trades`, включно з `stop_against_pct`.

### Paper3

- Paper3 зберігає окремий account/history/config і працює як експериментальний режим.
- `stop_against_pct=0.12%`.
- Мінімальна сила сигналу — 1.2 від базового threshold.
- TAO дозволений лише в SHORT.
- Після stop для пари створюється 300-секундний cooldown.
- Margin multipliers: ADA 1.5, GRAM 0.5, SOL 0.5, TAO 0.5.
- Для ADA увімкнено trailing: старт на +0.15%, giveback 0.05% від peak.
- Максимальна margin — 18 USDT.
- Угода зберігається в JSON/CSV і PostgreSQL `paper3_trades`, включно з `stop_against_pct`.

### Runtime core та Redis

- `live_trading_core.py` працює як окремий asyncio process, який запускається dashboard.
- Core має командний loop із polling Redis кожні 0.2 секунди.
- Команди: pause/resume/stop, paper start/stop/reset, paper2 start/stop/reset, paper3 start/stop/reset.
- Market updater, fast signal loop, fast position guard, private state sync та cache updater працюють як окремі async tasks/threads.
- Fast signal loop реагує на market update event, обробляє pending paper REST orders і не запускає паралельні trade tasks для одного циклу.
- Максимум одночасно відкритих позицій — 2.
- Live state публікується в Redis з TTL 5 секунд.
- Dashboard commands публікуються в Redis з TTL 30 секунд.
- PID зберігається в `live_trading_core.pid`; dashboard виявляє orphan core процеси та прибирає їх при stop/shutdown.
- Redis compose використовує Redis 7.2 Alpine, AOF і host port 6381.

### FastAPI dashboard

- `web_dashboard.py` обслуговує UI на port 5000.
- При startup виконується `db.init_db_async()`; при недоступній базі dashboard продовжує працювати з fallback.
- `/api/live` читає Redis state, додає process status і коректно відрізняє running, paused та stopped.
- Якщо Redis/core недоступні, paper state читається з durable JSON із fallback balance/equity/margin/history.
- Dashboard дозволяє:
  - start/resume та pause real;
  - emergency stop core;
  - start/stop/reset Paper, Paper2 і Paper3;
  - перегляд real/Paper/Paper2/Paper3 positions, metrics, pending/recent orders і history;
  - редагування trading coin lists;
  - редагування real і основних Paper settings;
  - перегляд WebSocket diagnostics, fee-kill status, counters та auto-ban state;
  - експорт real history у CSV.
- Пряме real close з dashboard заблоковано: endpoint повертає пояснення, що close контролює core із safety checks.
- Dashboard UI має окремі вкладки Real Trading, Paper Trading, Paper2 Bot, Paper3 Bot та 0-Fee Coins.

### PostgreSQL і схеми

- `db.py` створює/оновлює tables:
  - `closed_trades` для real;
  - `paper_trades` для основного Paper;
  - `paper2_trades` для Paper2;
  - `paper3_trades` для Paper3.
- Ініціалізація додає відсутні колонки через `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`.
- DB layer має sync та async wrappers через `asyncio.to_thread`.
- History queries повертають обмежену кількість останніх угод і використовуються dashboard API.
- Якщо PostgreSQL відсутній, помилки логуються, а локальні Paper JSON/CSV залишаються основним fallback для state.

### Конфігурація поточного стану

Поточний `settings.json` містить:

```json
{
  "margin_fraction": 0.5,
  "target_leverage": 50,
  "max_trades_per_day": 5000,
  "fee_kill_switch": true,
  "stale_timeout_sec": 60,
  "session_order_limit": 12000,
  "max_orders_per_hour": 360,
  "max_margin_usdt": 12,
  "manual_position_value_enabled": false,
  "manual_position_value_usdt": 40,
  "use_paper2_preset_for_real": true,
  "fetch_trade_coins_only": true
}
```

`trading_coins.json` наразі порожній (`[]`). Paper2 і Paper3 мають окремі активні списки монет у `logs_paper_bot/`.

### Тести

- `test_entry_spam_guard.py` перевіряє depth sizing, minimum order, signal re-arm, close retry, code 10014, dynamic Z-Score, toxic-flow, slippage, time-stop і TP order.
- `test_paper_trading.py` перевіряє contract PnL/fees, margin, restart persistence, latency-aware FOK, time-stop VWAP і WebSocket-only depth.
- `test_web_dashboard.py` перевіряє dashboard fallback без Redis і без paper file.
- Поточний запуск `python -m unittest discover -v`: 20 тестів, усі успішні.

### Файли запуску та інфраструктура

- `requirements.txt` містить aiohttp, curl_cffi, httpx, orjson, redis, websockets, FastAPI, uvicorn, dotenv і psycopg2.
- `docker-compose.redis.yml` запускає локальний Redis.
- `start_dashboard.cmd` переходить у корінь проєкту й запускає `web_dashboard.py`; у разі помилки залишає консоль відкритою.
- `STRATEGY.md` містить короткий опис live strategy/data flow.

