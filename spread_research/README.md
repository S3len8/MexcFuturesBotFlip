# Дослідження спреду GRAM: Binance ↔ MEXC

Незалежний скрипт завантажує історичні свічки perpetual-ф'ючерсів `GRAMUSDT` з Binance та
`GRAM_USDT` з MEXC, синхронізує їх за UTC і будує часовий ряд спреду.

Спред для статистики: `100 × ln(MEXC close / Binance close)`. Додатково CSV містить звичайну
відсоткову різницю `100 × (MEXC / Binance − 1)`.

## Запуск

З кореня проєкту:

```powershell
python spread_research/analyze_gram_spread.py --days 30 --interval 5m
```

Довший період та явні комісії:

```powershell
python spread_research/analyze_gram_spread.py --days 90 --interval 15m --fee-per-leg 0.05
```

Або конкретний UTC-діапазон:

```powershell
python spread_research/analyze_gram_spread.py --start 2026-06-01 --end 2026-07-01 --interval 5m
```

Режим, де Binance є лише джерелом сигналу, а угода без комісії відкривається тільки на MEXC
від абсолютного спреду `0.12%`:

```powershell
python spread_research/analyze_gram_spread.py --days 30 --interval 5m --mexc-only --entry-pct 0.12
```

Результати з'являться в `spread_research/output/`:

- `gram_spread.csv` — синхронізовані ціни й спред для кожної свічки;
- `report.json` — розподіл спреду та порівняння рівнів входу від 0.75σ до 3σ.

`best_in_sample` — найкращий історичний результат серед варіантів, які дали щонайменше п'ять
угод. Модель входить проти відхилення спреду, виходить на його середньому або після
`--max-hold-bars`, і віднімає чотири комісії: два плеча при вході та два при виході.

Це дослідницький результат на тій самій вибірці, а не готовий сигнал для реальної торгівлі.
Перед використанням треба перевірити результат на окремому періоді, додати funding, slippage
і фактичні комісії вашого акаунта.

## Стратегія з фіксованим входом 0.12%

Окремий часовий backtest асиметричних правил LONG/SHORT:

```powershell
python spread_research/strategy_012.py
```

Перші 70% історії вважаються тренувальними, останні 30% — незалежною часовою перевіркою.
Звіт зберігається у `spread_research/output/strategy_012_report.json`.
