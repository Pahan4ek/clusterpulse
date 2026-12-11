# clusterpulse

Живой скорер риска ловушек для запусков pump.fun (Solana): поток Solami Mirage → признаки за 10 с → модель → красные алерты в Telegram + funding-check. Подробности — README.md.

## Старт сессии
1. Прочитай ROADMAP.md и GOTCHAS.md (короткие).
2. DECISIONS.md целиком не читай — открывай нужную запись, когда трогаешь эту область.
3. CHANGELOG.md не читай, только дописывай.

## Конец задачи
- CHANGELOG.md: одна строка сверху текущей даты.
- ROADMAP.md: обнови "Где сейчас" и "Следующий шаг".
- Неочевидное решение или отказ от варианта → DECISIONS.md. Грабли → GOTCHAS.md.
- Не плоди новые md-файлы без просьбы.

## Команды
- Установка: `pip install -r requirements.txt` (проверено). Для `retro/`: `requirements-retro.txt` (pandas, numpy, scikit-learn) — не проверялось.
- Тесты (офлайн, без ключей; ровно то, что гоняет CI `.github/workflows/tests.yml`; проверено, все проходят):
  `for t in tests/test_live.py tests/test_mirage.py tests/test_funding.py tests/test_funding_check.py; do python $t; done`
  Это скрипты, а не pytest: `pytest` соберёт 0 тестов.
- Не проверено без ключей и данных: `python live_scorer.py` (нужен `SOLAMI_API_KEY` или Helius/`WS_URL`), `tools/solami_check.py`, `tools/funding_check.py <mint>` (RPC), `retro/*` (`DUNE_API_KEY`), `live_report.py` (нужен `live.db`), `devdb.sqlite` (`python -m live.devdb --seed` ждёт `dune_out/census_*`).
- Ключи — в `.env` (шаблон `.env.example`).

## Структура
`live_scorer.py` — стрим, таймеры, алерты, SQLite. `live/` — mirage (декод protobuf), pump_events, state (признаки), model (инференс без sklearn), devdb, funding. `retro/` — Dune SQL и обучение. `model/` — модель и бэктест. `tools/`, `scripts/` (Windows .bat), `deploy/` (systemd), `legacy/` и `docs/archive/` — старьё, не опора.

## Правила
- Признаки в `live/state.py` должны совпадать с `retro/census.sql`: правишь одно — правь другое и переобучай модель.
- Перед правкой кода под Solana/Solami/Helius/Dune API сверяйся с текущей докой, не с памятью.
- Новый тест — самодостаточный: без ключей, RPC и локальных файлов (`dune_out/`, `raw_sample.jsonl`).
- Не коммить `.env`, `live.db`, `devdb.sqlite`, `dune_out/`, `raw*.jsonl`, `logs/`.
- README не переписывай, правь только явные ошибки.
