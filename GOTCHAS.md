# Gotchas — симптом → причина → как обходить

- `pytest` собирает 0 тестов → `tests/*.py` — скрипты → `python tests/test_x.py`.
- test_mirage пишет "raw_sample.jsonl нет" → запись потока только локально → прошла лишь синтетика, это не полная проверка.
- Нет `devdb.sqlite` → скорер стартует, но история девов пуста → `python -m live.devdb --seed` (нужен `dune_out/census_*`).
- Нет `dune_out/cex_solana.csv.gz` → биржи не распознаются, хаб = только 1000+ tx за сутки.
- Windows: stdout переключается на utf-8 в коде, в .bat `chcp 65001`; закрытие окна = SIGBREAK → превращается в KeyboardInterrupt, чтобы записать исходы.
- SQLite в WAL (`live.db`, `devdb.sqlite`): рядом `-wal`/`-shm`, копируй базу вместе с ними.
- Ключ Solami в ошибках режется по `api_key=`; не логируй URL целиком.
- Dune: бюджет кредитов на запуск (`retro/dq.py`), упёрлись → отказ до `--budget-extend`.
- `legacy/` и `docs/archive/` устарели (латентность, архитектура) — не опора.
