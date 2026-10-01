# ДЗ3 — nvtukhlin — Администрирование и оптимизация в PostgreSQL

Результаты измерений, планы, проверки и объяснения механизмов — [`report.md`](report.md).
Скриншоты — [`screenshots/`](screenshots/), текстовые выводы — [`evidence/`](evidence/).

## Связь с ДЗ2

Тот же домен и источник — USGS Earthquake Catalog. Но объект оптимизации здесь — не 27-строчная агрегированная витрина `mart.daily_quakes` (для EXPLAIN/индексов/партиций индексировать агрегат бессмысленно), а таблица **уровня факта** `analytics.earthquakes`: одна строка = одно землетрясение. Так ведут себя реальные оптимизации в DWH — на факте, не на уже свёрнутой витрине.

- **Потребитель:** тот же дежурный аналитик сейсмомониторинга из ДЗ2.
- **Бизнес-вопрос:** по выбранной сети (`net`) и диапазону дат — сколько событий, средняя и максимальная магнитуда. Два варианта того же вопроса: за неделю (узкий) и за весь 3-летний срез (широкий).
- **Гранулярность факта:** одна строка = одно землетрясение (`type = 'earthquake'`), идентифицируется `event_id` (совпадает с `id` источника USGS). Гранулярность результата запроса — один `net` за выбранный диапазон дат.
- **Источник, ключи, меры, единицы, TZ:** как в ДЗ2 — USGS ComCat, поля `time`/`mag`/`net`/`depth`/... в UTC; мера — `magnitude` (numeric(4,2), безразмерная) и `depth_km` (км). Ключ факта — `event_id`.

## Данные

- **Контрольный срез** (`data/control/`) — тот же файл, что в ДЗ2: 212 строк, 2025-03-03…06 UTC. Используется для независимой проверки смысла на крошечном, читаемом вручную наборе.
- **Больший воспроизводимый срез** (`data/large/`, не коммитится — см. `.gitignore`, качается заново по команде ниже): USGS, `minmagnitude=2.5`, **2022-05-01 … 2025-05-01** (36 месяцев), скачан по месяцам (ограничение FDSN API — не более ~20 000 событий за один запрос). 78 924 строки, из них 78 241 со `type = 'earthquake'` (остальные — `mining explosion`/`ice quake`/прочее, исключены на загрузке). Диапазон дат точный: `2022-05-01` (включительно) … `2025-04-30` (последняя дата в срезе, конец окна `2025-05-01` исключается). Доля строк, подходящих под узкий фильтр (`net='nc'`, 1 неделя): 12 из 78 241 ≈ 0.015 %. Под широкий фильтр (весь диапазон, без доп. условий): 78 241 из 78 241 = 100 %.
- Получить заново:
  ```bash
  bash scripts/fetch_large.sh
  ```

## Версии и ресурсы

- PostgreSQL 17.11 (`postgres:17-alpine`) — два standalone-контейнера для замеров производительности и restore.
- Patroni 4.1.5 (из PyPI, `patroni[etcd3]`) поверх `postgres:17-bookworm` — свой образ, готового `patroni/patroni` на Docker Hub нет.
- etcd v3.5.17 (`quay.io/coreos/etcd`) как DCS.
- `pg_dump`/`pg_restore` 17.11, формат `-Fc` (custom, сжатый бинарный).
- Docker Compose v5, Docker 29. Проверено на macOS (OrbStack/Docker Desktop, aarch64).
- Объём данных для замеров: 78 241 строка факта, таблица `analytics.earthquakes` — 14 МБ (с PK), секционированная `earthquakes_part` — 4 секции по 1.7–5.2 МБ каждая.

## Структура

```
docker-compose.perf.yml       standalone Postgres для измерений (perf-db) и restore (restore-db)
docker-compose.patroni.yml    кластер Patroni: etcd + pg1 + pg2
patroni/                      Dockerfile, patroni.yml.tmpl, entrypoint.sh
psql_perf.sh, psql_restore.sh вспомогательные обёртки над psql
scripts/fetch_large.sh        воспроизводимая загрузка большого среза
scripts/measure.py            прогрев + 5 замеров EXPLAIN (ANALYZE, BUFFERS), медиана
sql/00_schema_base.sql        DDL базовой таблицы analytics.earthquakes
sql/01_load_staging.sql       загрузка большого среза (staging → analytics.earthquakes)
sql/02_index.sql              составной B-tree индекс (net, event_date)
sql/03_partition.sql          секционированная analytics.earthquakes_part (range по event_date)
sql/04_correctness.sql        EXCEPT ALL между базовой и секционированной таблицей
sql/05_control.sql            загрузка контрольного среза, независимая проверка смысла
sql/06_restore_verify.sql     запросы для сверки оригинал vs восстановленная БД
sql/queries.sql               узкий и широкий запрос (канонический текст)
data/control/, data/large/    срезы данных
evidence/, screenshots/, report.md
```

## Запуск с нуля

1. `cp .env.example .env`, заменить все `changeme` своими значениями.
2. Большой срез: `bash scripts/fetch_large.sh` (кладёт `data/large/usgs_20220501_20250501.csv`, ~15 МБ, уходит несколько минут — 36 запросов к публичному API).
3. Performance-стенд:
   ```bash
   docker compose -f docker-compose.perf.yml up -d
   ./psql_perf.sh < sql/00_schema_base.sql
   ./psql_perf.sh < sql/01_load_staging.sql
   ```
4. Baseline-измерение (до индекса): `python3 scripts/measure.py baseline analytics.earthquakes`
5. Индекс и повторное измерение:
   ```bash
   ./psql_perf.sh < sql/02_index.sql
   python3 scripts/measure.py indexed analytics.earthquakes
   ```
6. Секционирование и измерение:
   ```bash
   ./psql_perf.sh < sql/03_partition.sql
   python3 scripts/measure.py partitioned analytics.earthquakes_part
   ```
7. Проверка корректности: `./psql_perf.sh < sql/04_correctness.sql`
8. Независимый контроль на малом срезе: `./psql_perf.sh < sql/05_control.sql`
9. Резервная копия и восстановление:
   ```bash
   set -a; . ./.env; set +a
   docker compose -f docker-compose.perf.yml exec -T perf-db pg_dump -U "$PERF_USER" -d "$PERF_DB" -Fc -f /tmp/quakes_perf.dump
   docker compose -f docker-compose.perf.yml cp perf-db:/tmp/quakes_perf.dump ./quakes_perf.dump
   docker compose -f docker-compose.perf.yml cp ./quakes_perf.dump restore-db:/tmp/quakes_perf.dump
   docker compose -f docker-compose.perf.yml exec -T restore-db pg_restore -U "$PERF_USER" -d "$RESTORE_DB" --no-owner /tmp/quakes_perf.dump
   ./psql_perf.sh < sql/06_restore_verify.sql
   ./psql_restore.sh < sql/06_restore_verify.sql
   ```
10. MVCC/блокировки — см. команды в `report.md` разделе 5 (две параллельные сессии `psql` внутри `perf-db`).
11. Patroni-кластер:
    ```bash
    docker compose -f docker-compose.patroni.yml up -d
    docker compose -f docker-compose.patroni.yml exec pg1 patronictl -c /home/postgres/patroni.yml list
    ```
    Дальше — роли/маркер/switchover/отклонение записи в реплику, команды — в `report.md` разделе 4.

## Остановка с сохранением данных

```bash
docker compose -f docker-compose.perf.yml down
docker compose -f docker-compose.patroni.yml down
```
Без `-v` — данные остаются в именованных Docker-томах. Полная очистка: `docker compose -f <file> down -v`.

## Безопасность

Пароли — только в `.env` (не коммитится, см. `.gitignore`); в репозитории — `.env.example` с `changeme`. Порты perf/restore БД и Patroni (SQL и REST) открыты только на `127.0.0.1`. Файл резервной копии (`*.dump`) в репозиторий не кладём — в отчёте только команды и текстовые результаты проверок.
