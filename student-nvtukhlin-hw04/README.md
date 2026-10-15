# ДЗ4 — nvtukhlin — аналитическая витрина в ClickHouse

Отчёт: контракт, гипотезы, методика, результаты и выводы — [`report.md`](report.md). Сырые замеры и проверки — [`results/`](results/), скриншоты — [`screenshots/`](screenshots/).

## Связь с предыдущими ДЗ

Домен тот же — сейсмические события каталога USGS (ДЗ2, ДЗ3). Потребитель — дежурный аналитик сейсмомониторинга: сравнивает число событий, среднюю и максимальную магнитуду по сетям и дням.

## Контракт данных

| Пункт | Правило |
|---|---|
| Источник | USGS ComCat, FDSN Event API, `format=csv&minmagnitude=2.5&orderby=time-asc`, окно `[2017-05-01, 2025-05-01)`, скачивается по месяцам (лимит API — 20 000 событий на запрос) |
| Одна строка | одно сейсмическое событие каталога в последней известной версии; `event_type` — тип из источника (`earthquake`, `quarry blast`, …). Аналитические запросы и витрина берут только `event_type = 'earthquake'` |
| Бизнес-ключ | `event_id` (поле `id` источника). В PostgreSQL — `primary key`; в ClickHouse — последний столбец ключа сортировки `ReplacingMergeTree(updated_time)` |
| Часовой пояс | всё в UTC: `event_time`, `updated_time` — `timestamptz` / `DateTime64(3, 'UTC')` с точностью до миллисекунды, `event_date` — дата события в UTC. Сессия загрузки PostgreSQL явно ставит `time zone 'UTC'` |
| Единицы | `magnitude` — безразмерная (тип шкалы в `mag_type`); `depth_km` — километры, может быть отрицательной (над уровнем моря); `latitude`/`longitude` — градусы WGS84 |
| Точность чисел | значения хранятся ровно так, как пришли из источника: `numeric(18,15)` / `Decimal(18,15)` (до 15 знаков после запятой и до 3 цифр до неё; в источнике встречаются float-артефакты вроде `0.029999999329448`). `prepare.py` падает, если значение не помещается. Суммы считаются в `Decimal(38,15)` без потери точности |
| NULL | `mag_type`, `depth_km`, `place` допускают NULL; `magnitude`, время, сеть, тип и статус — обязательны (пустое значение — ошибка подготовки) |
| Дубли | внутри выгрузки — проверяются (`duplicate_ids_in_source` в `data/MANIFEST.json`, сейчас 0). При повторной доставке: PostgreSQL — `on conflict (event_id)` без изменений; ClickHouse — сырые таблицы схлопываются при слиянии (`ReplacingMergeTree`), но **инкрементальная витрина считает строки повторно** — разобрано в отчёте |
| Исправления | USGS пересматривает события, новая версия имеет больший `updated_time`. PostgreSQL обновляет строку, только если `updated_time` новее. ClickHouse оставляет версию с максимальным `updated_time` при слиянии, если ключ сортировки не изменился |
| Отмены | удалённые в USGS события API по умолчанию не отдаёт; в этой модели удаление не поддерживается (ограничение) |
| Новые данные | история — `event_date < 2025-04-01`; апрель 2025 разбит на две пачки (`batch_1` — чётные, `batch_2` — нечётные строки по `(event_time, event_id)`), чтобы одни и те же день × сеть приходили в двух пачках |

## Версии и ресурсы

- PostgreSQL 17.11 (`postgres:17-alpine`), ClickHouse 25.8.33.6 (`clickhouse/clickhouse-server:25.8`), Docker 29.8.2 (OrbStack), Compose v5.5.0 — снято в `results/environment.txt`.
- Каждому контейнеру выделено 4 CPU и 3 ГБ памяти (`cpus`, `mem_limit` в `docker-compose.yml`).
- Docker Compose v2+, Python 3.9+ на хосте (только стандартная библиотека), `curl`.
- Проверено на macOS (Apple Silicon, Docker с Linux containers).

## Структура

```
docker-compose.yml, .env.example
scripts/fetch_usgs.sh          скачивание среза из USGS (сеть)
scripts/prepare.py             валидация и подготовка TSV: history, batch_1, batch_2 + data/MANIFEST.json
scripts/run_all.sh             вся цепочка с чистых томов, вывод в results/
scripts/clean_check.sh         прогон в отдельном чистом compose-проекте (hw04clean)
scripts/pg.sh, scripts/ch.sh   psql / clickhouse-client внутри контейнеров
scripts/verify_transfer.py     построчная сверка источника, PostgreSQL и обеих таблиц ClickHouse
scripts/compare_results.py     сверка результатов запросов и витрины по всем группам и метрикам
scripts/measure.py             прогрев + 5 замеров, планы, показатели чтения
scripts/environment.sh         версии, настройки, ресурсы, индексы, части, слияния
sql/pg/                        DDL, идемпотентная загрузка пачки, индексы
sql/ch/                        DDL (Null-таблица, 2 сортировки, MV), витрина, бэкфилл, ремонт, MPP-симуляция
sql/queries/                   q1_net, q2_week, q3_wide, mart — для PostgreSQL и ClickHouse
data/MANIFEST.json             число строк и sha256 подготовленных файлов
results/, screenshots/, report.md
```

## Запуск с нуля

Все команды — из папки `student-nvtukhlin-hw04/`.

1. Секреты: `cp .env.example .env` и заменить `changeme` своими значениями. `.env` не коммитится.
2. Образы (сеть): `docker compose pull`.
3. Данные (сеть, около 100 запросов, несколько минут): `bash scripts/fetch_usgs.sh` — кладёт `data/raw/usgs_YYYY-MM.csv` и `data/raw/FETCHED_AT.txt`. Скрипт можно перезапускать: уже скачанные месяцы пропускаются.
4. Подготовка: `python3 scripts/prepare.py` — `data/prepared/{history,batch_1,batch_2}.tsv` и `data/MANIFEST.json`.
5. Вся цепочка (сеть не нужна): `bash scripts/run_all.sh` — поднимает контейнеры, создаёт схемы, грузит историю, строит витрину, добавляет две пачки, проверяет повторную доставку и ремонт, сверяет результаты, делает замеры. Ожидает пустые тома.
6. Проверка воспроизводимости в чистом проекте: `bash scripts/clean_check.sh` — останавливает основной проект (без удаления данных), поднимает проект `hw04clean` с новыми томами, прогоняет всю цепочку, удаляет только тома `hw04clean` и снова запускает основной проект.

Подключение клиентом (DBeaver/DataGrip): PostgreSQL — `127.0.0.1:5450`, БД `quakes`; ClickHouse HTTP — `127.0.0.1:8124`, native — `127.0.0.1:9100`. Логины и пароли — из `.env`. Порты открыты только на `127.0.0.1`.

## Остановка без удаления данных

```bash
docker compose stop
```
Повторный запуск — `docker compose start`. `docker compose down` (без `-v`) тоже сохраняет тома. Удаляет данные только `docker compose down -v`.

## Пути на другой машине

- В compose только относительные пути: `./data/prepared` монтируется в оба контейнера как `/data` (только чтение). Абсолютных путей хоста нет, папку проекта можно положить куда угодно.
- Скрипты сами переходят в корень проекта (`cd "$(dirname "$0")/.."`), их можно вызывать из любой папки.
- Windows: запускать из WSL2 (Ubuntu) с Docker Desktop в режиме Linux containers, проект держать внутри файловой системы WSL (например, `~/projects/...`), а не на `/mnt/c`: так быстрее и без проблем с правами и переводами строк. Нужны `bash`, `curl`, `python3`.
- Если порты 5450/8124/9100 заняты, поменять `PG_PORT`, `CH_HTTP_PORT`, `CH_NATIVE_PORT` в `.env`.
- Тома Docker именованные (`hw04_pg_data`, `hw04_ch_data`) и в репозиторий не попадают; большие выгрузки (`data/raw`, `data/prepared`) в `.gitignore`.
