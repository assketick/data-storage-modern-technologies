# ДЗ5 — nvtukhlin — распределённый K-Means на PySpark

## Окружение и ресурсы

- Docker с Compose v2, `bash`
- Образ собирается из [`Dockerfile`](Dockerfile): Debian bookworm, Java 17, Python 3.11, Spark 3.5.9, numpy
- Кластер Spark standalone: master, 2 worker по 3 ядра (исполнитель 1600 МБ) и `spark-client` с драйвером (1500 МБ)
- Полный запуск занимает около 30 минут

Порты 8080 и 4040 открываются только на `127.0.0.1`. Если они заняты, например кластером из ДЗ6, остановите его или поменяйте порты в `docker-compose.yml`.

## Команды

Все команды выполняются из папки `student-nvtukhlin-hw05/`.

**Запуск кластера:**

```bash
docker compose up -d --build
```

**Получение данных.** Данные создаёт генератор, скачивать ничего не нужно:

```bash
docker compose exec spark-client spark-submit src/prepare_data.py
```

**Все тесты одной командой.** Данные для них не нужны, контрольный набор лежит в репозитории:

```bash
docker compose exec spark-client python3 -m pytest -v tests
```

**Полный запуск** (сам поднимает кластер, создаёт данные, проводит тесты и все эксперименты):

```bash
bash scripts/run_all.sh
```

**Отдельные шаги, в таком порядке:**

```bash
docker compose exec spark-client spark-submit src/experiments.py
docker compose exec spark-client spark-submit src/kmeans.py
docker compose exec spark-client spark-submit src/compare.py own
docker compose exec spark-client spark-submit src/compare.py mllib
docker compose exec spark-client spark-submit src/compare.py quality
docker compose exec spark-client python3 src/structure.py
```

Назначения кластеров строит `src/kmeans.py`: Parquet `data/predictions` со столбцами `id, prediction`. Остановить кластер: `docker compose stop`.

## Контрольный набор

`tests/data/control.csv` — 9 675 подготовленных объектов, не входящих в рабочую часть. SHA-256 записан в `tests/data/control.sha256`, его проверяет тест:

```bash
cd tests/data && shasum -a 256 -c control.sha256
```

## Ожидаемые файлы

| Шаг | Файлы |
|---|---|
| `prepare_data.py` | `data/raw`, `data/prepared`, `data/truth`, `tests/data/control.csv`, `results/data_profile.json`, `results/prepare_measurements.csv` |
| `experiments.py` | `results/elbow_runs.csv`, `elbow_summary.csv`, `elbow.png`, `init_study.csv`, `init_study.png`, `selected.json` |
| `kmeans.py` | `results/history.csv`, `results/centers.json`, `data/predictions` |
| `compare.py` | `results/raw_measurements.csv`, `compare_own.json`, `compare_mllib.json`, `comparison.json`, `comparison.md`, `same_start_centers.csv`, `quality_by_seed.csv`, `neighbour_k.json` |
| `structure.py` | `results/structure.json`, `cluster_density_control.csv`, `dbscan_control.csv`, `birch_cf_control.csv` |
| `run_all.sh` | всё перечисленное и журналы `results/logs/` |

Папка `data/` в git не хранится.

## Структура

```
configs/data.yaml          контракт данных: объект, признаки, генератор, правила очистки
configs/experiment.yaml    k, seed, допуск, сетки, правила выбора
configs/spark/             ресурсы Spark
src/prepare_data.py        генерация, очистка, масштабирование, профиль
src/kmeans.py              свой K-Means и основной запуск
src/experiments.py         локоть, силуэт, устойчивость, сравнение инициализаций
src/compare.py             сравнение со Spark MLlib
src/structure.py           измерения структуры данных для BIRCH и DBSCAN
tests/test_kmeans.py       автотесты
```
