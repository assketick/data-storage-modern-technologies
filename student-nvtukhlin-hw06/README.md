# ДЗ6 — nvtukhlin — распределённые линейные модели и деревья

## Данные

Используется генератор семинара 9: 10 млн строк, признаки `x1..x5` и метка `label` создаются детерминированно из `id` через `xxhash64` (Spark, seed 42) с солями `x1..x5, noise`. `noise` участвует в метке, но в признаки не входит. Разбиение 70/15/15 делается по `pmod(xxhash64(id, 'split'), 100)` и не зависит от числа разделов. Временной оси и общих субъектов в наборе нет, поэтому разбиение идёт по хешу `id`. Версия схемы — `hw06.v1`. Все параметры собраны в [`configs/experiment.json`](configs/experiment.json).

## Окружение

- Docker Compose (OrbStack/Docker Desktop), проверено на macOS Apple Silicon.
- Образ `hw06-spark:3.5.9` ([`Dockerfile`](Dockerfile)): Debian bookworm, OpenJDK 17, Python 3.11, Spark 3.5.9 из дистрибутива Apache, numpy/pandas/matplotlib/pytest из apt.
- Кластер Spark standalone ([`docker-compose.yml`](docker-compose.yml)):
  - `spark-master`;
  - 2 worker по 3 ядра (контейнер: 3 CPU и 3 ГБ, executor 1600m);
  - `spark-client` — драйвер (1500m), отсюда запускаются все скрипты;
  - `spark-history` — History Server.

  Настройки Spark — [`configs/spark/spark-defaults.conf`](configs/spark/spark-defaults.conf). Фактические ресурсы снимаются в `results/environment.json`.
- Интерфейсы: master `http://127.0.0.1:8080`, UI текущего приложения `http://127.0.0.1:4040`, история запусков `http://127.0.0.1:18080`. Порты открыты только на `127.0.0.1`.

## Структура

```
configs/experiment.json        данные, метрика, порог, сетки SGD и леса, бюджет, повторы
configs/spark/                 spark-defaults.conf
src/common.py                  сессия, загрузка частей, запись csv/json, замеры, ресурсы, стадии Spark UI
src/prepare_data.py            генерация 10 млн строк, разбиение, профиль данных
src/distributed_logreg.py      свой распределённый mini-batch SGD + исследование шага и регуляризации
src/spark_logreg.py            контрольная Spark ML LogisticRegression
src/train_random_forest.py     подбор и финальное обучение RandomForestClassifier
src/evaluate.py                общий код метрик и сводный отчёт (metrics.json, comparison.md)
tests/test_logreg.py           автоматические тесты задания 2
scripts/run_all.sh             вся цепочка подряд
results/                       сырые результаты (см. report.md)
```

## Запуск

Все команды выполняются из папки `student-nvtukhlin-hw06/`.

```bash
mkdir -p data spark-events results
docker compose build
docker compose up -d

docker compose exec spark-client spark-submit src/prepare_data.py
docker compose exec spark-client python3 -m pytest -v tests
docker compose exec spark-client spark-submit src/distributed_logreg.py
docker compose exec spark-client spark-submit src/distributed_logreg.py --demo-nonfinite
docker compose exec spark-client spark-submit src/spark_logreg.py
docker compose exec spark-client spark-submit src/train_random_forest.py
docker compose exec spark-client spark-submit src/evaluate.py
```

Что делает каждая команда:

1. `prepare_data.py` — данные (около 1 минуты). Пишет `data/hw06/` (Parquet, партиции по `split`), `results/data_profile.json` и `results/environment.json`.
2. `pytest` — тесты, в `local[2]` внутри клиента.
3. `distributed_logreg.py` — свой SGD: сетка шагов и регуляризации, кривая обучения, 3 повтора финального обучения, оценка.
4. `distributed_logreg.py --demo-nonfinite` — демонстрация остановки на NaN/inf: шаг `1e308`, код выхода 2, диагностика в `results/sgd_nonfinite_demo.json`.
5. `spark_logreg.py` — контрольная Spark LR, берёт `regParam` из выбранной конфигурации SGD.
6. `train_random_forest.py` — случайный лес: сетка на подвыборке train, выбор по valid, 3 повтора на полном train.
7. `evaluate.py` — сводный отчёт: `results/metrics.json`, `results/comparison.md`. Падает, если модели оценены на разных тестовых частях.

Всё подряд: `bash scripts/run_all.sh`; лог пишется в `results/run_all.log`.

Остановка без удаления данных — `docker compose stop`. Данные лежат в `./data` на хосте и в git не попадают (`.gitignore`): их всегда можно пересоздать командой 1.

## Пути на другой машине

- В compose только относительные пути: папка проекта монтируется как `/work` во все контейнеры. Драйвер и исполнители видят одни и те же `data/` и `spark-events/`.
- На Windows запускать из WSL2 с Docker Desktop (Linux containers), проект держать внутри файловой системы WSL.
- Если заняты порты 8080–8082, 4040 или 18080, поменяйте их в `docker-compose.yml`.
- Если у Docker меньше ~9 ГБ памяти, уменьшите `mem_limit` и `--memory` у worker и `spark.executor.memory`.
