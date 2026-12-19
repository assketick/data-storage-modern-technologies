# ДЗ7 — nvtukhlin — Spark ALS на MovieLens 20M

Явные рейтинги (`implicitPrefs=False`), временное разбиение 70/15/15 внутри пользователя, подбор ALS по P@10 на valid. Финальная оценка на test проводится один раз, после фиксации параметров. Сравниваются ALS, популярность и ALS с резервной стратегией. Результаты и выводы собраны в [`report.md`](report.md).

## Данные

Официальный [MovieLens 20M](https://grouplens.org/datasets/movielens/20m/) (`ml-20m.zip`, md5 `cd245b17a1ae2cc31bb14903e1204af3`, проверяется при загрузке). Используется `ratings.csv`: 20 000 263 строки, 138 493 пользователя, 26 744 фильма. `movies.csv` нужен только для знаменателя покрытия каталога «от всех фильмов».

README набора с условиями использования (раздел *Usage License*) сохранён в [`results/ml-20m_README.txt`](results/ml-20m_README.txt). Набор разрешено использовать только в исследовательских целях: без перераспространения, без коммерческого использования и без заявлений об одобрении со стороны University of Minnesota / GroupLens; в отчётах нужна ссылка на F. Maxwell Harper, Joseph A. Konstan, *The MovieLens Datasets: History and Context*, ACM TiiS 5(4), 2015. Сами данные в репозиторий не кладутся: `data/` в `.gitignore`.

## Окружение

- Docker Compose (OrbStack), проверено на macOS Apple Silicon. Docker VM: 12 CPU, 8.8 ГБ.
- Образ `hw07-spark:3.5.9` ([`Dockerfile`](Dockerfile)): Debian bookworm, OpenJDK 17, Python 3.11, Spark 3.5.9, pytest.
- Один контейнер `spark` (8 CPU, 8 ГБ), Spark `local[8]`, драйвер 6 ГБ. Настройки в [`configs/spark/spark-defaults.conf`](configs/spark/spark-defaults.conf), фактические значения в `results/environment.json`.
- UI текущего приложения: `http://127.0.0.1:4040`.

## Структура

```
configs/experiment.json   разбиение, сетка ALS, seed, правило выбора, порог популярности, группы пользователей
configs/spark/            spark-defaults.conf
src/common.py             сессия, конфиг, ввод-вывод, замер времени
src/prepare.py            задание 1: временное разбиение и проверки -> data/split, results/split_profile.json
src/train_als.py          задание 2: сетка ALS на train, метрики на valid -> raw_measurements.csv, selected_config.json
src/recommend.py          задания 3, 5: первые 10 ALS, популярность, ALS с резервной стратегией -> top10.parquet
src/evaluate.py           задания 4, 5: метрики на test -> metrics.json, coverage.json, comparison.md
tests/test_recommend.py   тесты заданий 1, 3, 4, 5
scripts/download.sh       загрузка и проверка MovieLens 20M
scripts/run_all.sh        вся цепочка одной командой
```

## Запуск

Все команды выполняются из папки `student-nvtukhlin-hw07/`. Одна команда для всей цепочки:

```bash
scripts/run_all.sh
```

То же самое по шагам:

```bash
scripts/download.sh                                          # data/ml-20m + проверка md5
docker compose build
docker compose up -d
docker compose exec spark spark-submit src/prepare.py        # ~3 мин
docker compose exec spark python3 -m pytest -v tests         # ~20 с
docker compose exec spark spark-submit src/train_als.py      # ~1.5 ч, 8 конфигураций (rank 128 — ~19 и ~36 мин)
docker compose exec spark spark-submit src/recommend.py      # ~2 мин
docker compose exec spark spark-submit src/evaluate.py       # ~2 мин, печатает итоговую таблицу
```

`train_als.py` можно перезапустить: конфигурации, уже записанные в `raw_measurements.csv` со статусом `ok`, пропускаются. Test читают только `recommend.py` и `evaluate.py`, оба берут параметры из `results/selected_config.json`.

## Результаты

| Файл | Что внутри |
|---|---|
| `results/split_profile.json` | доли частей, неполные истории, холодный старт, автоматические проверки, пример одного пользователя |
| `results/als_plan.json` | план сетки, сохраняется до обучения |
| `results/raw_measurements.csv` | все запуски ALS: параметры, статус, время, метрики valid, покрытие, размер факторов |
| `results/selected_config.json` | выбранная конфигурация и обоснование |
| `results/top10.parquet` | `userId, movieId, rank, score, source` для пользователей test (ALS с резервной стратегией) |
| `results/recommend_stats.json` | время получения первых 10, короткие списки, примеры |
| `results/raw_measurements_test.csv` | время получения первых 10 по методам на test |
| `results/metrics.json` | RMSE/MAE/доля отброшенных строк, P@10/R@10/MAP@10 по методам и группам |
| `results/coverage.json` | три вида покрытия с формулами |
| `results/comparison.md` | итоговые таблицы |
| `results/tests.txt` | вывод pytest |
