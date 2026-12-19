import pytest
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from evaluate import per_user_metrics, summarize
from prepare import assign_split
from recommend import als_top_k, popularity_table, popularity_top_k, top_k, with_fallback

K = 10
UNKNOWN = 10 ** 6


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("hw07-tests")
         .config("spark.sql.shuffle.partitions", 4).config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="module")
def toy(spark):
    # 30 пользователей x 40 фильмов, у каждого 15 оценок: достаточно, чтобы после исключения
    # просмотренного у ALS оставалось > 10 кандидатов.
    rows = [(u, (u * 7 + j * 3) % 40, float(1 + (u + j) % 5), 1000 + j) for u in range(30) for j in range(15)]
    train = spark.createDataFrame(rows, "userId INT, movieId INT, rating DOUBLE, timestamp LONG")
    model = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", rank=4, maxIter=5, regParam=0.1,
                seed=42, implicitPrefs=False, coldStartStrategy="drop").fit(train)
    return train, model


def lists(df):
    return {u: [m for _, m in sorted((r["rank"], r["movieId"]) for r in df.collect() if r["userId"] == u)]
            for u in {r["userId"] for r in df.collect()}}


def test_seen_movie_not_in_top10(spark, toy):
    train, model = toy
    users = train.select("userId").distinct()
    for recs in (als_top_k(model, users, train, K, 40),
                 popularity_top_k(popularity_table(train, 1), users, train, K)):
        assert recs.count() > 0
        assert recs.join(train, ["userId", "movieId"]).count() == 0


def test_rank_is_1_to_len_without_repeats(spark, toy):
    train, model = toy
    recs = als_top_k(model, train.select("userId").distinct(), train, K, 40)
    s = recs.groupBy("userId").agg(F.count("*").alias("n"), F.countDistinct("rank").alias("d"),
                                   F.min("rank").alias("lo"), F.max("rank").alias("hi"),
                                   F.countDistinct("movieId").alias("m")).collect()
    assert s and all(r["n"] == r["d"] == r["m"] == r["hi"] and r["lo"] == 1 and r["n"] <= K for r in s)
    assert all(r["n"] == K for r in s)


def test_repeat_gives_same_order(spark, toy):
    train, model = toy
    users = train.select("userId").distinct()
    first = lists(als_top_k(model, users, train, K, 40))
    assert first == lists(als_top_k(model, users, train, K, 40))
    refit = ALS(userCol="userId", itemCol="movieId", ratingCol="rating", rank=4, maxIter=5, regParam=0.1,
                seed=42, implicitPrefs=False, coldStartStrategy="drop").fit(train)
    assert first == lists(als_top_k(refit, users, train, K, 40))


def test_unknown_user_gets_fallback(spark, toy):
    train, model = toy
    users = spark.createDataFrame([(UNKNOWN,), (0,)], "userId INT")
    pop = popularity_table(train, 1)
    recs = with_fallback(als_top_k(model, users, train, K, 40), popularity_top_k(pop, users, train, K), K)
    new = recs.where(F.col("userId") == UNKNOWN).orderBy("rank").collect()
    expected = [r["movieId"] for r in pop.orderBy("pop_rank").limit(K).collect()]
    assert [r["movieId"] for r in new] == expected
    assert {r["source"] for r in new} == {"popularity"} and [r["rank"] for r in new] == list(range(1, K + 1))
    assert recs.where(F.col("userId") == 0).count() == K


def test_tie_break_by_movie_id(spark):
    cand = spark.createDataFrame([(1, 30, 0.5), (1, 10, 0.5), (1, 20, 0.9), (1, 5, 0.1)], "userId INT, movieId INT, score DOUBLE")
    seen = spark.createDataFrame([(1, 5)], "userId INT, movieId INT")
    assert lists(top_k(cand, seen, K))[1] == [20, 10, 30]


def test_popularity_order_threshold_and_seen(spark):
    # 1 и 2: по 3 оценки, у 2 средняя выше -> 2 раньше 1; 3: одна оценка 5.0 -> отсечена порогом min_ratings=2.
    rows = [(u, 1, 3.0) for u in (1, 2, 3)] + [(u, 2, 4.0) for u in (1, 2, 3)] + [(9, 3, 5.0)] + [(u, 4, 2.0) for u in (1, 2)]
    train = spark.createDataFrame([(u, m, r, 0) for u, m, r in rows], "userId INT, movieId INT, rating DOUBLE, timestamp LONG")
    pop = popularity_table(train, 2)
    assert [r["movieId"] for r in pop.orderBy("pop_rank").collect()] == [2, 1, 4]
    users = spark.createDataFrame([(1,), (9,), (UNKNOWN,)], "userId INT")
    got = lists(popularity_top_k(pop, users, train, K))
    assert got[9] == [2, 1, 4] and got[UNKNOWN] == [2, 1, 4]
    assert 1 not in got  # видел всё популярное -> пустой список, это отражается в покрытии


def test_fallback_keeps_als_order_without_duplicates(spark):
    als = spark.createDataFrame([(1, 7, 1, 0.9), (1, 3, 2, 0.8)], "userId INT, movieId INT, rank INT, score DOUBLE")
    pop = spark.createDataFrame([(1, m, i + 1, None) for i, m in enumerate([3, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20])],
                                "userId INT, movieId INT, rank INT, score DOUBLE")
    got = with_fallback(als, pop, K).orderBy("rank").collect()
    assert [r["movieId"] for r in got] == [7, 3, 11, 12, 13, 14, 15, 16, 17, 18]
    assert [r["source"] for r in got[:2]] == ["als", "als"]


def test_list_metrics_fixed_denominator(spark):
    # u1: 2 попадания на позициях 1 и 3, rel = {1, 3, 9}; u2: rel пуст; u3: нет списка, rel = {5}.
    recs = spark.createDataFrame([(1, 1, 1), (1, 2, 2), (1, 3, 3), (2, 1, 1)], "userId INT, movieId INT, rank INT") \
        .withColumn("score", F.lit(1.0))
    ev = spark.createDataFrame([(1, 1, 5.0), (1, 3, 4.0), (1, 9, 4.5), (1, 2, 3.0), (2, 1, 2.0), (3, 5, 4.0)],
                               "userId INT, movieId INT, rating DOUBLE")
    s = summarize(per_user_metrics(recs, ev, K, 4.0), recs, K, 10)
    assert s["eval_users"] == 3 and s["users_with_relevant"] == 2 and s["users_without_relevant"] == 1
    assert s["p_at_10"] == pytest.approx((2 / 10) / 3)
    assert s["r_at_10"] == pytest.approx((2 / 3 + 0) / 2)
    assert s["map_at_10"] == pytest.approx(((1 + 2 / 3) / 3 + 0) / 2)
    assert s["user_coverage"] == pytest.approx(2 / 3) and s["list_coverage"] == 0


def test_temporal_split(spark):
    # 20 оценок, две с одинаковым timestamp: порядок решает movieId. Плюс пользователи с n = 1 и n = 2.
    rows = [(1, m, 4.0, 100 + m) for m in range(18)] + [(1, 99, 4.0, 200), (1, 50, 4.0, 200), (2, 1, 3.0, 5), (3, 1, 3.0, 5), (3, 2, 3.0, 6)]
    df = assign_split(spark.createDataFrame(rows, "userId INT, movieId INT, rating DOUBLE, timestamp LONG"))
    parts = {(r["userId"], r["movieId"]): r["split"] for r in df.collect()}
    u1 = [parts[(1, m)] for m in list(range(18)) + [50, 99]]
    assert u1 == ["train"] * 14 + ["valid"] * 3 + ["test"] * 3
    assert parts[(2, 1)] == "train"
    assert [parts[(3, 1)], parts[(3, 2)]] == ["train", "test"]
