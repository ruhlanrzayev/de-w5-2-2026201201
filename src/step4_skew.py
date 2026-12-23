import statistics
import time

from pyspark.sql import functions as F

from common import SALT, get_sid, save_json, trips_path
from spark_utils import clean, get_spark, hold, read_trips, stage_task_stats, timed


def naive_groupby(trips):
    return trips.groupBy("pickup_zone").agg(
        F.count("*").alias("trips"),
        F.sum("fare").alias("revenue"),
        F.avg("distance_km").alias("avg_distance"),
        F.max("fare").alias("max_fare"),
    )


def salted_groupby(trips):
    # 1-ci merhele: (zona, salt) uzre qismen cem; 2-ci merhele: zona uzre birlesdirme
    salted = trips.withColumn("salt", F.pmod(F.hash("trip_id"), F.lit(SALT)))
    stage1 = salted.groupBy("pickup_zone", "salt").agg(
        F.count("*").alias("c"), F.sum("fare").alias("s"), F.sum("distance_km").alias("d"), F.max("fare").alias("m")
    )
    return stage1.groupBy("pickup_zone").agg(
        F.sum("c").alias("trips"),
        F.sum("s").alias("revenue"),
        (F.sum("d") / F.sum("c")).alias("avg_distance"),
        F.max("m").alias("max_fare"),
    )


def top3_expr(col):
    # (fare, trip_id) struct-lari azalan sirala, ilk 3-u gotur
    return F.slice(F.sort_array(col, asc=False), 1, 3)


def naive_top3(trips):
    # collect_list qismen cemlenme ile azalmir: zonanin butun setirleri bir task-a dusur
    return trips.groupBy("pickup_zone").agg(top3_expr(F.collect_list(F.struct("fare", "trip_id"))).alias("top3"))


def salted_top3(trips):
    salted = trips.withColumn("salt", F.pmod(F.hash("trip_id"), F.lit(SALT)))
    stage1 = salted.groupBy("pickup_zone", "salt").agg(top3_expr(F.collect_list(F.struct("fare", "trip_id"))).alias("t"))
    return stage1.groupBy("pickup_zone").agg(top3_expr(F.flatten(F.collect_list("t"))).alias("top3"))


def rows_sorted(df, *cols):
    return [tuple(r) for r in df.orderBy(*cols).collect()]


def main():
    sid = get_sid()
    # AQE sondurulur: partition sayi sabit qalsin ve skew gorunsun
    spark = get_spark(sid, aqe=False)
    sc = spark.sparkContext
    trips = clean(read_trips(spark, trips_path(sid))).cache()
    total = trips.count()

    # 1) hansi zona ve pay
    sc.setJobDescription("addim 4 - zona payi")
    zone_counts = trips.groupBy("pickup_zone").count().orderBy(F.col("count").desc()).collect()
    hot_zone, hot_rows = zone_counts[0]["pickup_zone"], zone_counts[0]["count"]
    others = [r["count"] for r in zone_counts[1:]]
    result = {
        "rows": total,
        "zones": len(zone_counts),
        "hot_zone": hot_zone,
        "hot_zone_rows": hot_rows,
        "hot_zone_share_pct": round(hot_rows / total * 100, 2),
        "median_other_zone_rows": statistics.median(others),
        "hot_over_median_other": round(hot_rows / statistics.median(others), 1),
        "salt": SALT,
    }

    # 2) shuffle-dan sonra partition basina setir
    sc.setJobDescription("addim 4 - partition basina setir")
    per_part = [
        r["n"]
        for r in trips.repartition(200, "pickup_zone").groupBy(F.spark_partition_id().alias("pid")).agg(F.count("*").alias("n")).collect()
    ]
    result["rows_per_partition"] = {
        "non_empty_partitions": len(per_part),
        "max": max(per_part),
        "median": statistics.median(per_part),
    }

    # 3) tecrube A: sade groupBy, naive ve salting
    a_naive, a_salt = naive_groupby(trips), salted_groupby(trips)
    n_rows, s_rows = rows_sorted(a_naive, "pickup_zone"), rows_sorted(a_salt, "pickup_zone")
    result["groupby_equal"] = len(n_rows) == len(s_rows) and all(
        n[0] == s[0] and n[1] == s[1] and abs(n[2] - s[2]) < 0.01 and abs(n[3] - s[3]) < 1e-6 and n[4] == s[4]
        for n, s in zip(n_rows, s_rows)
    )
    result["groupby_naive"] = timed(spark, "addim 4 - groupBy naive", lambda: naive_groupby(trips).collect())
    sc.setJobGroup("skew_groupby", "naive groupBy")
    naive_groupby(trips).collect()
    time.sleep(1)
    result["groupby_naive_tasks"] = stage_task_stats(spark, "skew_groupby")
    result["groupby_salted"] = timed(spark, "addim 4 - groupBy salting", lambda: salted_groupby(trips).collect())

    # 4) tecrube B: zona ucun en yuksek 3 gedish haqqi, collect_list ile (skew burada gorunur)
    b_naive, b_salt = naive_top3(trips), salted_top3(trips)
    result["top3_equal"] = rows_sorted(b_naive, "pickup_zone") == rows_sorted(b_salt, "pickup_zone")
    sc.setJobGroup("skew_top3_naive", "naive top3")
    sc.setJobDescription("addim 4 - top3 naive (skew)")
    result["top3_naive"] = timed(spark, "addim 4 - top3 naive (skew)", lambda: naive_top3(trips).collect())
    sc.setJobGroup("skew_top3_naive2", "naive top3 (tasks)")
    naive_top3(trips).collect()
    time.sleep(1)
    result["top3_naive_tasks"] = stage_task_stats(spark, "skew_top3_naive2")
    result["top3_salted"] = timed(spark, "addim 4 - top3 salting", lambda: salted_top3(trips).collect())
    sc.setJobGroup("skew_top3_salted", "salted top3 (tasks)")
    salted_top3(trips).collect()
    time.sleep(1)
    result["top3_salted_tasks"] = stage_task_stats(spark, "skew_top3_salted")

    save_json("step4.json", result)
    for k, v in result.items():
        print(f"{k}: {v}")
    hold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
