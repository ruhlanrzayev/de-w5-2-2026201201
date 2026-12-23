import time

import requests
from pyspark.sql import functions as F

from common import get_sid, save_json, trips_path, zones_path
from spark_utils import clean, get_spark, hold, read_trips, stage_task_stats, timed


def build_base(spark, sid):
    trips = clean(read_trips(spark, trips_path(sid)))
    zones = spark.read.csv(zones_path(sid), header=True, inferSchema=True)
    return trips.join(F.broadcast(zones), trips.pickup_zone == zones.zone_id)


def agg_revenue(base):
    return base.groupBy("district", "day").agg(F.count("*").alias("trips"), F.round(F.sum("fare"), 2).alias("revenue"))


def agg_payment(base):
    return base.groupBy("payment", "day").agg(F.count("*").alias("trips"), F.round(F.avg("distance_km"), 3).alias("avg_km"))


def main():
    sid = get_sid()
    # AQE sondurulur: yoxsa Spark kicik partition-lari ozu birlesdirir ve 200 ile 8 ferqi itir
    spark = get_spark(sid, aqe=False)
    sc = spark.sparkContext
    result = {"aqe": "disabled"}

    # 1) spark.sql.shuffle.partitions: 200 ve 8
    shuffle = {}
    for n in (200, 8):
        spark.conf.set("spark.sql.shuffle.partitions", str(n))
        t = timed(spark, f"addim 5 - shuffle.partitions={n}", lambda: agg_revenue(build_base(spark, sid)).collect())
        sc.setJobGroup(f"shuffle_{n}", f"shuffle {n}")
        agg_revenue(build_base(spark, sid)).collect()
        time.sleep(1)
        shuffle[str(n)] = {"time": t, "tasks": stage_task_stats(spark, f"shuffle_{n}")}
    result["shuffle_partitions"] = shuffle
    spark.conf.set("spark.sql.shuffle.partitions", "200")

    # 2) cache(): eyni DataFrame-den iki aqreqasiya
    def without_cache():
        b = build_base(spark, sid)
        agg_revenue(b).collect()
        agg_payment(b).collect()

    def with_cache():
        b = build_base(spark, sid).cache()
        b.count()  # kesi doldurur, vaxta daxildir
        agg_revenue(b).collect()
        agg_payment(b).collect()
        b.unpersist(blocking=True)

    result["no_cache"] = timed(spark, "addim 5 - cache-siz (2 aqreqasiya)", without_cache)
    result["with_cache"] = timed(spark, "addim 5 - cache ile (2 aqreqasiya)", with_cache)

    # 3) kesin olcusu: Spark UI-da Storage sekmesi ucun kesde saxlanilir
    b = build_base(spark, sid).cache()
    sc.setJobDescription("addim 5 - cache doldurulur")
    b.count()
    port = sc.uiWebUrl.split(":")[-1]
    try:
        storage = requests.get(f"http://127.0.0.1:{port}/api/v1/applications/{sc.applicationId}/storage/rdd", timeout=10).json()
        result["cache_storage"] = [
            {"memory_mb": round(s["memoryUsed"] / 1024**2, 1), "disk_mb": round(s["diskUsed"] / 1024**2, 1), "partitions": s["numCachedPartitions"]}
            for s in storage
        ]
    except Exception as exc:
        result["cache_storage"] = str(exc)

    save_json("step5.json", result)
    for k, v in result.items():
        print(f"{k}: {v}")
    hold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
