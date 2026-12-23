import os
import shutil
import statistics
import time

import duckdb
from pyspark.sql import functions as F

from common import RUNS, get_sid, lake_path, save_json, save_text, trips_path, zones_path
from spark_utils import clean, explain_text, get_spark, hold, read_trips, timed


def count_files(path):
    folders = [d for d in os.listdir(path) if d.startswith("day=")]
    files = [f for _, _, names in os.walk(path) for f in names if f.endswith(".parquet")]
    size_mb = sum(os.path.getsize(os.path.join(r, f)) for r, _, names in os.walk(path) for f in names if f.endswith(".parquet")) / 1024**2
    return {"day_folders": len(folders), "parquet_files": len(files), "size_mb": round(size_mb, 1)}


def duckdb_query(sid):
    con = duckdb.connect()
    sql = f"""
        SELECT z.district, CAST(t.pickup_ts AS DATE) AS day, COUNT(*) AS trips,
               ROUND(SUM(t.fare), 2) AS revenue, ROUND(AVG(t.distance_km), 3) AS avg_distance_km
        FROM read_parquet('{trips_path(sid)}/*.parquet') t
        JOIN read_csv('{zones_path(sid)}', header = true) z ON t.pickup_zone = z.zone_id
        WHERE t.fare > 0 AND t.distance_km > 0
        GROUP BY z.district, day
    """
    return con.execute(sql).fetchall()


def main():
    sid = get_sid()
    t_start = time.perf_counter()
    spark = get_spark(sid)
    startup_s = time.perf_counter() - t_start
    sc = spark.sparkContext
    trips = clean(read_trips(spark, trips_path(sid)))
    result = {"spark_startup_s": round(startup_s, 2)}

    naive_dir, compact_dir = lake_path(sid, "naive"), lake_path(sid, "compact")
    for d in (naive_dir, compact_dir):
        shutil.rmtree(d, ignore_errors=True)

    sc.setJobDescription("addim 6 - yaz (partitionBy day)")
    t0 = time.perf_counter()
    trips.write.partitionBy("day").mode("overwrite").parquet(naive_dir)
    result["write_naive_s"] = round(time.perf_counter() - t0, 2)
    result["naive"] = count_files(naive_dir)

    sc.setJobDescription("addim 6 - yaz (repartition day + partitionBy day)")
    t0 = time.perf_counter()
    trips.repartition("day").write.partitionBy("day").mode("overwrite").parquet(compact_dir)
    result["write_compact_s"] = round(time.perf_counter() - t0, 2)
    result["compact"] = count_files(compact_dir)

    # partition pruning
    sample_day = "2026-02-10"
    lake = spark.read.parquet(compact_dir)
    one_day = lake.filter(F.col("day") == F.lit(sample_day).cast("date"))
    plan = explain_text(one_day)
    save_text("step6_plan_pruning.txt", plan)
    result["pruning_in_plan"] = "PartitionFilters" in plan and sample_day in plan.replace("DATE '", "").replace("'", "")
    result["one_day_rows"] = one_day.count()
    result["pruning"] = timed(spark, "addim 6 - bir gun (pruning)", lambda: spark.read.parquet(compact_dir).filter(F.col("day") == F.lit(sample_day).cast("date")).agg(F.sum("fare")).collect())
    result["full_scan"] = timed(spark, "addim 6 - butun lake (pruning yox)", lambda: spark.read.parquet(compact_dir).filter(F.col("fare") > 0).agg(F.sum("fare")).collect())

    # Spark ve DuckDB: eyni sorgu (rayon x gun)
    zones = spark.read.csv(zones_path(sid), header=True, inferSchema=True)

    def spark_query():
        t = clean(read_trips(spark, trips_path(sid)))
        return (
            t.join(F.broadcast(zones), t.pickup_zone == zones.zone_id)
            .groupBy("district", "day")
            .agg(F.count("*").alias("trips"), F.round(F.sum("fare"), 2).alias("revenue"), F.round(F.avg("distance_km"), 3).alias("avg_distance_km"))
        )

    result["spark_query"] = timed(spark, "addim 6 - Spark sorgusu", lambda: spark_query().collect())
    spark_rows = {(r[0], str(r[1])): (r[2], r[3], r[4]) for r in spark_query().collect()}

    duck_times = []
    for _ in range(RUNS + 1):
        t0 = time.perf_counter()
        duck_rows_raw = duckdb_query(sid)
        duck_times.append(time.perf_counter() - t0)
    duck_rows = {(r[0], str(r[1])): (r[2], r[3], r[4]) for r in duck_rows_raw}
    result["duckdb_query"] = {"median_s": statistics.median(duck_times[1:]), "runs_s": duck_times[1:]}
    result["duckdb_same_result"] = (
        set(spark_rows) == set(duck_rows)
        and all(spark_rows[k][0] == duck_rows[k][0] and abs(spark_rows[k][1] - duck_rows[k][1]) < 0.01 for k in spark_rows)
    )
    result["result_rows"] = len(spark_rows)

    save_json("step6.json", result)
    for k, v in result.items():
        print(f"{k}: {v}")
    hold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
