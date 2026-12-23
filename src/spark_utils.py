import contextlib
import io
import os
import statistics
import sys
import time

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import RUNS


def get_spark(sid, aqe=None, shuffle_partitions=None, broadcast_threshold=None):
    builder = (
        SparkSession.builder.appName(f"w5_{sid}")
        .master("local[*]")
        .config("spark.driver.memory", os.environ.get("W5_DRIVER_MEMORY", "2g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.ui.enabled", "true")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    if aqe is not None:
        spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
    if shuffle_partitions is not None:
        spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))
    if broadcast_threshold is not None:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(broadcast_threshold))
    return spark


def hold(spark):
    # Spark UI yalniz proqram isleyende acigdir; screenshot ucun gozleyir
    if "--hold" in sys.argv:
        print(f"\nSpark UI: {spark.sparkContext.uiWebUrl}  (app: {spark.sparkContext.appName})")
        input("Screenshot cekin, sonra Enter basin...")


def explain_text(df, mode="formatted"):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode)
    return buf.getvalue()


def timed(spark, label, action, runs=None):
    # her olcu: description verilir (Spark UI-da gorunur), 1 qizinma + runs olcu, median
    runs = runs or RUNS
    spark.sparkContext.setJobDescription(label)
    action()
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        action()
        times.append(time.perf_counter() - t0)
    return {"label": label, "median_s": statistics.median(times), "runs_s": times}


def stage_task_stats(spark, job_group):
    # Spark REST API ile job qrupunun son (netice) stage-inin task muddetleri
    sc = spark.sparkContext
    app_id = sc.applicationId
    base = sc.uiWebUrl.replace("http://", "http://127.0.0.1:") if False else sc.uiWebUrl
    host_port = base.split("//")[1].split(":")[-1]
    api = f"http://127.0.0.1:{host_port}/api/v1/applications/{app_id}"
    best = None
    for job_id in sc.statusTracker().getJobIdsForGroup(job_group):
        info = sc.statusTracker().getJobInfo(job_id)
        for stage_id in info.stageIds:
            try:
                tasks = requests.get(f"{api}/stages/{stage_id}/0/taskList", params={"length": 100000}, timeout=10).json()
            except Exception:
                continue
            durations = sorted(t.get("duration", 0) for t in tasks if t.get("status") == "SUCCESS")
            if not durations:
                continue
            total = sum(durations)
            # netice stage-i (shuffle-dan sonraki, en son stage) secilir: skew burada gorunur
            if best is None or stage_id > best["stage_id"]:
                best = {
                    "stage_id": stage_id,
                    "tasks": len(durations),
                    "max_ms": durations[-1],
                    "median_ms": statistics.median(durations),
                    "p90_ms": durations[int(0.9 * (len(durations) - 1))],
                    "total_ms": total,
                }
    if best:
        best["max_over_median"] = round(best["max_ms"] / max(best["median_ms"], 1), 1)
    return best


def read_trips(spark, path):
    return spark.read.parquet(path)


def clean(df):
    # Python UDF yoxdur: yalniz daxili funksiyalar
    df = df.withColumn("payment", F.lower(F.trim(F.col("payment"))))
    valid = (
        F.col("fare").isNotNull()
        & F.col("distance_km").isNotNull()
        & F.col("pickup_zone").isNotNull()
        & F.col("pickup_ts").isNotNull()
        & (F.col("fare") > 0)
        & (F.col("distance_km") > 0)
    )
    return df.filter(valid).withColumn("day", F.to_date("pickup_ts"))
