import contextlib
import io
import os

import psutil

from common import get_sid, save_json, trips_path, zones_path
from spark_utils import get_spark, hold, read_trips


def main():
    sid = get_sid()
    spark = get_spark(sid)
    trips = read_trips(spark, trips_path(sid))
    zones = spark.read.csv(zones_path(sid), header=True, inferSchema=True)

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        trips.printSchema()
    rows = trips.count()
    info = {
        "app_name": spark.sparkContext.appName,
        "master": spark.sparkContext.master,
        "spark_version": spark.version,
        "cpu_cores": os.cpu_count(),
        "ram_gb": round(psutil.virtual_memory().total / 1024**3, 1),
        "trips_rows": rows,
        "trips_partitions": trips.rdd.getNumPartitions(),
        "zones_rows": zones.count(),
        "schema": buf.getvalue(),
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "shuffle_partitions_default": spark.conf.get("spark.sql.shuffle.partitions"),
    }
    save_json("step1.json", info)
    for k, v in info.items():
        print(f"{k}: {v}")
    hold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
