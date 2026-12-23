from pyspark.sql import functions as F

from common import get_sid, save_json, trips_path
from spark_utils import clean, get_spark, hold, read_trips


def main():
    sid = get_sid()
    spark = get_spark(sid)
    spark.sparkContext.setJobDescription("addim 2 - temizleme")
    trips = read_trips(spark, trips_path(sid))

    stats = trips.agg(
        F.count("*").alias("rows"),
        F.sum((F.col("fare") < 0).cast("int")).alias("negative_fare"),
        F.sum((F.col("fare") == 0).cast("int")).alias("zero_fare"),
        F.sum((F.col("distance_km") <= 0).cast("int")).alias("zero_distance"),
        F.sum(F.col("fare").isNull().cast("int")).alias("null_fare"),
        F.sum(F.col("distance_km").isNull().cast("int")).alias("null_distance"),
        F.sum(F.col("pickup_zone").isNull().cast("int")).alias("null_zone"),
        F.countDistinct("trip_id").alias("distinct_trip_id"),
        F.sum((F.col("payment") != F.lower(F.trim(F.col("payment")))).cast("int")).alias("payment_not_normalized"),
    ).first().asDict()

    raw_payment = {r["payment"]: r["n"] for r in trips.groupBy("payment").agg(F.count("*").alias("n")).collect()}
    cleaned = clean(trips)
    norm_payment = {r["payment"]: r["n"] for r in cleaned.groupBy("payment").agg(F.count("*").alias("n")).collect()}
    cleaned_rows = cleaned.count()

    result = {
        "stats": stats,
        "raw_payment_values": {repr(k): v for k, v in raw_payment.items()},
        "normalized_payment_values": norm_payment,
        "cleaned_rows": cleaned_rows,
        "removed_rows": stats["rows"] - cleaned_rows,
        "removed_pct": round((stats["rows"] - cleaned_rows) / stats["rows"] * 100, 4),
    }
    save_json("step2.json", result)
    for k, v in result.items():
        print(f"{k}: {v}")
    hold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
