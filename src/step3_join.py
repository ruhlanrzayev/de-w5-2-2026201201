from pyspark.sql import functions as F

from common import get_sid, save_json, save_text, trips_path, zones_path
from spark_utils import clean, explain_text, get_spark, hold, read_trips, timed

SQL = """
SELECT /*+ BROADCAST(z) */ z.district, t.day,
       COUNT(*) AS trips, ROUND(SUM(t.fare), 2) AS revenue, ROUND(AVG(t.distance_km), 3) AS avg_distance_km
FROM trips t JOIN zones z ON t.pickup_zone = z.zone_id
GROUP BY z.district, t.day
"""


def aggregate(joined):
    return joined.groupBy("district", "day").agg(
        F.count("*").alias("trips"),
        F.round(F.sum("fare"), 2).alias("revenue"),
        F.round(F.avg("distance_km"), 3).alias("avg_distance_km"),
    )


def main():
    sid = get_sid()
    # AQE sondurulur: yoxsa Spark icra zamani SortMergeJoin-i ozu broadcast-a cevire biler
    spark = get_spark(sid, aqe=False)
    trips = clean(read_trips(spark, trips_path(sid)))
    zones = spark.read.csv(zones_path(sid), header=True, inferSchema=True)

    broadcast_df = aggregate(trips.join(F.broadcast(zones), trips.pickup_zone == zones.zone_id))
    trips.createOrReplaceTempView("trips")
    zones.createOrReplaceTempView("zones")
    sql_df = spark.sql(SQL)

    joined_rows = trips.join(F.broadcast(zones), trips.pickup_zone == zones.zone_id).count()
    cleaned_rows = trips.count()

    a = [tuple(r) for r in broadcast_df.orderBy("district", "day").collect()]
    b = [tuple(r) for r in sql_df.orderBy("district", "day").collect()]
    same = a == b

    plan_broadcast = explain_text(broadcast_df)
    plan_sql = explain_text(sql_df)

    # her olcude DataFrame yeniden qurulur: yoxsa Spark evvelki shuffle neticelerini yeniden istifade edir
    def run_broadcast():
        aggregate(trips.join(F.broadcast(zones), trips.pickup_zone == zones.zone_id)).collect()

    t_broadcast = timed(spark, "addim 3 - broadcast join", run_broadcast)

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    plain_df = aggregate(trips.join(zones, trips.pickup_zone == zones.zone_id))
    plan_smj = explain_text(plain_df)
    def run_smj():
        aggregate(trips.join(zones, trips.pickup_zone == zones.zone_id)).collect()

    t_smj = timed(spark, "addim 3 - broadcast-siz (SortMergeJoin)", run_smj)
    same_smj = [tuple(r) for r in plain_df.orderBy("district", "day").collect()] == a

    result = {
        "cleaned_rows": cleaned_rows,
        "joined_rows": joined_rows,
        "result_rows": len(a),
        "dataframe_equals_sql": same,
        "smj_equals_broadcast": same_smj,
        "broadcast_in_plan": "BroadcastHashJoin" in plan_broadcast,
        "broadcast_in_sql_plan": "BroadcastHashJoin" in plan_sql,
        "smj_in_plan": "SortMergeJoin" in plan_smj,
        "time_broadcast": t_broadcast,
        "time_smj": t_smj,
        "first_rows": a[:5],
    }
    save_json("step3.json", result)
    save_text("step3_plan_broadcast.txt", plan_broadcast)
    save_text("step3_plan_sql.txt", plan_sql)
    save_text("step3_plan_sortmerge.txt", plan_smj)
    for k, v in result.items():
        print(f"{k}: {v}")
    hold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
