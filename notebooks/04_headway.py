import time

import h3
import pandas as pd
from pyspark.sql import SparkSession, Window, functions as F

SILVER, TRIPS, COVER = "demo.bus.gps_silver", "demo.bus.trips", "demo.bus.hourly_coverage"
CKPT, HEAD = "demo.bus.route_checkpoints", "demo.bus.headways"
OUT = "/home/iceberg/notebooks/bus"

BASELINE = ("2025-03-21", "2025-04-20")
EXCLUDE_BASELINE = ["2025-04-07"]
TOP_K, MIN_AB_KM, MIN_FREQ = 40, 2.0, 0.5
MAX_HEADWAY_MIN, BUNCH_RATIO = 120.0, 0.25


def period_col(d):
    return (F.when(d.between("2025-04-21", "2025-04-30"), "2_parade_week")
             .when(d.between("2025-05-01", "2025-05-04"), "3_may_day_holiday")
             .when(d >= "2025-05-05", "4_post_holiday")
             .when(d.isin(EXCLUDE_BASELINE), "0_hung_kings_day")
             .otherwise("1_baseline"))


def main():
    t0 = time.time()
    spark = (SparkSession.builder.appName("04-headway")
             .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
             .config("spark.sql.shuffle.partitions", "32")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    trips = spark.table(TRIPS).where(F.col("route_id").isNotNull())
    base = trips.where(F.col("event_date").between(*BASELINE)
                       & ~F.col("event_date").isin(EXCLUDE_BASELINE) & ~F.col("touches_gap"))

    n_trips = base.groupBy("route_id", "route_no").agg(F.count("*").alias("n_trips"))
    freq = (base.select("route_id", F.explode("cells_r9").alias("cell"))
                .groupBy("route_id", "cell").count()
                .join(n_trips, "route_id")
                .withColumn("freq", F.col("count") / F.col("n_trips"))
                .withColumn("rk", F.row_number().over(
                    Window.partitionBy("route_id").orderBy(F.desc("freq"))))
                .where(f"rk <= {TOP_K} AND freq >= {MIN_FREQ}")
                .toPandas())

    rows = []
    for (rid, rno, nt), g in freq.groupby(["route_id", "route_no", "n_trips"]):
        cells = g[["cell", "freq"]].values.tolist()
        best = None
        for i in range(len(cells)):
            for j in range(i + 1, len(cells)):
                (ca, fa), (cb, fb) = cells[i], cells[j]
                dkm = h3.great_circle_distance(h3.cell_to_latlng(ca), h3.cell_to_latlng(cb), unit="km")
                if dkm < MIN_AB_KM:
                    continue
                key = (min(fa, fb), dkm)
                if best is None or key > best[0]:
                    best = (key, ca, cb, fa, fb, dkm)
        if best:
            rows.append(dict(route_id=rid, route_no=rno, n_trips_baseline=int(nt), cell_a=best[1],
                             cell_b=best[2], freq_a=round(best[3], 3), freq_b=round(best[4], 3),
                             dist_ab_km=round(best[5], 2)))
        else:
            print(f"[headway] route {rno}: no checkpoint pair found", flush=True)
    ck = spark.createDataFrame(pd.DataFrame(rows))
    ck.writeTo(CKPT).using("iceberg").createOrReplace()
    print(f"[headway] {len(rows)} routes have checkpoints", flush=True)

    cells = (ck.select("route_id", F.col("cell_a").alias("h3_r9"), F.lit("A").alias("which"))
               .unionByName(ck.select("route_id", F.col("cell_b").alias("h3_r9"), F.lit("B").alias("which"))))
    veh = trips.select("vehicle", "route_id").distinct()
    pts = (spark.table(SILVER).where(~F.col("is_stationary"))
           .select("vehicle", "event_date", "ts", "h3_r9")
           .join(F.broadcast(veh), "vehicle")
           .join(F.broadcast(cells), ["route_id", "h3_r9"]))
    tr = trips.select("vehicle", "event_date", "trip_seq", "start_ts", "end_ts", "route_id", "route_no")
    passes = (pts.join(tr, ["vehicle", "event_date", "route_id"])
                 .where(F.col("ts").between(F.col("start_ts"), F.col("end_ts")))
                 .groupBy("route_id", "route_no", "vehicle", "event_date", "trip_seq")
                 .pivot("which", ["A", "B"]).agg(F.min("ts"))
                 .where(F.col("A").isNotNull() & F.col("B").isNotNull())
                 .withColumn("direction", F.when(F.col("A") < F.col("B"), "AB").otherwise("BA"))
                 .withColumnRenamed("A", "pass_ts").drop("B"))

    w = Window.partitionBy("route_id", "direction", "event_date").orderBy("pass_ts")
    gaps = (spark.table(COVER).where("is_gap").groupBy("event_date")
            .agg(F.collect_list("hour").alias("gap_hours")))
    hw = (passes.withColumn("prev_ts", F.lag("pass_ts").over(w))
                .where(F.col("prev_ts").isNotNull())
                .withColumn("headway_min",
                            (F.unix_timestamp("pass_ts") - F.unix_timestamp("prev_ts")) / 60.0)
                .join(F.broadcast(gaps), "event_date", "left")
                .withColumn("hit_gap", F.coalesce(F.exists(
                    F.sequence(F.hour("prev_ts"), F.hour("pass_ts")),
                    lambda h: F.array_contains(F.col("gap_hours"), h)), F.lit(False)))
                .where(~F.col("hit_gap") & (F.col("headway_min") <= MAX_HEADWAY_MIN))
                .withColumn("hour", F.hour("pass_ts"))
                .withColumn("day_type", F.when(F.dayofweek("event_date").isin(1, 7), "weekend")
                            .otherwise("weekday"))
                .withColumn("period", period_col(F.col("event_date").cast("string")))
                .drop("gap_hours", "hit_gap")
                .cache())

    keys = ["route_id", "direction", "day_type", "hour"]
    ref = (hw.where("period = '1_baseline'").groupBy(*keys)
             .agg(F.percentile_approx("headway_min", 0.5).alias("hw_baseline_p50"),
                  F.count("*").alias("n_baseline"))
             .where("n_baseline >= 10"))
    hw = (hw.join(F.broadcast(ref), keys, "left")
            .withColumn("is_bunched", F.col("headway_min") < BUNCH_RATIO * F.col("hw_baseline_p50"))
            .select("route_id", "route_no", "direction", "event_date", "day_type", "period", "hour",
                    "vehicle", "trip_seq", "prev_ts", "pass_ts",
                    F.round("headway_min", 2).alias("headway_min"), "hw_baseline_p50", "is_bunched"))
    hw.writeTo(HEAD).using("iceberg").partitionedBy(F.col("event_date")).createOrReplace()

    h = spark.table(HEAD)
    agg = [F.count("*").alias("n_headway"),
           F.round(F.percentile_approx("headway_min", 0.5), 1).alias("p50_min"),
           F.round(F.percentile_approx("headway_min", 0.9), 1).alias("p90_min"),
           F.round(100 * F.avg(F.col("is_bunched").cast("int")), 2).alias("pct_bunched"),
           F.countDistinct("route_id").alias("n_routes")]
    by_day = (h.groupBy("event_date", "day_type", "period").agg(*agg).orderBy("event_date").toPandas())
    by_period = (h.groupBy("period", "day_type").agg(*agg).orderBy("period", "day_type").toPandas())
    by_day.to_csv(f"{OUT}/out_headway_by_day.csv", index=False)
    by_period.to_csv(f"{OUT}/out_headway_by_period.csv", index=False)

    pd.set_option("display.width", 200)
    print(spark.table(CKPT).orderBy("route_no").toPandas().to_string(index=False), flush=True)
    print(by_period.to_string(index=False), flush=True)
    print(f"[headway] Done in {(time.time() - t0) / 60:.1f} min.", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
