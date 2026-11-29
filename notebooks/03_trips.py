import argparse
import csv
import os
import time

from pyspark.sql import SparkSession, Window, functions as F

SILVER = "demo.bus.gps_silver"
COVER = "demo.bus.hourly_coverage"
TRIPS = "demo.bus.trips"
MAPPING = "/home/iceberg/bus-data/ref/vehicle_route_mapping.csv"
LOG_CSV = "/home/iceberg/notebooks/bus/out_trips_log.csv"
LOG_FIELDS = ["event_date", "n", "n_vehicles", "p50_min", "p50_km", "p50_kmh", "n_touch_gap", "seconds"]

GAP_MIN_VEHICLES, GAP_MIN_MSGS = 100, 40000
BREAK_S = 300
MIN_TRIP_MIN, MIN_TRIP_KM = 10.0, 2.0


def build_spark():
    return (SparkSession.builder.appName("03-trips")
            .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
            .config("spark.sql.shuffle.partitions", "16")
            .config("spark.sql.adaptive.enabled", "true")
            .getOrCreate())


def build_coverage(spark):
    cov = (spark.table(SILVER)
           .groupBy("event_date", F.hour("ts").alias("hour"))
           .agg(F.countDistinct("vehicle").alias("n_vehicles"), F.count("*").alias("n_msgs"))
           .withColumn("is_gap", F.col("hour").between(6, 21)
                       & ((F.col("n_vehicles") < GAP_MIN_VEHICLES) | (F.col("n_msgs") < GAP_MIN_MSGS))))
    cov.writeTo(COVER).using("iceberg").createOrReplace()
    gaps = (spark.table(COVER).where("is_gap")
            .groupBy("event_date").agg(F.sort_array(F.collect_list("hour")).alias("hours"))
            .orderBy("event_date").collect())
    gap_map = {str(r[0]): list(r[1]) for r in gaps}
    print("[trips] gap hours:", gap_map, flush=True)
    return gap_map


def load_mapping(spark):
    """route_id for vehicles on exactly 1 route; multi-route vehicles get route_id null, n_routes > 1."""
    m = spark.read.option("header", True).csv(MAPPING)
    return (m.groupBy("vehicle")
             .agg(F.countDistinct("route_id").alias("n_routes"),
                  F.first("route_id").alias("_rid"),
                  F.first(F.regexp_replace("route_no", "^0+", "")).alias("_rno"))
             .select("vehicle", "n_routes",
                     F.when(F.col("n_routes") == 1, F.col("_rid")).alias("route_id"),
                     F.when(F.col("n_routes") == 1, F.col("_rno")).alias("route_no")))


def trips_for_day(spark, day, gap_hours, mapping):
    t0 = time.time()
    w = Window.partitionBy("vehicle").orderBy("datetime")
    moving = (spark.table(SILVER)
              .where((F.col("event_date") == F.lit(day).cast("date")) & ~F.col("is_stationary"))
              .select("vehicle", "event_date", "datetime", "ts", "dist_m", "h3_r8", "h3_r9"))
    gap_prev = F.col("datetime") - F.lag("datetime").over(w)
    seg = (moving.withColumn("_new", F.when(gap_prev.isNull() | (gap_prev > BREAK_S), 1).otherwise(0))
                 .withColumn("trip_seq", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, 0)))
                 .withColumn("_d", F.when(F.col("_new") == 1, 0.0).otherwise(F.coalesce("dist_m", F.lit(0.0)))))

    trips = (seg.groupBy("vehicle", "event_date", "trip_seq")
                .agg(F.min("ts").alias("start_ts"), F.max("ts").alias("end_ts"),
                     F.count("*").alias("n_points"),
                     (F.sum("_d") / 1000).alias("dist_km"),
                     F.min_by("h3_r8", "datetime").alias("start_h3_r8"),
                     F.max_by("h3_r8", "datetime").alias("end_h3_r8"),
                     F.collect_set("h3_r9").alias("cells_r9"))
                .withColumn("duration_min",
                            (F.unix_timestamp("end_ts") - F.unix_timestamp("start_ts")) / 60.0)
                .where((F.col("duration_min") >= MIN_TRIP_MIN) & (F.col("dist_km") >= MIN_TRIP_KM))
                .withColumn("avg_speed_kmh", F.col("dist_km") / (F.col("duration_min") / 60.0)))

    gaps = F.array(*[F.lit(h) for h in gap_hours]) if gap_hours else F.array().cast("array<int>")
    trips = (trips.withColumn("touches_gap", F.exists(F.sequence(F.hour("start_ts"), F.hour("end_ts")),
                                                      lambda h: F.array_contains(gaps, h)))
                  .join(F.broadcast(mapping), "vehicle", "left")
                  .select("vehicle", "event_date", "trip_seq", "start_ts", "end_ts",
                          F.round("duration_min", 1).alias("duration_min"),
                          F.round("dist_km", 2).alias("dist_km"),
                          F.round("avg_speed_kmh", 1).alias("avg_speed_kmh"),
                          "n_points", "start_h3_r8", "end_h3_r8", "cells_r9",
                          "route_id", "route_no", "n_routes", "touches_gap"))

    if not spark.catalog.tableExists(TRIPS):
        trips.writeTo(TRIPS).using("iceberg").partitionedBy(F.col("event_date")).create()
    else:
        trips.writeTo(TRIPS).overwritePartitions()

    s = (spark.table(TRIPS).where(F.col("event_date") == F.lit(day).cast("date"))
         .agg(F.count("*").alias("n"), F.countDistinct("vehicle").alias("n_vehicles"),
              F.percentile_approx("duration_min", 0.5).alias("p50_min"),
              F.percentile_approx("dist_km", 0.5).alias("p50_km"),
              F.percentile_approx("avg_speed_kmh", 0.5).alias("p50_kmh"),
              F.sum(F.col("touches_gap").cast("int")).alias("n_touch_gap"))
         .first().asDict())
    s.update(event_date=day, seconds=round(time.time() - t0, 1))
    return s


def upsert_log(new_rows):
    """One row per event_date: days processed in this run replace their old rows."""
    days = {r["event_date"] for r in new_rows}
    rows = []
    if os.path.exists(LOG_CSV):
        with open(LOG_CSV, newline="") as f:
            rows = [r for r in csv.DictReader(f) if r.get("event_date") not in days]
    rows = sorted(rows + new_rows, key=lambda r: r["event_date"])
    with open(LOG_CSV, "w", newline="") as f:
        wr = csv.DictWriter(f, fieldnames=LOG_FIELDS, extrasaction="ignore")
        wr.writeheader()
        wr.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dates", help="comma-separated list of days, e.g. 2025-04-23,2025-04-30")
    g.add_argument("--all", action="store_true", help="every day present in Silver")
    args = ap.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    gap_map = build_coverage(spark)
    mapping = load_mapping(spark).cache()

    if args.all:
        days = [str(r[0]) for r in spark.table(SILVER).select("event_date").distinct()
                .orderBy("event_date").collect()]
    else:
        days = [d.strip() for d in args.dates.split(",") if d.strip()]

    rows, t_all = [], time.time()
    for i, day in enumerate(days, 1):
        try:
            s = trips_for_day(spark, day, gap_map.get(day, []), mapping)
        except Exception as e:
            print(f"[trips] {day} ERROR: {e}", flush=True)
            continue
        rows.append(s)
        print(f"[trips] {i}/{len(days)} {day}: {s['n']} trips, {s['n_vehicles']} vehicles, "
              f"median {s['p50_min']} min / {s['p50_km']} km / {s['p50_kmh']} km/h, "
              f"touching gap hours {s['n_touch_gap']}, {s['seconds']}s "
              f"| total {(time.time() - t_all) / 60:.1f} min", flush=True)

    if rows:
        upsert_log(rows)
    print("[trips] Done.", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
