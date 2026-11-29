import argparse
import csv
import os
import time

from pyspark.sql import SparkSession, Window, functions as F, types as T

BRONZE = "demo.bus.gps_bronze"
SILVER = "demo.bus.gps_silver"
LOG_CSV = "/home/iceberg/notebooks/bus/out_silver_log.csv"

LON_MIN, LON_MAX = 106.30, 107.10
LAT_MIN, LAT_MAX = 10.30, 11.20
MAX_KMH = 120.0
STAT_WINDOW_S = 600
STAT_RADIUS_M = 100.0


def build_spark():
    return (SparkSession.builder.appName("02-silver")
            .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
            .config("spark.sql.shuffle.partitions", "16")
            .config("spark.sql.adaptive.enabled", "true")
            .getOrCreate())


def haversine_m(lat1, lon1, lat2, lon2):
    """Distance (m) between two points, written with Spark functions so it runs in the JVM."""
    r = 6371000.0
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi = p2 - p1
    dlmb = F.radians(lon2) - F.radians(lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dlmb / 2) ** 2
    return 2 * r * F.asin(F.sqrt(a))


def make_h3_udfs():
    """H3 via the Python library (the image has no H3 Java jar).
    pandas_udf works on Arrow batches, so it is many times faster than a plain udf."""
    import h3
    try:
        import pandas as pd
        from pyspark.sql.functions import pandas_udf

        def mk(res):
            @pandas_udf(T.StringType())
            def f(lat: pd.Series, lon: pd.Series) -> pd.Series:
                return pd.Series([h3.latlng_to_cell(a, b, res) for a, b in zip(lat.values, lon.values)])
            return f
        return mk(8), mk(9)
    except ImportError:
        return (F.udf(lambda a, b: h3.latlng_to_cell(a, b, 8), T.StringType()),
                F.udf(lambda a, b: h3.latlng_to_cell(a, b, 9), T.StringType()))


def add_motion(df):
    """dt_s, dist_m, calc_speed_kmh relative to the previous point of the same vehicle."""
    w = Window.partitionBy("vehicle").orderBy("datetime")
    prev_lat, prev_lon, prev_t = F.lag("lat").over(w), F.lag("lon").over(w), F.lag("datetime").over(w)
    df = (df.withColumn("dt_s", (F.col("datetime") - prev_t).cast("int"))
            .withColumn("dist_m", haversine_m(prev_lat, prev_lon, F.col("lat"), F.col("lon"))))
    return df.withColumn(
        "calc_speed_kmh",
        F.when(F.col("dt_s") > 0, F.col("dist_m") / F.col("dt_s") * 3.6))


def process_day(spark, day, h3_8, h3_9):
    t0 = time.time()
    raw = (spark.table(BRONZE).where(F.col("event_date") == F.lit(day).cast("date"))
           .select("vehicle", "datetime", "ts", "event_date",
                   F.col("x").cast("double").alias("lon"), F.col("y").cast("double").alias("lat"),
                   "speed", "heading", "ignition", "aircon", "door_up", "door_down")
           .cache())
    n_in = raw.count()
    if n_in == 0:
        raw.unpersist()
        return None

    d1 = raw.where(F.col("vehicle").isNotNull() & F.col("datetime").isNotNull()
                   & F.col("lon").isNotNull() & F.col("lat").isNotNull())
    d2 = d1.where(F.col("lon").between(LON_MIN, LON_MAX) & F.col("lat").between(LAT_MIN, LAT_MAX))
    wdup = Window.partitionBy("vehicle", "datetime").orderBy(F.col("speed").isNull(), F.col("lon"))
    d3 = (d2.withColumn("_rn", F.row_number().over(wdup)).where("_rn = 1").drop("_rn")
            .cache())
    n1, n2, n3 = d1.count(), d2.count(), d3.count()

    d4 = (add_motion(d3)
          .where(F.col("calc_speed_kmh").isNull() | (F.col("calc_speed_kmh") <= MAX_KMH))
          .drop("dt_s", "dist_m", "calc_speed_kmh"))
    d4 = add_motion(d4)

    ws = Window.partitionBy("vehicle").orderBy("datetime").rangeBetween(-STAT_WINDOW_S, 0)
    diag = haversine_m(F.min("lat").over(ws), F.min("lon").over(ws),
                       F.max("lat").over(ws), F.max("lon").over(ws))
    span = F.col("datetime") - F.min("datetime").over(ws)
    out = (d4.withColumn("is_stationary", (diag < STAT_RADIUS_M) & (span >= STAT_WINDOW_S * 0.8))
             .withColumn("h3_r8", h3_8("lat", "lon"))
             .withColumn("h3_r9", h3_9("lat", "lon"))
             .select("vehicle", "datetime", "ts", "event_date", "lon", "lat",
                     "speed", "heading", "ignition", "aircon", "door_up", "door_down",
                     "dt_s", "dist_m", "calc_speed_kmh", "is_stationary", "h3_r8", "h3_r9")
             .repartition(4, "vehicle")
             .sortWithinPartitions("vehicle", "datetime"))

    if not spark.catalog.tableExists(SILVER):
        (out.writeTo(SILVER).using("iceberg")
            .partitionedBy(F.col("event_date"))
            .tableProperty("write.distribution-mode", "none")
            .create())
    else:
        out.writeTo(SILVER).overwritePartitions()

    stats = (spark.table(SILVER).where(F.col("event_date") == F.lit(day).cast("date"))
             .agg(F.count("*").alias("n"), F.sum(F.col("is_stationary").cast("int")).alias("s"),
                  F.countDistinct("vehicle").alias("v"))
             .first())
    raw.unpersist()
    d3.unpersist()
    row = {
        "event_date": day, "n_in": n_in,
        "r1_missing_fields": n_in - n1, "r2_out_of_bbox": n1 - n2, "r3_duplicate": n2 - n3,
        "r4_gps_jump": n3 - stats["n"], "n_out": stats["n"],
        "pct_kept": round(100.0 * stats["n"] / n_in, 2),
        "n_stationary": stats["s"], "n_vehicles": stats["v"], "seconds": round(time.time() - t0, 1),
    }
    return row


def upsert_log(row):
    """Write one row per event_date: a re-run replaces that day's old row instead of appending."""
    rows = []
    if os.path.exists(LOG_CSV):
        with open(LOG_CSV, newline="") as f:
            rows = [r for r in csv.DictReader(f) if r.get("event_date") != row["event_date"]]
    rows.append(row)
    rows.sort(key=lambda r: r["event_date"])
    with open(LOG_CSV, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row), extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dates", help="comma-separated list of days, e.g. 2025-04-23,2025-04-30")
    g.add_argument("--all", action="store_true", help="every day present in Bronze")
    ap.add_argument("--skip-done", action="store_true", help="skip days already in Silver")
    args = ap.parse_args()

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo.bus")
    h3_8, h3_9 = make_h3_udfs()

    if args.all:
        days = [str(r[0]) for r in spark.table(BRONZE).select("event_date").distinct()
                .orderBy("event_date").collect()]
    else:
        days = [d.strip() for d in args.dates.split(",") if d.strip()]
    if args.skip_done and spark.catalog.tableExists(SILVER):
        done = {str(r[0]) for r in spark.table(SILVER).select("event_date").distinct().collect()}
        days = [d for d in days if d not in done]

    print(f"[silver] {len(days)} days to process", flush=True)
    t_all = time.time()
    for i, day in enumerate(days, 1):
        try:
            row = process_day(spark, day, h3_8, h3_9)
        except Exception as e:
            print(f"[silver] {day} ERROR: {e}", flush=True)
            continue
        if row is None:
            print(f"[silver] {day}: no data in Bronze", flush=True)
            continue
        upsert_log(row)
        print(f"[silver] {i}/{len(days)} {day}: {row['n_in']:,} -> {row['n_out']:,} "
              f"({row['pct_kept']}%), {row['n_vehicles']} vehicles, {row['seconds']}s "
              f"| total {(time.time() - t_all) / 60:.1f} min", flush=True)
    print("[silver] Done.", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
