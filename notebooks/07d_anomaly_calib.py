import sys
import time
from pyspark.sql import SparkSession, functions as F

D1 = "2025-03-21"
D2 = "2025-04-20"
EXCLUDE = ["2025-04-07"]
HOLIDAYS = ["2025-04-07", "2025-04-30", "2025-05-01"]
WIN = "10 minutes"
SLIDE = "5 minutes"
MIN_MOV = 30
MIN_VEH = 3
MIN_BASE_SPD = 5.0
QS = [0.001, 0.005, 0.01, 0.05, 0.5, 0.95, 0.99, 0.995, 0.999]
SLOW_T = [0.2, 0.3, 0.4, 0.5]
CROWD_T = [2.0, 3.0, 4.0, 5.0]

spark = SparkSession.builder.appName("07d_anomaly_calib").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
t0 = time.time()


def day_type(c):
    return F.when(F.dayofweek(c).isin(1, 7) | F.date_format(c, "yyyy-MM-dd").isin(HOLIDAYS), "weekend").otherwise("weekday")


d1 = F.lit(D1).cast("date")
d2 = F.lit(D2).cast("date")

pts = (spark.table("demo.bus.gps_silver")
       .where((F.col("event_date") >= F.date_sub(d1, 1)) & (F.col("event_date") <= F.date_add(d2, 1)))
       .select("vehicle", "ts", "h3_r8", "calc_speed_kmh", "is_stationary"))

gap = spark.table("demo.bus.hourly_coverage").where("is_gap")
gs = gap.select(F.col("event_date").alias("gs_date"), F.col("hour").alias("gs_hour")).distinct()
ge = gap.select(F.col("event_date").alias("ge_date"), F.col("hour").alias("ge_hour")).distinct()

w = (pts.withColumn("w", F.window("ts", WIN, SLIDE))
     .withColumn("w_start", F.col("w.start"))
     .withColumn("w_last", F.col("w.end") - F.expr("INTERVAL 1 SECOND"))
     .withColumn("w_date", F.to_date("w_start"))
     .withColumn("w_hour", F.hour("w_start"))
     .withColumn("slot", ((F.hour("w_start") * 60 + F.minute("w_start")) / 5).cast("int"))
     .withColumn("l_date", F.to_date("w_last"))
     .withColumn("l_hour", F.hour("w_last"))
     .where((F.col("w_date") >= d1) & (F.col("w_date") <= d2))
     .where(~F.date_format("w_date", "yyyy-MM-dd").isin(EXCLUDE))
     .join(F.broadcast(gs), (F.col("w_date") == F.col("gs_date")) & (F.col("w_hour") == F.col("gs_hour")), "left_anti")
     .join(F.broadcast(ge), (F.col("l_date") == F.col("ge_date")) & (F.col("l_hour") == F.col("ge_hour")), "left_anti")
     .withColumn("day_type", day_type(F.col("w_date"))))

mov = F.col("is_stationary") == F.lit(False)
spd = F.col("calc_speed_kmh")
cellw = (w.where(F.col("h3_r8").isNotNull())
         .groupBy("day_type", "w_date", "slot", "w_hour", "h3_r8")
         .agg(F.countDistinct("vehicle").alias("n_veh"),
              F.sum(F.when(mov & spd.isNotNull(), 1).otherwise(0)).alias("n_mov"),
              F.sum(F.when(mov, spd)).alias("s_spd")))

bc = (spark.table("demo.bus.baseline_cell_hour")
      .select("day_type", "w_hour", "h3_r8", "sum_veh", "mean_veh_10min", "mean_spd"))

r = (cellw.join(F.broadcast(bc), ["day_type", "w_hour", "h3_r8"], "left")
     .withColumn("spd", F.when(F.col("n_mov") > 0, F.col("s_spd") / F.col("n_mov")))
     .withColumn("veh_ratio", F.col("n_veh") / F.col("mean_veh_10min"))
     .withColumn("spd_ratio", F.col("spd") / F.col("mean_spd"))
     .cache())

n_rows = r.count()
n_days = r.select("w_date").distinct().count()
no_base = r.where(F.col("mean_veh_10min").isNull()).count()
sum_veh_rows = r.agg(F.sum("n_veh")).first()[0] or 0
sum_veh_base = bc.agg(F.sum("sum_veh")).first()[0] or 0


def report(name, cond, col, ts, below):
    s = r.where(cond & F.col(col).isNotNull())
    aggs = [F.count("*").alias("n"), F.percentile_approx(col, QS, 10000).alias("q"),
            F.sum(F.when(F.col("spd") == 0, 1).otherwise(0)).alias("zero")]
    for i, t in enumerate(ts):
        hit = (F.col(col) < t) if below else (F.col(col) > t)
        aggs.append(F.sum(F.when(hit, 1).otherwise(0)).alias("c%d" % i))
    g = s.agg(*aggs).first()
    n = g["n"] or 0
    q = "/".join("%.3f" % v for v in g["q"]) if g["q"] else "na"
    print("RESULT_Q set=%s col=%s n=%d per_day=%.1f zero_spd=%d q_0.1/0.5/1/5/50/95/99/99.5/99.9=%s"
          % (name, col, n, n / n_days, g["zero"] or 0, q))
    for i, t in enumerate(ts):
        c = g["c%d" % i] or 0
        print("RESULT_T set=%s col=%s op=%s thr=%.2f hits=%d per_day=%.1f share=%.5f"
              % (name, col, "<" if below else ">", t, c, c / n_days, c / n if n else 0.0))


mv = F.col("n_mov") >= MIN_MOV
vh = F.col("n_veh") >= MIN_VEH
bs = F.col("mean_spd") >= MIN_BASE_SPD
report("S0_mov30", mv, "spd_ratio", SLOW_T, True)
report("S1_mov30_veh3", mv & vh, "spd_ratio", SLOW_T, True)
report("S2_mov30_veh3_base5", mv & vh & bs, "spd_ratio", SLOW_T, True)
report("V0_all", F.lit(True), "veh_ratio", CROWD_T, False)
report("V1_base1", F.col("mean_veh_10min") >= 1, "veh_ratio", CROWD_T, False)
report("V2_base3", F.col("mean_veh_10min") >= 3, "veh_ratio", CROWD_T, False)

z = r.where(mv & (F.col("spd") == 0))
zero_rows = z.count()
zc = (z.groupBy("h3_r8")
      .agg(F.count("*").alias("n"), F.max("n_veh").alias("max_veh"), F.avg("mean_spd").alias("base_spd"))
      .orderBy(F.desc("n")))
zero_cells = zc.count()
for row in zc.limit(8).collect():
    print("RESULT_ZERO h3=%s rows=%d max_veh=%d base_spd=%.1f"
          % (row["h3_r8"], row["n"], row["max_veh"], row["base_spd"] if row["base_spd"] is not None else -1.0))

seconds = round(time.time() - t0, 1)
print("RESULT seconds=%.1f n_rows=%d n_days=%d no_base=%d sum_veh_rows=%d sum_veh_base=%d zero_rows=%d zero_cells=%d"
      % (seconds, n_rows, n_days, no_base, sum_veh_rows, sum_veh_base, zero_rows, zero_cells))
ok = n_rows > 0 and n_days == 30 and no_base == 0 and sum_veh_rows == sum_veh_base
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
sys.exit(0 if ok else 1)
