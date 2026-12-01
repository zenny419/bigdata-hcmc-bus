import sys
import time
from pyspark.sql import SparkSession, functions as F

D1 = "2025-03-21"
D2 = "2025-04-20"
EXCLUDE = ["2025-04-07"]
HOLIDAYS = ["2025-04-07", "2025-04-30", "2025-05-01"]
WIN = "10 minutes"
SLIDE = "5 minutes"
SLOT_0700 = 84
OUT_CSV = "/home/iceberg/notebooks/bus/out_stream_baseline_city.csv"

spark = SparkSession.builder.appName("07a_baseline").getOrCreate()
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

cw = (w.groupBy("day_type", "w_date", "slot")
      .agg(F.countDistinct("vehicle").alias("n_veh"), F.count("*").alias("n_msgs"))
      .cache())

city = (cw.groupBy("day_type", "slot")
        .agg(F.count("*").alias("n_days"),
             F.expr("percentile(n_veh, 0.5)").alias("med_veh"),
             F.expr("percentile(n_veh, 0.1)").alias("p10_veh"),
             F.avg("n_msgs").alias("mean_msgs"))
        .withColumn("start_hhmm", F.format_string("%02d:%02d", (F.col("slot") / 12).cast("int"), (F.col("slot") % 12) * 5))
        .orderBy("day_type", "slot"))
city.writeTo("demo.bus.baseline_city_10min").createOrReplace()

nwin = (cw.withColumn("w_hour", (F.col("slot") / 12).cast("int"))
        .groupBy("day_type", "w_hour").agg(F.count("*").alias("n_win")))

mov = F.col("is_stationary") == F.lit(False)
spd = F.col("calc_speed_kmh")
cellw = (w.where(F.col("h3_r8").isNotNull())
         .groupBy("day_type", "w_date", "slot", "w_hour", "h3_r8")
         .agg(F.countDistinct("vehicle").alias("n_veh"),
              F.sum(F.when(mov & spd.isNotNull(), 1).otherwise(0)).alias("n_mov"),
              F.sum(F.when(mov, spd)).alias("s_spd"),
              F.sum(F.when(mov, spd * spd)).alias("s_spd2")))

cell = (cellw.groupBy("day_type", "w_hour", "h3_r8")
        .agg(F.sum("n_veh").alias("sum_veh"),
             F.count("*").alias("n_win_seen"),
             F.sum("n_mov").alias("n_mov"),
             F.sum("s_spd").alias("s_spd"),
             F.sum("s_spd2").alias("s_spd2"))
        .join(F.broadcast(nwin), ["day_type", "w_hour"])
        .withColumn("mean_veh_10min", F.col("sum_veh") / F.col("n_win"))
        .withColumn("mean_spd", F.when(F.col("n_mov") > 0, F.col("s_spd") / F.col("n_mov")))
        .withColumn("std_spd", F.when(F.col("n_mov") > 0, F.sqrt(F.greatest(F.lit(0.0), F.col("s_spd2") / F.col("n_mov") - F.col("mean_spd") * F.col("mean_spd"))))))
cell.writeTo("demo.bus.baseline_cell_hour").createOrReplace()

ct = spark.table("demo.bus.baseline_city_10min")
ct.toPandas().to_csv(OUT_CSV, index=False)
rows = ct.collect()
n_city_rows = len(rows)
n_days_wd = max([r.n_days for r in rows if r.day_type == "weekday"], default=0)
n_days_we = max([r.n_days for r in rows if r.day_type == "weekend"], default=0)
med_wd_0700 = next((r.med_veh for r in rows if r.day_type == "weekday" and r.slot == SLOT_0700), None)
med_we_0700 = next((r.med_veh for r in rows if r.day_type == "weekend" and r.slot == SLOT_0700), None)
n_excl = cw.where(F.date_format("w_date", "yyyy-MM-dd").isin(EXCLUDE)).count()

cc = spark.table("demo.bus.baseline_cell_hour")
a = cc.agg(F.countDistinct("h3_r8").alias("n_cells"), F.count("*").alias("n_rows"),
           (F.sum("s_spd") / F.sum("n_mov")).alias("spd")).first()
seconds = round(time.time() - t0, 1)

print(f"RESULT seconds={seconds} n_days_wd={n_days_wd} n_days_we={n_days_we} n_city_rows={n_city_rows} "
      f"med_wd_0700={med_wd_0700} med_we_0700={med_we_0700} n_excl_windows={n_excl} "
      f"n_cells={a.n_cells} n_cell_rows={a.n_rows} mean_spd_all={round(a.spd, 2) if a.spd else None}")

ok = (n_excl == 0 and n_days_wd <= 20 and n_days_we <= 10 and n_city_rows <= 576
      and med_wd_0700 is not None and 300 <= med_wd_0700 <= 450
      and a.spd is not None and 5 <= a.spd <= 40)
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
sys.exit(0 if ok else 1)
