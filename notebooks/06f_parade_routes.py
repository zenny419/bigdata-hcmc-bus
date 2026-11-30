import time
from pyspark.sql import SparkSession, functions as F

MIN_CELLS = 20
CORE_SHARE = 0.20
MIN_VEH = 3
MIN_VD_BUILD = 50
MARGIN = 0.05
MAPPING = "/home/iceberg/bus-data/ref/vehicle_route_mapping.csv"
OUT_DAY = "/home/iceberg/notebooks/bus/out_lsh_parade_route_day.csv"
OUT_HOUR = "/home/iceberg/notebooks/bus/out_lsh_parade_route_hour.csv"

spark = SparkSession.builder.appName("06f_parade_routes").getOrCreate()
t0 = time.time()


def between(a, b):
    return F.col("event_date").between(F.to_date(F.lit(a)), F.to_date(F.lit(b)))


period = (F.when(between("2025-03-21", "2025-04-06"), "build")
          .when(between("2025-04-08", "2025-04-20"), "calib")
          .when(between("2025-04-21", "2025-05-01"), "parade")
          .when(between("2025-05-02", "2025-05-10"), "post")
          .otherwise("other"))

single = (spark.read.option("header", True).csv(MAPPING)
          .groupBy("vehicle")
          .agg(F.countDistinct("route_id").alias("n"), F.min("route_id").alias("route_id"))
          .where("n = 1")
          .select("vehicle", "route_id"))

vd = (spark.table("demo.bus.vehicle_day_cells")
      .where(F.col("n_cells") >= MIN_CELLS)
      .join(F.broadcast(single), "vehicle")
      .select("vehicle", "event_date", "route_id", "cells", F.size("cells").alias("n_cells"))
      .withColumn("period", period)
      .cache())

build = vd.where(F.col("period") == "build")
routes = (build.groupBy("route_id")
          .agg(F.count("*").alias("n_vd_route"), F.countDistinct("vehicle").alias("n_veh_route"))
          .where((F.col("n_veh_route") >= MIN_VEH) & (F.col("n_vd_route") >= MIN_VD_BUILD)))

core_new = (build.join(F.broadcast(routes), "route_id")
            .select("route_id", "n_vd_route", F.explode("cells").alias("cell"))
            .groupBy("route_id", "n_vd_route", "cell")
            .agg(F.count("*").alias("n_vd_cell"))
            .withColumn("share", F.col("n_vd_cell") / F.col("n_vd_route"))
            .where(F.col("share") >= CORE_SHARE))
core_new.writeTo("demo.bus.route_core_cells").createOrReplace()
core = spark.table("demo.bus.route_core_cells")
core_arr = core.groupBy("route_id").agg(F.sort_array(F.collect_set("cell")).alias("core"))

score_new = (vd.join(F.broadcast(core_arr), "route_id")
             .withColumn("n_core", F.size("core"))
             .withColumn("n_inter", F.size(F.array_intersect("cells", "core")))
             .withColumn("j", F.col("n_inter") / (F.col("n_cells") + F.col("n_core") - F.col("n_inter")))
             .withColumn("out_share", (F.col("n_cells") - F.col("n_inter")) / F.col("n_cells"))
             .select("vehicle", "event_date", "route_id", "period", "n_cells", "n_core", "n_inter", "j", "out_share"))
score_new.writeTo("demo.bus.parade_vd_score").createOrReplace()
score = spark.table("demo.bus.parade_vd_score")

rd0 = (score.groupBy("route_id", "event_date", "period")
       .agg(F.count("*").alias("n_veh"),
            F.expr("percentile(out_share, 0.5)").alias("med_out"),
            F.expr("percentile(j, 0.5)").alias("med_j")))
base = (rd0.where((F.col("period") == "build") & (F.col("n_veh") >= MIN_VEH))
        .groupBy("route_id")
        .agg(F.max("med_out").alias("base_max"), F.expr("percentile(med_out, 0.5)").alias("base_med")))
rd = (rd0.join(F.broadcast(base), "route_id")
      .withColumn("excess", F.col("med_out") - F.col("base_max"))
      .withColumn("flag", ((F.col("n_veh") >= MIN_VEH) & (F.col("excess") >= MARGIN)).cast("int"))
      .cache())

pdf = rd.orderBy("route_id", "event_date").toPandas().round(4)
pdf.to_csv(OUT_DAY, index=False)

rinfo = (core.groupBy("route_id")
         .agg(F.count("*").alias("n_core"), F.max("n_vd_route").alias("n_vd_route"))
         .join(base, "route_id", "left")
         .orderBy("route_id")
         .toPandas())
for r in rinfo.itertuples():
    print(f"RESULT_ROUTE route={r.route_id} n_vd_build={r.n_vd_route} n_core={r.n_core} base_med={r.base_med:.4f} base_max={r.base_max:.4f}")

ok = pdf[pdf.n_veh >= MIN_VEH]
for p in ["build", "calib", "parade", "post"]:
    s = ok[ok.period == p]
    n = len(s)
    nf = int(s.flag.sum())
    print(f"RESULT_PERIOD period={p} n_route_days={n} n_flag={nf} rate={nf / max(n, 1):.4f} n_routes_flag={s[s.flag == 1].route_id.nunique()} med_out={s.med_out.median():.4f} med_j={s.med_j.median():.4f}")

flags = pdf[(pdf.flag == 1) & (pdf.period != "build")].sort_values("excess", ascending=False)
for r in flags.head(25).itertuples():
    print(f"RESULT_FLAG route={r.route_id} date={r.event_date} period={r.period} n_veh={r.n_veh} med_out={r.med_out:.4f} base_max={r.base_max:.4f} excess={r.excess:.4f} med_j={r.med_j:.4f}")

flagged = rd.where((F.col("flag") == 1) & (F.col("period") != "build")).select("route_id", "event_date")
gaps = spark.table("demo.bus.hourly_coverage").where("is_gap").select("event_date", "hour")
core_flag = core.select("route_id", "cell", F.lit(1).alias("in_core"))
pts = (spark.table("demo.bus.gps_silver")
       .where(F.col("is_stationary") == False)
       .join(F.broadcast(single), "vehicle")
       .join(F.broadcast(flagged), ["route_id", "event_date"])
       .select("route_id", "event_date", F.hour("ts").alias("hour"), "vehicle", F.col("h3_r9").alias("cell"))
       .distinct()
       .join(F.broadcast(gaps), ["event_date", "hour"], "left_anti")
       .join(F.broadcast(core_flag), ["route_id", "cell"], "left"))
hr = (pts.groupBy("route_id", "event_date", "hour")
      .agg(F.countDistinct("vehicle").alias("n_veh"),
           F.count("*").alias("n_cells"),
           F.sum(F.when(F.col("in_core").isNull(), 1).otherwise(0)).alias("n_out"))
      .withColumn("out_share", F.round(F.col("n_out") / F.col("n_cells"), 4))
      .orderBy("route_id", "event_date", "hour"))
hpdf = hr.toPandas()
hpdf.to_csv(OUT_HOUR, index=False)

n_score = score.count()
bad = score.where("j IS NULL OR out_share IS NULL OR j < 0 OR j > 1 OR out_share < 0 OR out_share > 1").count()
checks = {
    "routes_13": len(rinfo) == 13,
    "core_ge_20": int(rinfo.n_core.min()) >= 20,
    "range": bad == 0,
    "hours": len(flags) == 0 or len(hpdf) > 0,
}
print(f"RESULT seconds={time.time() - t0:.1f} n_single={single.count()} n_routes={len(rinfo)} n_core_rows={core.count()} n_vd_scored={n_score} n_route_days={len(pdf)} n_flag_non_build={len(flags)} n_hour_rows={len(hpdf)}")
print("ALL OK" if all(checks.values()) else f"CHECK FAILED {[k for k, v in checks.items() if not v]}")
spark.stop()
