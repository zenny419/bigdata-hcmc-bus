import time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("b10_vehicle_day_cells").getOrCreate()
t0 = time.time()

silver = spark.table("demo.bus.gps_silver")
gaps = spark.table("demo.bus.hourly_coverage").where("is_gap").select("event_date", "hour")

pts = (silver
       .where(~F.coalesce(F.col("is_stationary"), F.lit(False)))
       .where(F.col("h3_r9").isNotNull())
       .withColumn("hour", F.hour("ts"))
       .join(gaps, ["event_date", "hour"], "left_anti"))

vdc = (pts.groupBy("vehicle", "event_date")
       .agg(F.sort_array(F.collect_set("h3_r9")).alias("cells"),
            F.count(F.lit(1)).alias("n_pts"))
       .withColumn("n_cells", F.size("cells")))

vdc.writeTo("demo.bus.vehicle_day_cells").using("iceberg").createOrReplace()
build_s = round(time.time() - t0, 1)

t = spark.table("demo.bus.vehicle_day_cells")
r = t.agg(F.count(F.lit(1)).alias("n"),
          F.countDistinct("vehicle").alias("v"),
          F.sum(F.when(F.col("n_cells") < 20, 1).otherwise(0)).alias("lt20"),
          F.sum(F.when(F.col("n_cells") >= 20, 1).otherwise(0)).alias("ge20"),
          F.expr("percentile_approx(n_cells, array(0.05,0.25,0.5,0.75,0.95))").alias("p")).first()

print(f"RESULT seconds={build_s} n_vehicle_days={r['n']} n_vehicles={r['v']} lt20={r['lt20']} ge20={r['ge20']} p={r['p']}")
ok = r["n"] == 24076 and r["v"] == 525 and r["lt20"] == 3546
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
