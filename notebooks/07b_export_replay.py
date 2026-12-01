import sys
import time
from pyspark.sql import SparkSession, functions as F

D1, D2 = "2025-04-21", "2025-05-01"
OUT = "/home/iceberg/bus-data/replay"

spark = SparkSession.builder.appName("07b_export_replay").getOrCreate()
t0 = time.time()

src = (spark.table("demo.bus.gps_silver")
       .where(F.col("event_date").between(D1, D2))
       .select("vehicle",
               F.unix_timestamp("ts").alias("t"),
               "lon", "lat", "h3_r8", "calc_speed_kmh", "is_stationary",
               F.date_format("ts", "yyyy-MM-dd").alias("d"),
               F.date_format("ts", "HH").alias("h")))

(src.repartition("d", "h")
    .sortWithinPartitions("d", "h", "t")
    .write.partitionBy("d", "h").mode("overwrite").json(OUT))
t1 = time.time()

days = src.groupBy("d").count().orderBy("d").collect()
n_src = sum(r["count"] for r in days)

chk = (spark.read.text(OUT)
       .withColumn("f", F.input_file_name())
       .agg(F.count("*").alias("n"),
            F.countDistinct("f").alias("nf"),
            F.countDistinct("d", "h").alias("nh")).first())
t2 = time.time()

print("RESULT seconds_write=%.1f seconds_check=%.1f n_src=%d n_out=%d n_files=%d n_hours=%d n_days=%d"
      % (t1 - t0, t2 - t1, n_src, chk["n"], chk["nf"], chk["nh"], len(days)))
for r in days:
    print("RESULT_DAY d=%s n=%d" % (r["d"], r["count"]))

ok = n_src == chk["n"] and chk["nf"] == chk["nh"] and len(days) == 11
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
sys.exit(0 if ok else 1)
