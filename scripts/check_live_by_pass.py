from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("chk_live1").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.shuffle.partitions", "4")

s = T.StructType([T.StructField("vehicle", T.StringType()),
                  T.StructField("t", T.LongType()),
                  T.StructField("produce_ts", T.LongType())])
cut = spark.sql("SELECT unix_timestamp(timestamp'2026-12-01 22:00:00') * 1000 AS c").first()["c"]

def hm(c):
    return F.date_format((c / 1000).cast("timestamp"), "MM-dd HH:mm:ss")

k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:19092")
     .option("subscribe", "bus_gps").option("startingOffsets", "earliest")
     .option("endingOffsets", "latest").load()
     .select(F.from_json(F.col("value").cast("string"), s).alias("m")).select("m.*")
     .withColumn("copy", F.when(F.col("produce_ts") < cut, 1).otherwise(2))
     .withColumn("event_ts", F.timestamp_seconds("t"))
     .persist())

for r in (k.groupBy("copy").agg(F.count("*").alias("n"), hm(F.min("produce_ts")).alias("p0"),
                                hm(F.max("produce_ts")).alias("p1"),
                                F.date_format(F.min("event_ts"), "HH:mm").alias("e0"),
                                F.date_format(F.max("event_ts"), "HH:mm").alias("e1"))
          .orderBy("copy").collect()):
    print("COPY", r["copy"], "n=%d" % r["n"], "produced", r["p0"], "->", r["p1"], "data", r["e0"], "->", r["e1"])

city = spark.table("demo.bus.stream_city_10min").where("run_id = 'live1'")
al = spark.table("demo.bus.stream_alerts").where("run_id = 'live1'")
for name, d in [("CITY", city), ("ALERTS", al)]:
    r = d.agg(F.count("*"), F.date_format(F.min("emit_ts"), "MM-dd HH:mm:ss"),
              F.date_format(F.max("emit_ts"), "MM-dd HH:mm:ss")).first()
    print("EMIT", name, "rows=%d" % r[0], r[1], "->", r[2])

first = k.where("copy = 1")
truth = (first.groupBy(F.window("event_ts", "10 minutes", "5 minutes").alias("w"))
         .agg(F.countDistinct("vehicle").alias("n_true"), F.count("*").alias("m_true"))
         .select(F.col("w.start").alias("w_start"), "n_true", "m_true"))
j = city.join(truth, "w_start")
r = j.agg(F.count("*"), F.sum((F.col("n_msgs") != F.col("m_true")).cast("int")),
          F.sum((F.col("n_veh_exact") != F.col("n_true")).cast("int")),
          F.max(F.abs(F.col("n_veh_approx") - F.col("n_true")) / F.col("n_true"))).first()
print("CHECK_COPY1 windows=%d bad_msgs=%d bad_exact=%d max_err_approx=%.4f" % (r[0], r[1], r[2], r[3]))

a0 = al.orderBy("w_start").select(F.unix_timestamp("w_start").alias("s"),
                                  F.col("emit_ts").cast("double").alias("e"),
                                  F.date_format("w_start", "HH:mm").alias("ws")).first()
p = first.where(F.col("t") < a0["s"]).agg(F.max("produce_ts")).first()[0]
tr = first.where(F.col("produce_ts") <= a0["e"] * 1000).agg(F.max("t")).first()[0]
w = city.select((F.col("emit_ts").cast("double") - F.col("max_produce_ts") / 1000).alias("x"))
q = w.agg(F.percentile_approx("x", [0.5, 0.95]), F.max("x")).first()
print("DELAY first_alert_window=%s delay_real_s=%.1f data_reached_at_alert=+%.1f_min wait_after_window_p50=%.1f p95=%.1f max=%.1f"
      % (a0["ws"], a0["e"] - p / 1000.0, (tr - a0["s"]) / 60.0, q[0][0], q[0][1], q[1]))
spark.stop()
