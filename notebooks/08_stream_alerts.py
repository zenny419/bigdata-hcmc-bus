import sys
import time
from pyspark.sql import SparkSession, functions as F, types as T

TOPIC = sys.argv[1] if len(sys.argv) > 1 else "bus_gps"
RUN = sys.argv[2] if len(sys.argv) > 2 else "run1"
MODE = sys.argv[3] if len(sys.argv) > 3 else "once"
BOOT = "kafka:19092"
CKPT = "/home/iceberg/bus-data/checkpoints/" + RUN
CITY = "demo.bus.stream_city_10min"
ALERTS = "demo.bus.stream_alerts"
BASE = "demo.bus.baseline_city_10min"
HOLIDAYS = ["2025-04-07", "2025-04-30", "2025-05-01"]
THRESH = 0.25
IDLE_S = 120

spark = SparkSession.builder.appName("08_stream_alerts").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")

schema = T.StructType([
    T.StructField("vehicle", T.StringType()),
    T.StructField("t", T.LongType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("h3_r8", T.StringType()),
    T.StructField("calc_speed_kmh", T.DoubleType()),
    T.StructField("is_stationary", T.BooleanType()),
    T.StructField("produce_ts", T.LongType()),
])

spark.sql("CREATE TABLE IF NOT EXISTS %s (run_id string, w_start timestamp, w_end timestamp, "
          "n_veh_approx bigint, n_veh_exact int, n_msgs bigint, max_produce_ts bigint, "
          "batch_id bigint, emit_ts timestamp) USING iceberg" % CITY)
spark.sql("CREATE TABLE IF NOT EXISTS %s (run_id string, alert_type string, w_start timestamp, "
          "w_end timestamp, h3_r8 string, value double, baseline double, ratio double, "
          "max_produce_ts bigint, batch_id bigint, emit_ts timestamp) USING iceberg" % ALERTS)


def parse(df):
    return (df.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
            .select("m.*")
            .withColumn("event_ts", F.timestamp_seconds("t")))


def with_slot(df):
    return (df.withColumn("day_type", F.when(F.dayofweek("w_start").isin(1, 7)
                                             | F.date_format("w_start", "yyyy-MM-dd").isin(HOLIDAYS), "weekend")
                          .otherwise("weekday"))
            .withColumn("slot", ((F.hour("w_start") * 60 + F.minute("w_start")) / 5).cast("int")))


t0 = time.time()

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOT)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 20000)
       .load())

msg = parse(raw).withWatermark("event_ts", "15 minutes")

city = (msg.groupBy(F.window("event_ts", "10 minutes", "5 minutes"))
        .agg(F.approx_count_distinct("vehicle").alias("n_veh_approx"),
             F.size(F.collect_set("vehicle")).alias("n_veh_exact"),
             F.count("*").alias("n_msgs"),
             F.max("produce_ts").alias("max_produce_ts")))


def write_city(df, batch_id):
    w = (df.select(F.lit(RUN).alias("run_id"),
                   F.col("window.start").alias("w_start"),
                   F.col("window.end").alias("w_end"),
                   "n_veh_approx", "n_veh_exact", "n_msgs", "max_produce_ts",
                   F.lit(batch_id).cast("long").alias("batch_id"),
                   F.current_timestamp().alias("emit_ts"))
         .persist())
    if w.count() == 0:
        w.unpersist()
        return
    w.writeTo(CITY).append()
    b = (df.sparkSession.table(BASE)
         .select("day_type", "slot", F.col("med_veh").cast("double").alias("baseline")))
    a = (with_slot(w).join(F.broadcast(b), ["day_type", "slot"])
         .withColumn("value", F.col("n_veh_approx").cast("double"))
         .withColumn("ratio", F.col("value") / F.col("baseline"))
         .where(F.col("ratio") < THRESH)
         .select("run_id", F.lit("signal_loss").alias("alert_type"), "w_start", "w_end",
                 F.lit(None).cast("string").alias("h3_r8"), "value", "baseline", "ratio",
                 "max_produce_ts", "batch_id", "emit_ts"))
    if not a.isEmpty():
        a.writeTo(ALERTS).append()
    w.unpersist()


wr = (city.writeStream.outputMode("append")
      .foreachBatch(write_city)
      .option("checkpointLocation", CKPT + "/city"))

if MODE == "live":
    q = wr.trigger(processingTime="5 seconds").start()
    seen = False
    last = time.time()
    prev = None
    while q.isActive:
        time.sleep(5)
        p = q.lastProgress
        if p and p["timestamp"] != prev:
            prev = p["timestamp"]
            if p["numInputRows"] > 0:
                seen = True
                last = time.time()
        if seen and time.time() - last > IDLE_S:
            q.stop()
    if q.exception() is not None:
        raise q.exception()
else:
    q = wr.trigger(availableNow=True).start()
    q.awaitTermination()
t1 = time.time()

spark.sql("REFRESH TABLE %s" % CITY)
spark.sql("REFRESH TABLE %s" % ALERTS)

kb = (parse(spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOT)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())
      .select("vehicle", "t", "event_ts", "produce_ts")
      .persist())

truth = (kb.groupBy(F.window("event_ts", "10 minutes", "5 minutes").alias("w"))
         .agg(F.countDistinct("vehicle").alias("n_true"), F.count("*").alias("msgs_true"))
         .select(F.col("w.start").alias("w_start"), "n_true", "msgs_true"))

base = spark.table(BASE).select("day_type", "slot", "med_veh")

out = (with_slot(spark.table(CITY).where(F.col("run_id") == RUN).join(truth, "w_start"))
       .join(F.broadcast(base), ["day_type", "slot"], "left")
       .withColumn("ws", F.date_format("w_start", "yyyy-MM-dd'T'HH:mm"))
       .orderBy("w_start").collect())

al = (spark.table(ALERTS)
      .where((F.col("run_id") == RUN) & (F.col("alert_type") == "signal_loss"))
      .select(F.date_format("w_start", "yyyy-MM-dd'T'HH:mm").alias("ws"),
              F.unix_timestamp("w_start").alias("s"),
              F.col("emit_ts").cast("double").alias("e"),
              "ratio", "max_produce_ts")
      .orderBy("s").collect())
got = set(r["ws"] for r in al)

n_truth = truth.count()
n_batches = spark.table(CITY).where(F.col("run_id") == RUN).select("batch_id").distinct().count()

max_err = 0.0
bad_exact = 0
bad_msgs = 0
bad_alert = 0
for r in out:
    err = abs(r["n_veh_approx"] - r["n_true"]) / r["n_true"]
    max_err = max(max_err, err)
    bad_exact += int(r["n_veh_exact"] != r["n_true"])
    bad_msgs += int(r["n_msgs"] != r["msgs_true"])
    ratio = r["n_true"] / r["med_veh"] if r["med_veh"] else -1
    exp = bool(r["med_veh"]) and ratio < THRESH
    alert = r["ws"] in got
    bad_alert += int(exp != alert)
    print("RESULT_WIN start=%s day_type=%s slot=%d approx=%d exact=%d true=%d err=%.4f msgs=%d msgs_true=%d base=%.1f ratio=%.3f alert=%d batch=%d"
          % (r["ws"], r["day_type"], r["slot"], r["n_veh_approx"],
             r["n_veh_exact"], r["n_true"], err, r["n_msgs"], r["msgs_true"], r["med_veh"] or -1, ratio,
             int(alert), r["batch_id"]))

g = kb.agg(F.min("t"), F.max("t"), F.min("produce_ts"), F.max("produce_ts")).first()
speed = (g[1] - g[0]) / max((g[3] - g[2]) / 1000.0, 0.001)

eps = []
for r in al:
    if eps and r["s"] - eps[-1]["s1"] <= 300:
        eps[-1]["s1"] = r["s"]
        eps[-1]["ws1"] = r["ws"]
        eps[-1]["n"] += 1
    else:
        eps.append({"s0": r["s"], "ws0": r["ws"], "s1": r["s"], "ws1": r["ws"], "n": 1,
                    "e": r["e"], "mp": r["max_produce_ts"], "ratio": r["ratio"]})

for ep in eps:
    p = kb.where(F.col("t") < ep["s0"]).agg(F.max("produce_ts")).first()[0]
    d = ep["e"] - p / 1000.0 if p else -1.0
    print("RESULT_EP first=%s last=%s n_windows=%d first_ratio=%.3f delay_real_s=%.1f delay_data_min=%.1f wait_after_window_s=%.1f"
          % (ep["ws0"], ep["ws1"], ep["n"], ep["ratio"], d, d * speed / 60 if d >= 0 else -1.0,
             ep["e"] - ep["mp"] / 1000.0))

dup_alerts = len(al) - len(got)
print("RESULT topic=%s run=%s mode=%s seconds_stream=%.1f speed_est=%.1f n_windows_emitted=%d n_windows_in_topic=%d n_batches_with_output=%d max_err_approx=%.4f bad_exact=%d bad_msgs=%d n_alerts=%d dup_alerts=%d n_episodes=%d bad_alert=%d"
      % (TOPIC, RUN, MODE, t1 - t0, speed, len(out), n_truth, n_batches, max_err, bad_exact, bad_msgs,
         len(al), dup_alerts, len(eps), bad_alert))
ok = (len(out) >= 1 and bad_exact == 0 and bad_msgs == 0 and max_err < 0.10
      and bad_alert == 0 and dup_alerts == 0)
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
sys.exit(0 if ok else 1)
