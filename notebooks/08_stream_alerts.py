import sys
import time
from pyspark.sql import SparkSession, functions as F, types as T

TOPIC = sys.argv[1] if len(sys.argv) > 1 else "bus_gps"
RUN = sys.argv[2] if len(sys.argv) > 2 else "run1"
BOOT = "kafka:19092"
CKPT = "/home/iceberg/bus-data/checkpoints/" + RUN
CITY = "demo.bus.stream_city_10min"
HOLIDAYS = ["2025-04-07", "2025-04-30", "2025-05-01"]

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


def parse(df):
    return (df.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
            .select("m.*")
            .withColumn("event_ts", F.timestamp_seconds("t")))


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
    (df.select(F.lit(RUN).alias("run_id"),
               F.col("window.start").alias("w_start"),
               F.col("window.end").alias("w_end"),
               "n_veh_approx", "n_veh_exact", "n_msgs", "max_produce_ts",
               F.lit(batch_id).cast("long").alias("batch_id"),
               F.current_timestamp().alias("emit_ts"))
       .writeTo(CITY).append())


q = (city.writeStream.outputMode("append")
     .foreachBatch(write_city)
     .option("checkpointLocation", CKPT + "/city")
     .trigger(availableNow=True)
     .start())
q.awaitTermination()
t1 = time.time()

spark.sql("REFRESH TABLE %s" % CITY)

kb = parse(spark.read.format("kafka")
           .option("kafka.bootstrap.servers", BOOT)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .option("endingOffsets", "latest")
           .load())

truth = (kb.groupBy(F.window("event_ts", "10 minutes", "5 minutes").alias("w"))
         .agg(F.countDistinct("vehicle").alias("n_true"), F.count("*").alias("msgs_true"))
         .select(F.col("w.start").alias("w_start"), "n_true", "msgs_true"))

base = spark.table("demo.bus.baseline_city_10min").select("day_type", "slot", "med_veh")

out = (spark.table(CITY).where(F.col("run_id") == RUN)
       .join(truth, "w_start")
       .withColumn("day_type", F.when(F.dayofweek("w_start").isin(1, 7)
                                      | F.date_format("w_start", "yyyy-MM-dd").isin(HOLIDAYS), "weekend")
                   .otherwise("weekday"))
       .withColumn("slot", ((F.hour("w_start") * 60 + F.minute("w_start")) / 5).cast("int"))
       .join(F.broadcast(base), ["day_type", "slot"], "left")
       .withColumn("ws", F.date_format("w_start", "yyyy-MM-dd'T'HH:mm"))
       .orderBy("w_start").collect())

n_truth = truth.count()
n_batches = spark.table(CITY).where(F.col("run_id") == RUN).select("batch_id").distinct().count()

max_err = 0.0
bad_exact = 0
bad_msgs = 0
for r in out:
    err = abs(r["n_veh_approx"] - r["n_true"]) / r["n_true"]
    max_err = max(max_err, err)
    bad_exact += int(r["n_veh_exact"] != r["n_true"])
    bad_msgs += int(r["n_msgs"] != r["msgs_true"])
    ratio = r["n_true"] / r["med_veh"] if r["med_veh"] else -1
    print("RESULT_WIN start=%s day_type=%s slot=%d approx=%d exact=%d true=%d err=%.4f msgs=%d msgs_true=%d base=%.1f ratio=%.3f batch=%d"
          % (r["ws"], r["day_type"], r["slot"], r["n_veh_approx"],
             r["n_veh_exact"], r["n_true"], err, r["n_msgs"], r["msgs_true"], r["med_veh"] or -1, ratio, r["batch_id"]))

print("RESULT topic=%s run=%s seconds_stream=%.1f n_windows_emitted=%d n_windows_in_topic=%d n_batches_with_output=%d max_err_approx=%.4f bad_exact=%d bad_msgs=%d"
      % (TOPIC, RUN, t1 - t0, len(out), n_truth, n_batches, max_err, bad_exact, bad_msgs))
ok = len(out) >= 1 and bad_exact == 0 and bad_msgs == 0 and max_err < 0.10
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
sys.exit(0 if ok else 1)
