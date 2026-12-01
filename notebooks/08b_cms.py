import sys
import time
import math
from pyspark.sql import SparkSession, Window, functions as F, types as T

TOPIC = sys.argv[1] if len(sys.argv) > 1 else "bus_gps_detour"
RUN = sys.argv[2] if len(sys.argv) > 2 else "cms1"
BOOT = "kafka:19092"
CKPT = "/home/iceberg/bus-data/checkpoints/" + RUN
CMS = "demo.bus.stream_cms"
D = 5
WIDTHS = [64, 256, 1024]
DELTA = math.exp(-D)
TOPK = 10

spark = SparkSession.builder.appName("08b_cms").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")

schema = T.StructType([
    T.StructField("t", T.LongType()),
    T.StructField("h3_r8", T.StringType()),
])

spark.sql("CREATE TABLE IF NOT EXISTS %s (run_id string, w_start timestamp, w_end timestamp, "
          "width int, i int, pos int, cnt bigint, batch_id bigint, emit_ts timestamp) USING iceberg" % CMS)


def parse(df):
    return (df.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
            .select("m.*")
            .where(F.col("h3_r8").isNotNull())
            .withColumn("event_ts", F.timestamp_seconds("t")))


def slots():
    return F.explode(F.array(*[F.struct(F.lit(w).alias("width"), F.lit(i).alias("i"))
                               for w in WIDTHS for i in range(D)]))


def bucket():
    return F.pmod(F.xxhash64(F.col("c.i"), F.col("c.width"), F.col("h3_r8")),
                  F.col("c.width").cast("long")).cast("int")


t0 = time.time()

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOT)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 20000)
       .load())

msg = parse(raw).withWatermark("event_ts", "15 minutes")

sketch = (msg.select("event_ts", "h3_r8", slots().alias("c"))
          .select("event_ts", F.col("c.width").alias("width"), F.col("c.i").alias("i"),
                  bucket().alias("pos"))
          .groupBy(F.window("event_ts", "10 minutes", "5 minutes"), "width", "i", "pos")
          .agg(F.count("*").alias("cnt")))


def write_cms(df, batch_id):
    w = (df.select(F.lit(RUN).alias("run_id"),
                   F.col("window.start").alias("w_start"),
                   F.col("window.end").alias("w_end"),
                   "width", "i", "pos", "cnt",
                   F.lit(batch_id).cast("long").alias("batch_id"),
                   F.current_timestamp().alias("emit_ts"))
         .persist())
    if not w.isEmpty():
        w.writeTo(CMS).append()
    w.unpersist()


q = (sketch.writeStream.outputMode("append").queryName("cms")
     .foreachBatch(write_cms)
     .option("checkpointLocation", CKPT + "/cms")
     .trigger(availableNow=True)
     .start())
q.awaitTermination()
if q.exception() is not None:
    raise q.exception()
t1 = time.time()

spark.sql("REFRESH TABLE %s" % CMS)

kb = (parse(spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOT)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())
      .select("event_ts", "h3_r8")
      .persist())

truth = (kb.groupBy(F.window("event_ts", "10 minutes", "5 minutes").alias("w"), "h3_r8")
         .agg(F.count("*").alias("n_true"))
         .select(F.col("w.start").alias("w_start"), "h3_r8", "n_true"))
n_win_topic = truth.select("w_start").distinct().count()

sk = (spark.table(CMS).where(F.col("run_id") == RUN)
      .select("w_start", "width", "i", "pos", "cnt")
      .persist())
n_rows = sk.count()
n_keys = sk.select("w_start", "width", "i", "pos").distinct().count()
ew = sk.select("w_start").distinct()
n_win = ew.count()

tw = truth.join(ew, "w_start").persist()
ntot = tw.groupBy("w_start").agg(F.sum("n_true").alias("n_tot"), F.count("*").alias("n_cells"))
g = ntot.agg(F.avg("n_tot"), F.avg("n_cells"), F.min("n_tot"), F.max("n_tot")).first()

rs = sk.groupBy("w_start", "width", "i").agg(F.sum("cnt").alias("s"))
n_groups = rs.count()
bad_rowsum = rs.join(ntot, "w_start").where(F.col("s") != F.col("n_tot")).count()

wk = Window.partitionBy("w_start", "width")
est = (tw.select("w_start", "h3_r8", "n_true", slots().alias("c"))
       .select("w_start", "h3_r8", "n_true", F.col("c.width").alias("width"),
               F.col("c.i").alias("i"), bucket().alias("pos"))
       .join(sk, ["w_start", "width", "i", "pos"], "left")
       .groupBy("w_start", "width", "h3_r8", "n_true")
       .agg(F.min("cnt").alias("est"), F.count("cnt").alias("n_hit"))
       .withColumn("n_tot", F.sum("n_true").over(wk))
       .withColumn("bound", F.lit(math.e) / F.col("width") * F.col("n_tot"))
       .withColumn("over", F.col("est") - F.col("n_true"))
       .withColumn("rk_t", F.row_number().over(wk.orderBy(F.desc("n_true"), "h3_r8")))
       .withColumn("rk_e", F.row_number().over(wk.orderBy(F.desc("est"), "h3_r8")))
       .persist())

missing = est.where(F.col("est").isNull() | (F.col("n_hit") < D)).count()

top = F.col("rk_t") <= TOPK
rel = F.col("over") / F.col("n_true")
vsb = F.col("over") / F.col("bound")
st = (est.groupBy("width")
      .agg(F.count("*").alias("pairs"),
           F.sum(F.when(F.col("est") < F.col("n_true"), 1).otherwise(0)).alias("under"),
           F.sum(F.when(F.col("over") > F.col("bound"), 1).otherwise(0)).alias("exceed"),
           F.sum(F.when(F.col("over") == 0, 1).otherwise(0)).alias("exact"),
           F.max("over").alias("max_over"),
           F.avg("over").alias("mean_over"),
           F.max(vsb).alias("max_vs_bound"),
           F.avg(vsb).alias("mean_vs_bound"),
           F.percentile_approx(rel, 0.5).alias("med_rel"),
           F.avg(F.when(top, rel)).alias("top_rel_mean"),
           F.max(F.when(top, rel)).alias("top_rel_max"),
           F.sum(F.when(top & (F.col("rk_e") <= TOPK), 1).otherwise(0)).alias("top_both"),
           F.sum(F.when(top, 1).otherwise(0)).alias("top_n"))
      .orderBy("width").collect())

stats_ok = len(st) == len(WIDTHS)
for r in st:
    rate = r["exceed"] / r["pairs"]
    stats_ok = stats_ok and r["under"] == 0 and rate <= DELTA
    print("RESULT_CMS width=%d eps=%.4f counters=%d pairs=%d under=%d exceed=%d exceed_rate=%.4f exact_frac=%.3f max_over=%d mean_over=%.1f max_vs_bound=%.3f mean_vs_bound=%.3f med_rel_err=%.2f top%d_rel_err_mean=%.3f top%d_rel_err_max=%.3f top%d_overlap=%.3f"
          % (r["width"], math.e / r["width"], D * r["width"], r["pairs"], r["under"], r["exceed"], rate,
             r["exact"] / r["pairs"], r["max_over"] or 0, r["mean_over"] or 0.0,
             r["max_vs_bound"] or 0.0, r["mean_vs_bound"] or 0.0, r["med_rel"] or 0.0,
             TOPK, r["top_rel_mean"] or 0.0, TOPK, r["top_rel_max"] or 0.0,
             TOPK, r["top_both"] / max(r["top_n"], 1)))

print("RESULT topic=%s run=%s seconds_stream=%.1f d=%d delta=%.4f n_windows=%d n_windows_in_topic=%d rows=%d dup=%d row_groups=%d expected_groups=%d bad_rowsum=%d missing=%d mean_cells=%.1f mean_n=%.1f min_n=%d max_n=%d"
      % (TOPIC, RUN, t1 - t0, D, DELTA, n_win, n_win_topic, n_rows, n_rows - n_keys, n_groups,
         n_win * D * len(WIDTHS), bad_rowsum, missing, g[1] or 0.0, g[0] or 0.0, g[2] or 0, g[3] or 0))

ok = (n_win >= 1 and n_rows == n_keys and n_groups == n_win * D * len(WIDTHS)
      and bad_rowsum == 0 and missing == 0 and stats_ok)
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
sys.exit(0 if ok else 1)
