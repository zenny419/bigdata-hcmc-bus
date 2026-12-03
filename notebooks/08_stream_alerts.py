import threading
import os
import sys
import time
from pyspark.sql import SparkSession, Window, functions as F, types as T

TOPIC = sys.argv[1] if len(sys.argv) > 1 else "bus_gps"
RUN = sys.argv[2] if len(sys.argv) > 2 else "run1"
MODE = sys.argv[3] if len(sys.argv) > 3 else "once"
BOOT = "kafka:19092"
CKPT = "/home/iceberg/bus-data/checkpoints/" + RUN
CITY = "demo.bus.stream_city_10min"
CELL = "demo.bus.stream_cell_10min"
ALERTS = "demo.bus.stream_alerts"
BASE = "demo.bus.baseline_city_10min"
BASE_CELL = "demo.bus.baseline_cell_hour"
HOLIDAYS = ["2025-04-07", "2025-04-30", "2025-05-01"]
THRESH = 0.25
IDLE_S = 120
TOL = 1e-9
MIN_MOV = 30
MIN_VEH = 3
MIN_BASE_SPD = 5.0
MIN_BASE_VEH = 1.0
T_SLOW = 0.2
T_CROWD = 4.0
KEY = ["alert_type", "w_start", "h3_r8"]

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
spark.sql("CREATE TABLE IF NOT EXISTS %s (run_id string, w_start timestamp, w_end timestamp, h3_r8 string, "
          "n_veh_approx bigint, n_msgs bigint, n_mov bigint, s_spd double, s_spd2 double, "
          "max_produce_ts bigint, batch_id bigint, emit_ts timestamp) USING iceberg" % CELL)


def parse(df):
    return (df.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
            .select("m.*")
            .withColumn("event_ts", F.timestamp_seconds("t")))


def with_slot(df):
    return (df.withColumn("day_type", F.when(F.dayofweek("w_start").isin(1, 7)
                                             | F.date_format("w_start", "yyyy-MM-dd").isin(HOLIDAYS), "weekend")
                          .otherwise("weekday"))
            .withColumn("slot", ((F.hour("w_start") * 60 + F.minute("w_start")) / 5).cast("int")))


def mov_aggs(sfx):
    mov = F.col("is_stationary") == F.lit(False)
    spd = F.col("calc_speed_kmh")
    return [F.sum(F.when(mov & spd.isNotNull(), 1).otherwise(0)).alias("n_mov" + sfx),
            F.sum(F.when(mov, spd)).alias("s_spd" + sfx),
            F.sum(F.when(mov, spd * spd)).alias("s_spd2" + sfx)]


def anomalies(w, sp):
    bm = sp.table(BASE).select("day_type", "slot", "mean_msgs")
    bc = sp.table(BASE_CELL).select("day_type", "w_hour", "h3_r8", "mean_veh_10min", "mean_spd")
    y = (with_slot(w).withColumn("w_hour", (F.col("slot") / 12).cast("int"))
         .withColumn("tot_msgs", F.sum("n_msgs").over(Window.partitionBy("w_start")))
         .join(F.broadcast(bm), ["day_type", "slot"])
         .where(F.col("tot_msgs") >= THRESH * F.col("mean_msgs"))
         .join(F.broadcast(bc), ["day_type", "w_hour", "h3_r8"])
         .withColumn("spd", F.when(F.col("n_mov") > 0, F.col("s_spd") / F.col("n_mov")))
         .withColumn("veh_ratio", F.col("n_veh_approx") / F.col("mean_veh_10min"))
         .withColumn("spd_ratio", F.col("spd") / F.col("mean_spd")))
    slow = (y.where((F.col("n_mov") >= MIN_MOV) & (F.col("n_veh_approx") >= MIN_VEH)
                    & (F.col("mean_spd") >= MIN_BASE_SPD) & (F.col("spd_ratio") < T_SLOW))
            .select(F.lit("anomaly_slow").alias("alert_type"), "w_start", "w_end", "h3_r8",
                    F.col("spd").alias("value"), F.col("mean_spd").alias("baseline"),
                    F.col("spd_ratio").alias("ratio"), "max_produce_ts"))
    crowd = (y.where((F.col("mean_veh_10min") >= MIN_BASE_VEH) & (F.col("veh_ratio") > T_CROWD))
             .select(F.lit("anomaly_crowd").alias("alert_type"), "w_start", "w_end", "h3_r8",
                     F.col("n_veh_approx").cast("double").alias("value"),
                     F.col("mean_veh_10min").alias("baseline"),
                     F.col("veh_ratio").alias("ratio"), "max_produce_ts"))
    return slow.unionByName(crowd)


t0 = time.time()

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", BOOT)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", int(os.environ.get("MAX_OFFSETS", "20000")))
       .load())

msg = parse(raw).withWatermark("event_ts", "15 minutes")

city = (msg.groupBy(F.window("event_ts", "10 minutes", "5 minutes"))
        .agg(F.approx_count_distinct("vehicle").alias("n_veh_approx"),
             F.size(F.collect_set("vehicle")).alias("n_veh_exact"),
             F.count("*").alias("n_msgs"),
             F.max("produce_ts").alias("max_produce_ts")))

cell = (msg.where(F.col("h3_r8").isNotNull())
        .groupBy(F.window("event_ts", "10 minutes", "5 minutes"), "h3_r8")
        .agg(F.approx_count_distinct("vehicle").alias("n_veh_approx"),
             F.count("*").alias("n_msgs"),
             *mov_aggs(""),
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
    locked_append(w, CITY)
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
        locked_append(a, ALERTS)
    w.unpersist()


def write_cell(df, batch_id):
    w = (df.select(F.lit(RUN).alias("run_id"),
                   F.col("window.start").alias("w_start"),
                   F.col("window.end").alias("w_end"),
                   "h3_r8", "n_veh_approx", "n_msgs", "n_mov", "s_spd", "s_spd2", "max_produce_ts",
                   F.lit(batch_id).cast("long").alias("batch_id"),
                   F.current_timestamp().alias("emit_ts"))
         .persist())
    if w.isEmpty():
        w.unpersist()
        return
    locked_append(w, CELL)
    a = (anomalies(w, df.sparkSession)
         .select(F.lit(RUN).alias("run_id"), "alert_type", "w_start", "w_end", "h3_r8",
                 "value", "baseline", "ratio", "max_produce_ts",
                 F.lit(batch_id).cast("long").alias("batch_id"),
                 F.current_timestamp().alias("emit_ts")))
    if not a.isEmpty():
        locked_append(a, ALERTS)
    w.unpersist()


CRASH_AFTER = int(os.environ.get("CRASH_AFTER", "-1"))
NO_DEDUP = os.environ.get("NO_DEDUP", "0") == "1"
OWN = {"city": (CITY, "alert_type = 'signal_loss'"),
       "cell": (CELL, "alert_type LIKE 'anomaly%'")}
GUARD_FIRST = {"city": True, "cell": True}
WRITE_LOCK = threading.Lock()


def locked_append(d, t):
    with WRITE_LOCK:
        d.writeTo(t).append()


def guard(fn, name):
    def run(df, batch_id):
        if GUARD_FIRST[name] and not NO_DEDUP:
            tbl, cond = OWN[name]
            s = df.sparkSession
            key = "run_id = '%s' AND batch_id = %d" % (RUN, batch_id)
            s.sql("REFRESH TABLE %s" % tbl)
            s.sql("REFRESH TABLE %s" % ALERTS)
            n1 = s.table(tbl).where(key).count()
            n2 = s.table(ALERTS).where(key + " AND " + cond).count()
            with WRITE_LOCK:
                if n1 > 0:
                    s.sql("DELETE FROM %s WHERE %s" % (tbl, key))
                if n2 > 0:
                    s.sql("DELETE FROM %s WHERE %s AND %s" % (ALERTS, key, cond))
            print("RESTART_DEDUP query=%s batch=%d deleted_rows=%d deleted_alerts=%d"
                  % (name, batch_id, n1, n2), flush=True)
        GUARD_FIRST[name] = False
        fn(df, batch_id)
        if name == "city" and batch_id == CRASH_AFTER:
            print("CRASH_INJECTED query=city batch=%d" % batch_id, flush=True)
            os._exit(1)
    return run


def start(agg, fn, name):
    wr = (agg.writeStream.outputMode("append").queryName(name)
          .foreachBatch(guard(fn, name))
          .option("checkpointLocation", CKPT + "/" + name))
    if MODE == "live":
        return wr.trigger(processingTime="%d milliseconds" % int(float(os.environ.get("TRIGGER_S", "5")) * 1000)).start()
    return wr.trigger(availableNow=True).start()


qs = [start(city, write_city, "city"), start(cell, write_cell, "cell")]

if MODE == "live":
    seen = False
    last = time.time()
    prev = {}
    while any(q.isActive for q in qs):
        time.sleep(5)
        for q in qs:
            p = q.lastProgress
            if p and p["timestamp"] != prev.get(q.name):
                prev[q.name] = p["timestamp"]
                if p["numInputRows"] > 0:
                    seen = True
                    last = time.time()
        if seen and time.time() - last > IDLE_S:
            for q in qs:
                q.stop()
else:
    for q in qs:
        q.awaitTermination()
for q in qs:
    if q.exception() is not None:
        raise q.exception()
t1 = time.time()

spark.sql("REFRESH TABLE %s" % CITY)
spark.sql("REFRESH TABLE %s" % ALERTS)
spark.sql("REFRESH TABLE %s" % CELL)

kb = (parse(spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOT)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load())
      .select("vehicle", "t", "event_ts", "produce_ts", "h3_r8", "calc_speed_kmh", "is_stationary")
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
city_ok = (len(out) >= 1 and bad_exact == 0 and bad_msgs == 0 and max_err < 0.10
           and bad_alert == 0 and dup_alerts == 0)

ctruth = (kb.where(F.col("h3_r8").isNotNull())
          .groupBy(F.window("event_ts", "10 minutes", "5 minutes").alias("w"), "h3_r8")
          .agg(F.countDistinct("vehicle").alias("veh_true"),
               F.count("*").alias("msgs_true"),
               *mov_aggs("_true"))
          .select(F.col("w.start").alias("w_start"), "h3_r8", "veh_true", "msgs_true",
                  "n_mov_true", "s_spd_true", "s_spd2_true"))

sc = (spark.table(CELL).where(F.col("run_id") == RUN)
      .select("w_start", "w_end", "h3_r8", "n_veh_approx", "n_msgs", "n_mov", "s_spd", "s_spd2", "max_produce_ts")
      .persist())
c_rows = sc.count()
c_keys = sc.select("w_start", "h3_r8").distinct().count()
ew = sc.select("w_start").distinct()
c_win = ew.count()
c_expected = ctruth.join(ew, "w_start").count()


def rel(a, b):
    x = F.coalesce(F.col(a), F.lit(0.0))
    y = F.coalesce(F.col(b), F.lit(0.0))
    return F.abs(x - y) / F.greatest(F.abs(y), F.lit(1.0))


cm = (sc.join(ctruth, ["w_start", "h3_r8"], "left")
      .agg(F.sum(F.when(F.col("msgs_true").isNull(), 1).otherwise(0)).alias("missing"),
           F.sum(F.when(F.col("n_msgs") != F.col("msgs_true"), 1).otherwise(0)).alias("bad_msgs"),
           F.sum(F.when(F.col("n_mov") != F.col("n_mov_true"), 1).otherwise(0)).alias("bad_mov"),
           F.max(rel("s_spd", "s_spd_true")).alias("max_rel_spd"),
           F.max(rel("s_spd2", "s_spd2_true")).alias("max_rel_spd2"),
           F.sum(F.when(F.col("n_veh_approx") != F.col("veh_true"), 1).otherwise(0)).alias("veh_diff_rows"),
           F.max(F.abs(F.col("n_veh_approx") - F.col("veh_true"))).alias("veh_max_abs_diff"))
      .first())
c_missing = cm["missing"] or 0
c_bad_msgs = cm["bad_msgs"] or 0
c_bad_mov = cm["bad_mov"] or 0
c_rel_spd = cm["max_rel_spd"] or 0.0
c_rel_spd2 = cm["max_rel_spd2"] or 0.0

bc = spark.table(BASE_CELL).select("day_type", "w_hour", "h3_r8", "mean_veh_10min", "mean_spd")
sb = (with_slot(sc).withColumn("w_hour", (F.col("slot") / 12).cast("int"))
      .join(F.broadcast(bc), ["day_type", "w_hour", "h3_r8"], "left")
      .withColumn("spd", F.when(F.col("n_mov") > 0, F.col("s_spd") / F.col("n_mov")))
      .withColumn("veh_ratio", F.col("n_veh_approx") / F.col("mean_veh_10min"))
      .withColumn("spd_ratio", F.col("spd") / F.col("mean_spd"))
      .withColumn("ws", F.date_format("w_start", "yyyy-MM-dd'T'HH:mm"))
      .persist())
qb = sb.agg(F.sum(F.when(F.col("mean_veh_10min").isNull(), 1).otherwise(0)).alias("no_base"),
            F.percentile_approx("veh_ratio", [0.05, 0.5, 0.95]).alias("vq"),
            F.percentile_approx(F.when(F.col("n_mov") >= MIN_MOV, F.col("spd_ratio")),
                                [0.05, 0.5, 0.95]).alias("sq")).first()


def fmt(q):
    return "/".join("%.2f" % x for x in q) if q else "na"


for r in sb.where(F.col("mean_veh_10min").isNull()).orderBy(F.desc("n_msgs")).limit(5).collect():
    print("RESULT_CELL_NEW start=%s h3=%s veh=%d msgs=%d mov=%d spd=%s"
          % (r["ws"], r["h3_r8"], r["n_veh_approx"], r["n_msgs"], r["n_mov"],
             "%.1f" % r["spd"] if r["spd"] is not None else "na"))

for r in (sb.where((F.col("n_mov") >= MIN_MOV) & F.col("spd_ratio").isNotNull())
          .orderBy("spd_ratio").limit(5).collect()):
    print("RESULT_CELL_SLOW start=%s h3=%s veh=%d mov=%d spd=%.1f base_spd=%.1f spd_ratio=%.2f veh_ratio=%.2f"
          % (r["ws"], r["h3_r8"], r["n_veh_approx"], r["n_mov"], r["spd"], r["mean_spd"],
             r["spd_ratio"], r["veh_ratio"]))

print("RESULT_CELL rows=%d expected_rows=%d dup_keys=%d missing=%d windows=%d city_windows=%d bad_msgs=%d bad_mov=%d max_rel_spd=%.2e max_rel_spd2=%.2e veh_diff_rows=%d veh_max_abs_diff=%d no_base=%d veh_ratio_p5_50_95=%s spd_ratio_p5_50_95=%s"
      % (c_rows, c_expected, c_rows - c_keys, c_missing, c_win, len(out), c_bad_msgs, c_bad_mov,
         c_rel_spd, c_rel_spd2, cm["veh_diff_rows"] or 0, cm["veh_max_abs_diff"] or 0,
         qb["no_base"] or 0, fmt(qb["vq"]), fmt(qb["sq"])))
cell_ok = (c_rows > 0 and c_rows == c_keys and c_missing == 0 and c_rows == c_expected
           and c_bad_msgs == 0 and c_bad_mov == 0 and c_rel_spd < TOL and c_rel_spd2 < TOL
           and c_win == len(out))

an = (spark.table(ALERTS)
      .where((F.col("run_id") == RUN) & F.col("alert_type").startswith("anomaly"))
      .select("alert_type", "w_start", "h3_r8", "value", "baseline", "ratio")
      .persist())
n_an = an.count()
n_an_keys = an.select(*KEY).distinct().count()
exp_an = anomalies(sc, spark).select(*KEY).persist()
n_exp_an = exp_an.count()
a_missing = exp_an.join(an.select(*KEY), KEY, "left_anti").count()
a_extra = an.select(*KEY).join(exp_an, KEY, "left_anti").count()
by_type = {r["alert_type"]: r["count"] for r in an.groupBy("alert_type").count().collect()}
sup = (with_slot(sc).groupBy("w_start", "day_type", "slot").agg(F.sum("n_msgs").alias("tot_msgs"))
       .join(F.broadcast(spark.table(BASE).select("day_type", "slot", "mean_msgs")), ["day_type", "slot"])
       .where(F.col("tot_msgs") < THRESH * F.col("mean_msgs")).count())

for r in (an.withColumn("ws", F.date_format("w_start", "yyyy-MM-dd'T'HH:mm"))
          .orderBy(F.when(F.col("alert_type") == "anomaly_slow", F.col("ratio")).otherwise(1.0 / F.col("ratio")))
          .limit(10).collect()):
    print("RESULT_AN_TOP type=%s start=%s h3=%s value=%.1f baseline=%.2f ratio=%.2f"
          % (r["alert_type"], r["ws"], r["h3_r8"], r["value"], r["baseline"], r["ratio"]))

print("RESULT_AN n=%d slow=%d crowd=%d expected=%d dup=%d missing=%d extra=%d suppressed_windows=%d"
      % (n_an, by_type.get("anomaly_slow", 0), by_type.get("anomaly_crowd", 0), n_exp_an,
         n_an - n_an_keys, a_missing, a_extra, sup))
an_ok = n_an == n_an_keys and a_missing == 0 and a_extra == 0

ok = city_ok and cell_ok and an_ok
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
sys.exit(0 if ok else 1)
