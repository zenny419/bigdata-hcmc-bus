import time
from pyspark.sql import SparkSession, functions as F, types as T

BOOT = "kafka:19092"
D11 = "demo.bus.batch_city_10min"
BASE = "demo.bus.batch_city_base"
ALERTS = "demo.bus.stream_alerts"
RUNS = [("f60", "bus_gps_11d_60"), ("f200", "bus_gps_11d_200")]
N_MSGS = 17696971
TH = [0.25, 0.30, 0.35, 0.50]
GAP = 900
EXCLUDE = ["2025-04-07"]
KNOWN = [("21/4", "2025-04-21 11:00", "2025-04-21 14:45"),
         ("22/4", "2025-04-22 16:40", "2025-04-23 01:25"),
         ("24/4", "2025-04-24 12:15", "2025-04-24 22:15"),
         ("30/4", "2025-04-30 08:20", "2025-04-30 17:00")]
EXPECT = {"22/4", "24/4", "30/4"}
BASE_AN = 0.27

spark = SparkSession.builder.appName("09_stream_eval").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
spark.sparkContext.setLogLevel("WARN")
t0 = time.time()


def windows(table):
    return (spark.table(table)
            .select(F.date_format("w_start", "yyyy-MM-dd HH:mm").alias("s"),
                    F.unix_timestamp("w_start").alias("u"),
                    F.date_format("day", "yyyy-MM-dd").alias("day"),
                    "ratio", "is_loss")
            .orderBy("u").collect())


def merge(us):
    eps = []
    for u in sorted(us):
        if eps and u - eps[-1][1] <= GAP:
            eps[-1][1] = u
            eps[-1][2] += 1
        else:
            eps.append([u, u, 1])
    return eps


def fmt(u):
    return time.strftime("%m-%d_%H:%M", time.gmtime(u + 7 * 3600))


d11 = windows(D11)
base = windows(BASE)
U = {r["s"]: r["u"] for r in d11}
KN = [(n, U[a], U[b]) for n, a, b in KNOWN]


def hits(ep):
    return [n for n, a, b in KN if ep[0] <= b and ep[1] >= a]


loss = {r["u"] for r in d11 if r["is_loss"]}
bep = merge(loss)
for e in bep:
    print("RESULT_BATCH_INC start=%s end=%s n_win=%d known=%s"
          % (fmt(e[0]), fmt(e[1]), e[2], ",".join(hits(e)) or "-"))

al = (spark.table(ALERTS)
      .where((F.col("alert_type") == "signal_loss") & F.col("run_id").isin([r for r, _ in RUNS]))
      .select("run_id", F.unix_timestamp("w_start").alias("u"), F.col("emit_ts").cast("double").alias("e"))
      .collect())

ok = len(d11) == 3168 and len(loss) == 328 and len(base) == 8928
kschema = T.StructType([T.StructField("t", T.LongType()), T.StructField("produce_ts", T.LongType())])

for run, topic in RUNS:
    a = [x for x in al if x["run_id"] == run]
    su = {x["u"] for x in a}
    dup = len(a) - len(su)
    tp, fp, fn = len(su & loss), len(su - loss), len(loss - su)
    prec = tp / len(su) if su else 0.0
    rec = tp / len(loss) if loss else 0.0
    print("RESULT_PR run=%s n_alerts=%d dup=%d tp=%d fp=%d fn=%d precision=%.4f recall=%.4f"
          % (run, len(a), dup, tp, fp, fn, prec, rec))
    sep = merge(su)
    caught = sorted({n for e in sep for n in hits(e)})
    false_inc = [e for e in sep if not hits(e)]
    missed = [n for n, _, _ in KN if n not in caught]
    print("RESULT_INC run=%s n_stream_inc=%d caught=%s n_caught=%d missed=%s false_inc=%d"
          % (run, len(sep), ",".join(caught), len(caught), ",".join(missed) or "-", len(false_inc)))
    ok = ok and dup == 0 and tp == 328 and fp == 0 and fn == 0 and set(caught) == EXPECT and not false_inc

    kt = (spark.read.format("kafka")
          .option("kafka.bootstrap.servers", BOOT)
          .option("subscribe", topic)
          .option("startingOffsets", "earliest")
          .option("endingOffsets", "latest")
          .load()
          .select(F.from_json(F.col("value").cast("string"), kschema).alias("m"))
          .select("m.t", "m.produce_ts")
          .persist())
    n = kt.count()
    ok = ok and n == N_MSGS
    for e in bep:
        first = min((x for x in a if e[0] <= x["u"] <= e[1]), key=lambda x: x["e"], default=None)
        if first is None:
            print("RESULT_DELAY run=%s incident=%s start=%s first_alert_window=NONE" % (run, ",".join(hits(e)), fmt(e[0])))
            ok = False
            continue
        pos = kt.where(F.col("produce_ts") <= int(first["e"] * 1000)).agg(F.max("t")).first()[0]
        pin = kt.where(F.col("t") >= e[0]).agg(F.min("produce_ts")).first()[0]
        dd = (pos - e[0]) / 60.0
        dr = first["e"] - pin / 1000.0
        print("RESULT_DELAY run=%s topic=%s n_msgs=%d incident=%s start=%s first_alert_window=%s delay_real_s=%.1f delay_data_min=%.1f speed_eff=%.1f"
              % (run, topic, n, ",".join(hits(e)), fmt(e[0]), fmt(first["u"]), dr, dd,
                 (pos - e[0]) / dr if dr > 0 else -1.0))
        if run == "f60":
            ok = ok and 30 <= dd <= 35
    kt.unpersist()

bd = [r for r in base if r["day"] not in EXCLUDE]
nbd = len({r["day"] for r in bd})
for th in TH:
    e11 = merge(r["u"] for r in d11 if r["ratio"] is not None and r["ratio"] < th)
    c11 = sorted({n for e in e11 for n in hits(e)})
    f11 = [e for e in e11 if not hits(e)]
    eb = merge(r["u"] for r in bd if r["ratio"] is not None and r["ratio"] < th)
    print("RESULT_SENS th=%.2f known_caught=%d/4 caught=%s fa11_inc=%d fa11_win=%d base_days=%d base_inc=%d base_win=%d base_inc_per_week=%.2f"
          % (th, len(c11), ",".join(c11) or "-", len(f11), sum(e[2] for e in f11), nbd, len(eb),
             sum(e[2] for e in eb), len(eb) * 7.0 / nbd))
    for p, e in ([("11d", e) for e in f11] + [("base", e) for e in eb])[:12]:
        print("RESULT_SENS_EP th=%.2f period=%s start=%s end=%s n_win=%d" % (th, p, fmt(e[0]), fmt(e[1]), e[2]))
    if th == 0.25:
        ok = ok and set(c11) == EXPECT and not f11

an = (spark.table(ALERTS)
      .where(F.col("alert_type").startswith("anomaly") & F.col("run_id").isin([r for r, _ in RUNS]))
      .withColumn("day", F.date_format(F.to_date(F.col("w_start") + F.expr("INTERVAL 5 MINUTES")), "yyyy-MM-dd"))
      .groupBy("run_id", "day")
      .agg(F.count(F.lit(1)).alias("n"),
           F.sum((F.col("alert_type") == "anomaly_slow").cast("int")).alias("slow"),
           F.sum((F.col("alert_type") == "anomaly_crowd").cast("int")).alias("crowd"))
      .collect())
cnt = {(r["run_id"], r["day"]): r for r in an}
lossd = {}
for r in d11:
    lossd[r["day"]] = lossd.get(r["day"], 0) + int(bool(r["is_loss"]))
tot = {"f60": 0, "f200": 0}
same = True
for d in sorted(lossd):
    x = cnt.get(("f60", d))
    y = cnt.get(("f200", d))
    n60 = x["n"] if x else 0
    n200 = y["n"] if y else 0
    tot["f60"] += n60
    tot["f200"] += n200
    same = same and n60 == n200
    print("RESULT_AN_DAY day=%s n=%d slow=%d crowd=%d per_win=%.3f x_base=%.2f loss_windows=%d same_f200=%d"
          % (d, n60, x["slow"] if x else 0, x["crowd"] if x else 0, n60 / 288.0, n60 / 288.0 / BASE_AN,
             lossd[d], int(n60 == n200)))
ok = ok and same and tot["f60"] == 1382 and tot["f200"] == 1382

print("RESULT seconds=%.1f windows_11d=%d loss_windows=%d batch_inc=%d windows_base=%d an_f60=%d an_f200=%d"
      % (time.time() - t0, len(d11), len(loss), len(bep), len(base), tot["f60"], tot["f200"]))
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
