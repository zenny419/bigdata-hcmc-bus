import sys
import time
from datetime import date, timedelta
from pyspark.sql import SparkSession, functions as F

D1 = sys.argv[1] if len(sys.argv) > 1 else "2025-04-21"
D2 = sys.argv[2] if len(sys.argv) > 2 else "2025-05-01"
HOLIDAYS = ["2025-04-07", "2025-04-30", "2025-05-01"]
OUT = sys.argv[3] if len(sys.argv) > 3 else "demo.bus.batch_city_10min"
REPLAY_TOTAL = 17696971

spark = SparkSession.builder.appName("07e_batch_city").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
spark.sparkContext.setLogLevel("WARN")
t0 = time.time()

prev = (date.fromisoformat(D1) - timedelta(days=1)).isoformat()

s = (spark.table("demo.bus.gps_silver")
     .where(F.col("event_date").between(F.date_sub(F.lit(D1).cast("date"), 1), F.date_add(F.lit(D2).cast("date"), 1)))
     .withColumn("ets", F.col("ts").cast("timestamp"))
     .where((F.col("ets") >= F.to_timestamp(F.lit(D1 + " 00:00:00")))
            & (F.col("ets") <= F.to_timestamp(F.lit(D2 + " 23:59:59"))))
     .select("vehicle", "ets"))
n_total = s.count()

agg = (s.groupBy(F.window("ets", "10 minutes", "5 minutes").alias("w"))
       .agg(F.countDistinct("vehicle").alias("n_veh"), F.count(F.lit(1)).alias("n_msgs"))
       .select(F.col("w.start").alias("w_start"), "n_veh", "n_msgs"))

grid = spark.sql(
    "SELECT explode(sequence(to_timestamp('%s 23:55:00'), to_timestamp('%s 23:50:00'), interval 5 minutes)) AS w_start"
    % (prev, D2))

base = spark.table("demo.bus.baseline_city_10min").select("day_type", "slot", "med_veh")

r = (grid.join(agg, "w_start", "left")
     .fillna(0, ["n_veh", "n_msgs"])
     .withColumn("w_end", F.col("w_start") + F.expr("INTERVAL 10 MINUTES"))
     .withColumn("day", F.to_date(F.col("w_start") + F.expr("INTERVAL 5 MINUTES")))
     .withColumn("d0", F.to_date("w_start"))
     .withColumn("day_type", F.when(F.dayofweek("d0").isin(1, 7) | F.col("d0").cast("string").isin(HOLIDAYS), "weekend")
                 .otherwise("weekday"))
     .withColumn("slot", ((F.hour("w_start") * 60 + F.minute("w_start")) / 5).cast("int"))
     .join(base, ["day_type", "slot"], "left")
     .withColumn("ratio", F.col("n_veh") / F.col("med_veh"))
     .withColumn("is_loss", F.col("ratio") < 0.25)
     .select("day", "w_start", "w_end", "day_type", "slot", "n_veh", "n_msgs", "med_veh", "ratio", "is_loss"))
r.writeTo(OUT).createOrReplace()
r = spark.table(OUT)

rows = (r.select(F.date_format("day", "yyyy-MM-dd").alias("day"),
                 F.date_format("w_start", "yyyy-MM-dd HH:mm").alias("s"),
                 F.unix_timestamp("w_start").alias("u"),
                 "n_veh", "n_msgs", "med_veh", "ratio", "is_loss")
        .orderBy("u").collect())

days = {}
for x in rows:
    d = days.setdefault(x["day"], dict(n=0, empty=0, min_veh=None, min_msgs=None, n_loss=0, no_base=0))
    d["n"] += 1
    d["empty"] += int(x["n_veh"] == 0)
    d["min_veh"] = x["n_veh"] if d["min_veh"] is None else min(d["min_veh"], x["n_veh"])
    d["min_msgs"] = x["n_msgs"] if d["min_msgs"] is None else min(d["min_msgs"], x["n_msgs"])
    d["n_loss"] += int(bool(x["is_loss"]))
    d["no_base"] += int(x["med_veh"] is None)
for k in sorted(days):
    d = days[k]
    print("RESULT_DAY day=%s windows=%d empty=%d min_veh=%d min_msgs=%d n_loss=%d no_base=%d"
          % (k, d["n"], d["empty"], d["min_veh"], d["min_msgs"], d["n_loss"], d["no_base"]))

eps = []
for i, x in enumerate(rows):
    if not x["is_loss"]:
        continue
    if eps and x["u"] - eps[-1]["u1"] == 300:
        e = eps[-1]
        e["u1"], e["s1"], e["i1"] = x["u"], x["s"], i
        e["n"] += 1
        e["min_veh"] = min(e["min_veh"], x["n_veh"])
        e["max_ratio"] = max(e["max_ratio"], x["ratio"])
        e["empty"] += int(x["n_veh"] == 0)
    else:
        eps.append(dict(u0=x["u"], u1=x["u"], s0=x["s"], s1=x["s"], i0=i, i1=i, n=1,
                        min_veh=x["n_veh"], max_ratio=x["ratio"], empty=int(x["n_veh"] == 0)))
for e in eps:
    print("RESULT_EP start=%s end=%s n_win=%d min_veh=%d max_ratio=%.3f empty=%d"
          % (e["s0"], e["s1"], e["n"], e["min_veh"], e["max_ratio"], e["empty"]))
    for j in list(range(max(e["i0"] - 3, 0), e["i0"] + 2)) + list(range(e["i1"] - 1, min(e["i1"] + 3, len(rows)))):
        y = rows[j]
        print("EDGE %s n_veh=%d n_msgs=%d med_veh=%s ratio=%s"
              % (y["s"], y["n_veh"], y["n_msgs"], y["med_veh"], "%.3f" % y["ratio"] if y["ratio"] is not None else "NA"))

d30 = days.get("2025-04-30")
ok30 = (d30 is not None and d30["n"] == 288 and d30["min_veh"] == 1 and d30["min_msgs"] == 20 and d30["n_loss"] == 105
        and any(e["s0"] == "2025-04-30 08:20" and e["s1"] == "2025-04-30 17:00" for e in eps)) or (D1, D2) != ("2025-04-21", "2025-05-01")
no_base = sum(d["no_base"] for d in days.values())
ok_total = n_total == REPLAY_TOTAL or (D1, D2) != ("2025-04-21", "2025-05-01")
print("RESULT seconds=%.1f n_msgs_total=%d replay_total=%d windows=%d days=%d no_base=%d n_episodes=%d ok30=%d ok_total=%d"
      % (time.time() - t0, n_total, REPLAY_TOTAL, len(rows), len(days), no_base, len(eps), int(ok30), int(ok_total)))
print("ALL OK" if ok30 and ok_total and no_base == 0 else "CHECK FAILED")
spark.stop()
