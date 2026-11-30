import csv
import sys
import time
from pyspark.sql import SparkSession, functions as F

D1 = sys.argv[1] if len(sys.argv) > 1 else "2025-03-20"
D2 = sys.argv[2] if len(sys.argv) > 2 else "2025-05-11"
B = int(sys.argv[3]) if len(sys.argv) > 3 else 32
R = int(sys.argv[4]) if len(sys.argv) > 4 else 4
J_KEEP = 0.2
N_PART = 16
OUT = "/home/iceberg/notebooks/bus/out_lsh_exact_vs_lsh.csv"

spark = SparkSession.builder.appName("06h_exact_vs_lsh").getOrCreate()

t0 = time.time()
ids_tbl = spark.table("demo.bus.vehicle_day_ids").select("id", "vehicle", "event_date")
s = (spark.table("demo.bus.vehicle_day_minhash")
     .where(F.col("event_date").between(F.lit(D1).cast("date"), F.lit(D2).cast("date")))
     .join(ids_tbl, ["vehicle", "event_date"])
     .select("id", "cells", "n_cells"))
n = s.count()
n_total = n * (n - 1) // 2

a = s.select(F.col("id").alias("id_a"), F.col("cells").alias("ca"), F.col("n_cells").alias("na")).repartition(N_PART)
b = F.broadcast(s.select(F.col("id").alias("id_b"), F.col("cells").alias("cb"), F.col("n_cells").alias("nb")))
pairs = (a.join(b, F.col("id_a") < F.col("id_b"))
         .withColumn("inter", F.size(F.array_intersect("ca", "cb")))
         .select("id_a", "id_b", (F.col("inter") / (F.col("na") + F.col("nb") - F.col("inter"))).alias("j"))
         .where(F.col("j") >= J_KEEP))
pairs.writeTo("demo.bus.exact_pairs").createOrReplace()
seconds_exact = time.time() - t0

ids = s.select("id")
cand = (spark.table("demo.bus.lsh_candidates")
        .where((F.col("b") == B) & (F.col("r") == R))
        .join(F.broadcast(ids.select(F.col("id").alias("id_a"))), "id_a", "left_semi")
        .join(F.broadcast(ids.select(F.col("id").alias("id_b"))), "id_b", "left_semi")
        .select("id_a", "id_b", F.lit(1).alias("is_cand")))
n_cand = cand.count()

k = F.least(F.floor(F.col("j") * 20), F.lit(19)).cast("int")
rows = (spark.table("demo.bus.exact_pairs")
        .join(cand, ["id_a", "id_b"], "left")
        .groupBy(k.alias("k"))
        .agg(F.count("*").alias("n_pairs"),
             F.sum(F.coalesce("is_cand", F.lit(0))).alias("n_cand"),
             F.avg("j").alias("mean_j"))
        .orderBy("k")
        .collect())
seconds_total = time.time() - t0

bins = [(r["k"], r["n_pairs"], r["n_cand"], r["mean_j"]) for r in rows]
n_kept = sum(x[1] for x in bins)
n_cand_kept = sum(x[2] for x in bins)
n_low = n_total - n_kept
n_cand_low = n_cand - n_cand_kept


def recall(t):
    k0 = int(round(t * 20))
    tot = sum(x[1] for x in bins if x[0] >= k0)
    hit = sum(x[2] for x in bins if x[0] >= k0)
    return tot, hit, (hit / tot if tot else 0.0)


with open(OUT, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["j_bin", "n_pairs", "n_cand", "p_emp", "p_theory", "mean_j"])
    w.writerow(["lt_%.2f" % J_KEEP, n_low, n_cand_low, round(n_cand_low / max(n_low, 1), 6), "", ""])
    for kk, n_p, n_c, mj in bins:
        p_emp = round(n_c / n_p, 4)
        p_th = round(1 - (1 - mj ** R) ** B, 4)
        w.writerow(["%.2f" % (kk * 0.05), n_p, n_c, p_emp, p_th, round(mj, 4)])
        print(f"RESULT_BIN j_bin={kk * 0.05:.2f} n_pairs={n_p} n_cand={n_c} p_emp={p_emp} p_theory={p_th}")

print(f"RESULT d1={D1} d2={D2} b={B} r={R} seconds_exact={seconds_exact:.1f} seconds_total={seconds_total:.1f} "
      f"n={n} n_pairs={n_total} n_kept={n_kept} n_cand={n_cand} frac_cand={n_cand / max(n_total, 1):.5f} "
      f"n_cand_lt={n_cand_low}")
res = {}
for t in (0.3, 0.5, 0.7):
    tot, hit, rc = recall(t)
    res[t] = rc
    print(f"RESULT_RECALL t={t} n_exact={tot} n_hit={hit} recall={rc:.4f}")

ok = n_kept <= n_total and n_cand_kept <= n_cand and res[0.7] >= 0.99 and res[0.5] >= 0.90
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
