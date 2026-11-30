import time
import pandas as pd
from pyspark.sql import SparkSession, functions as F

CONFIGS = [(64, 2), (32, 4), (16, 8), (8, 16)]
N_SAMPLE = 600
SEED = 7
BIN = 0.05
N_BINS = 20
MIN_BIN_PAIRS = 200
TOTAL_PAIRS = 210730185
ACTUAL_32x4 = 9225488
OUT = "/home/iceberg/notebooks/bus/out_lsh_scurve.csv"

spark = SparkSession.builder.appName("b10_scurve").getOrCreate()
t0 = time.time()

t = spark.table("demo.bus.vehicle_day_minhash")
n = t.count()
s = (t.sample(fraction=N_SAMPLE / n, seed=SEED)
     .select(F.concat_ws("|", "vehicle", F.col("event_date").cast("string")).alias("k"), "cells", "sig").cache())
a = s.select(*[F.col(c).alias("a_" + c) for c in s.columns])
b = s.select(*[F.col(c).alias("b_" + c) for c in s.columns])
pairs = (a.crossJoin(b).where(F.col("a_k") < F.col("b_k"))
         .withColumn("j", F.size(F.array_intersect("a_cells", "b_cells")) / F.size(F.array_union("a_cells", "b_cells"))))
for B, R in CONFIGS:
    hit = F.exists(F.sequence(F.lit(0), F.lit(B - 1)),
                   lambda i: F.slice("a_sig", i * R + 1, F.lit(R)) == F.slice("b_sig", i * R + 1, F.lit(R)))
    pairs = (pairs.withColumn(f"c_{B}x{R}", hit.cast("int"))
             .withColumn(f"t_{B}x{R}", 1 - F.pow(1 - F.pow(F.col("j"), R), B)))
pairs = pairs.withColumn("j_idx", F.least(F.floor(F.col("j") / BIN), F.lit(N_BINS - 1))).drop("a_cells", "b_cells", "a_sig", "b_sig").cache()
n_pairs = pairs.count()

aggs = [F.count(F.lit(1)).alias("n_pairs"), F.avg("j").alias("mean_j")]
for B, R in CONFIGS:
    aggs += [F.avg(f"c_{B}x{R}").alias(f"pe_{B}x{R}"), F.avg(f"t_{B}x{R}").alias(f"pt_{B}x{R}")]
binned = pairs.groupBy("j_idx").agg(*aggs).orderBy("j_idx").toPandas()
overall = pairs.agg(*[F.avg(f"c_{B}x{R}").alias(f"{B}x{R}") for B, R in CONFIGS]).first()

rows = []
for _, x in binned.iterrows():
    for B, R in CONFIGS:
        rows.append({"j_bin": round(x["j_idx"] * BIN, 2), "b": B, "r": R, "n_pairs": int(x["n_pairs"]),
                     "mean_j": round(x["mean_j"], 4), "p_emp": round(x[f"pe_{B}x{R}"], 4),
                     "p_theory": round(x[f"pt_{B}x{R}"], 4)})
out = pd.DataFrame(rows)
out.to_csv(OUT, index=False)
secs = round(time.time() - t0, 1)

print(f"RESULT seconds={secs} n_sample_vd={s.count()} n_pairs={n_pairs} n_bins={len(binned)} out={OUT}")
ok = True
for B, R in CONFIGS:
    d = out[(out["b"] == B) & (out["r"] == R) & (out["n_pairs"] >= MIN_BIN_PAIRS)]
    max_dev = (d["p_emp"] - d["p_theory"]).abs().max()
    frac = overall[f"{B}x{R}"]
    pred = int(frac * TOTAL_PAIRS)
    thr = (1 / B) ** (1 / R)
    print(f"RESULT_CFG b={B} r={R} threshold={thr:.3f} frac_sample={frac:.5f} pred_n_cand={pred} max_dev={max_dev:.4f}")
    ok = ok and max_dev < 0.10
    if (B, R) == (32, 4):
        ratio = pred / ACTUAL_32x4
        print(f"RESULT_CHECK pred_32x4={pred} actual_32x4={ACTUAL_32x4} ratio={ratio:.3f}")
        ok = ok and 0.7 <= ratio <= 1.3
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
