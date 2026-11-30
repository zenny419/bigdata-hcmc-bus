import sys
import time
from pyspark.sql import SparkSession, functions as F, Window

B = int(sys.argv[1]) if len(sys.argv) > 1 else 32
R = int(sys.argv[2]) if len(sys.argv) > 2 else 4
N_HASH = 128
SEED = 42
J_HI = 0.7
assert B * R == N_HASH

spark = SparkSession.builder.appName(f"b10_banding_{B}x{R}").getOrCreate()
t0 = time.time()

sig = spark.table("demo.bus.vehicle_day_minhash")
ids = sig.select("vehicle", "event_date").withColumn(
    "id", F.row_number().over(Window.orderBy("vehicle", "event_date")).cast("long"))
ids.writeTo("demo.bus.vehicle_day_ids").using("iceberg").createOrReplace()
ids = spark.table("demo.bus.vehicle_day_ids")

s = sig.join(ids, ["vehicle", "event_date"]).select("id", "sig")
bands = (s.select("id", F.explode(F.transform(
            F.sequence(F.lit(0), F.lit(B - 1)),
            lambda i: F.struct(i.alias("band"), F.slice("sig", i * R + 1, F.lit(R)).alias("bkey")))).alias("x"))
         .select("id", "x.band", "x.bkey"))
a = bands.select(F.col("id").alias("id_a"), "band", "bkey")
b = bands.select(F.col("id").alias("id_b"), "band", "bkey")
cand = (a.join(b, ["band", "bkey"]).where(F.col("id_a") < F.col("id_b"))
        .groupBy("id_a", "id_b").agg(F.count(F.lit(1)).cast("int").alias("n_bands"))
        .select(F.lit(B).alias("b"), F.lit(R).alias("r"), "id_a", "id_b", "n_bands"))

spark.sql("CREATE TABLE IF NOT EXISTS demo.bus.lsh_candidates "
          "(b int, r int, id_a bigint, id_b bigint, n_bands int) USING iceberg PARTITIONED BY (b, r)")
cand.writeTo("demo.bus.lsh_candidates").overwritePartitions()
build_s = round(time.time() - t0, 1)

c = spark.table("demo.bus.lsh_candidates").where((F.col("b") == B) & (F.col("r") == R))
n_cand = c.count()
n = ids.count()
total = n * (n - 1) // 2

full = sig.join(ids, ["vehicle", "event_date"]).select("id", "cells")
smp = full.sample(fraction=400 / n, seed=SEED).cache()
pa = smp.select(F.col("id").alias("a_id"), F.col("cells").alias("a_cells"))
pb = smp.select(F.col("id").alias("b_id"), F.col("cells").alias("b_cells"))
hi = (pa.crossJoin(pb).where(F.col("a_id") < F.col("b_id"))
      .withColumn("j_exact", F.size(F.array_intersect("a_cells", "b_cells")) / F.size(F.array_union("a_cells", "b_cells")))
      .where(F.col("j_exact") >= J_HI)
      .join(c.select(F.col("id_a").alias("a_id"), F.col("id_b").alias("b_id"), F.lit(1).alias("hit")),
            ["a_id", "b_id"], "left"))
h = hi.agg(F.count(F.lit(1)).alias("n_hi"), F.sum(F.coalesce(F.col("hit"), F.lit(0))).alias("n_hit")).first()
p_theory = 1 - (1 - J_HI ** R) ** B
recall_hi = h["n_hit"] / h["n_hi"] if h["n_hi"] else float("nan")

print(f"RESULT b={B} r={R} seconds={build_s} n={n} n_cand={n_cand} total_pairs={total} "
      f"frac={n_cand / total:.5f} n_hi={h['n_hi']} n_hit={h['n_hit']} recall_hi={recall_hi:.4f} p_theory={p_theory:.4f}")
ok = n == 20530 and h["n_hi"] > 0 and recall_hi >= p_theory - 0.01
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
