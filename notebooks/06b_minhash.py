import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, LongType
from pyspark.ml.feature import CountVectorizer, MinHashLSH

MIN_CELLS = 20
N_HASH = 128
SEED = 42

spark = SparkSession.builder.appName("b10_minhash").getOrCreate()
t0 = time.time()

vdc = spark.table("demo.bus.vehicle_day_cells").where(F.col("n_cells") >= MIN_CELLS)
cv = CountVectorizer(inputCol="cells", outputCol="features", binary=True, minDF=1.0, vocabSize=1 << 20).fit(vdc)
vocab_size = len(cv.vocabulary)
feat = cv.transform(vdc)

mh = MinHashLSH(inputCol="features", outputCol="hashes", numHashTables=N_HASH, seed=SEED).fit(feat)
to_sig = F.udf(lambda hs: [int(h[0]) for h in hs], ArrayType(LongType()))
sig = mh.transform(feat).select("vehicle", "event_date", "n_cells", "cells", to_sig("hashes").alias("sig"))

sig.writeTo("demo.bus.vehicle_day_minhash").using("iceberg").createOrReplace()
build_s = round(time.time() - t0, 1)

t = spark.table("demo.bus.vehicle_day_minhash")
n = t.count()
bad_len = t.where(F.size("sig") != N_HASH).count()

s = t.sample(fraction=400 / n, seed=SEED).select("vehicle", "event_date", "cells", "sig").cache()
a = s.select([F.col(c).alias("a_" + c) for c in s.columns])
b = s.select([F.col(c).alias("b_" + c) for c in s.columns])
pairs = (a.crossJoin(b)
         .where((F.col("a_vehicle") < F.col("b_vehicle"))
                | ((F.col("a_vehicle") == F.col("b_vehicle")) & (F.col("a_event_date") < F.col("b_event_date"))))
         .withColumn("j_exact", F.size(F.array_intersect("a_cells", "b_cells")) / F.size(F.array_union("a_cells", "b_cells")))
         .withColumn("j_est", F.aggregate(F.arrays_zip("a_sig", "b_sig"), F.lit(0),
                                          lambda acc, z: acc + F.when(z["a_sig"] == z["b_sig"], 1).otherwise(0)) / N_HASH)
         .withColumn("err", F.abs(F.col("j_est") - F.col("j_exact"))))
e = pairs.agg(F.count(F.lit(1)).alias("n_pairs"),
              F.avg("err").alias("mae"),
              F.max("err").alias("max_err"),
              F.sum(F.when(F.col("j_exact") >= 0.3, 1).otherwise(0)).alias("n_hi"),
              F.avg(F.when(F.col("j_exact") >= 0.3, F.col("err"))).alias("mae_hi")).first()

print(f"RESULT seconds={build_s} n={n} vocab={vocab_size} bad_len={bad_len} "
      f"n_pairs={e['n_pairs']} mae={e['mae']:.4f} max_err={e['max_err']:.4f} n_hi={e['n_hi']} mae_hi={e['mae_hi']:.4f}")
ok = n == 20530 and bad_len == 0 and e["mae"] < 0.03 and e["mae_hi"] < 0.06
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
