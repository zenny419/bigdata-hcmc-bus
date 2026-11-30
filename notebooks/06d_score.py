import sys
import time
from pyspark.sql import SparkSession, functions as F, Window

B = int(sys.argv[1]) if len(sys.argv) > 1 else 32
R = int(sys.argv[2]) if len(sys.argv) > 2 else 4
N_HASH = 128
J_MIN = 0.5
THRESHOLDS = [0.0, 0.3, 0.5, 0.7]
MAPPING = "/home/iceberg/bus-data/ref/vehicle_route_mapping.csv"

spark = SparkSession.builder.appName(f"b10_score_{B}x{R}").getOrCreate()
t0 = time.time()

ids = spark.table("demo.bus.vehicle_day_ids")
sig = spark.table("demo.bus.vehicle_day_minhash").join(ids, ["vehicle", "event_date"]).select("id", "vehicle", "sig")

m = (spark.read.option("header", True).csv(MAPPING)
     .select("vehicle", F.col("route_id").cast("string").alias("route")).distinct())
routes = m.groupBy("vehicle").agg(F.collect_set("route").alias("routes"), F.countDistinct("route").alias("n_routes"))
single = routes.where("n_routes = 1").select("vehicle", F.col("routes")[0].alias("route")).cache()

c = spark.table("demo.bus.lsh_candidates").where((F.col("b") == B) & (F.col("r") == R)).select("id_a", "id_b")
sa = sig.select(F.col("id").alias("id_a"), F.col("vehicle").alias("v_a"), F.col("sig").alias("s_a"))
sb = sig.select(F.col("id").alias("id_b"), F.col("vehicle").alias("v_b"), F.col("sig").alias("s_b"))
pairs = (c.join(F.broadcast(sa), "id_a").join(F.broadcast(sb), "id_b")
         .where(F.col("v_a") != F.col("v_b"))
         .withColumn("j_est", F.aggregate(F.arrays_zip("s_a", "s_b"), F.lit(0),
                                          lambda acc, z: acc + F.when(z["s_a"] == z["s_b"], 1).otherwise(0)) / N_HASH)
         .select("id_a", "id_b", "v_a", "v_b", "j_est")).cache()
n_pairs_diff = pairs.count()

la = single.select(F.col("vehicle").alias("v_a"), F.col("route").alias("r_a"))
lb = single.select(F.col("vehicle").alias("v_b"), F.col("route").alias("r_b"))
lp = pairs.join(la, "v_a").join(lb, "v_b").withColumn("same", (F.col("r_a") == F.col("r_b")).cast("int"))
aggs = []
for t in THRESHOLDS:
    k = str(int(t * 10))
    aggs.append(F.sum(F.when(F.col("j_est") >= t, F.col("same")).otherwise(0)).alias("tp" + k))
    aggs.append(F.sum(F.when(F.col("j_est") >= t, 1).otherwise(0)).alias("np" + k))
pr = lp.agg(*aggs).first()

vd = ids.join(single, "vehicle")
by_route = vd.groupBy("route").count().agg(F.sum(F.col("count") * (F.col("count") - 1) / 2)).first()[0]
by_vehicle = vd.groupBy("vehicle").count().agg(F.sum(F.col("count") * (F.col("count") - 1) / 2)).first()[0]
total_same = int(by_route - by_vehicle)

edges = pairs.where(F.col("j_est") >= J_MIN)
nb = (edges.select(F.col("id_a").alias("src"), F.col("v_b").alias("nv"), "j_est")
      .unionByName(edges.select(F.col("id_b").alias("src"), F.col("v_a").alias("nv"), "j_est"))
      .join(single.select(F.col("vehicle").alias("nv"), "route"), "nv"))
votes = nb.groupBy("src", "route").agg(F.count(F.lit(1)).alias("n_votes"), F.sum("j_est").alias("w"))
top = (votes.withColumn("rk", F.row_number().over(Window.partitionBy("src").orderBy(F.desc("n_votes"), F.desc("w"))))
       .where("rk = 1").select(F.col("src").alias("id"), F.col("route").alias("pred_route"), "n_votes"))
pred = (ids.join(top, "id", "left").join(routes, "vehicle", "left")
        .withColumn("correct", F.when(F.col("pred_route").isNull(), None)
                    .otherwise(F.array_contains("routes", F.col("pred_route")).cast("int")))
        .select(F.lit(B).alias("b"), F.lit(R).alias("r"), "id", "vehicle", "event_date",
                "pred_route", "n_votes", "n_routes", "correct"))
pred.writeTo("demo.bus.lsh_route_pred").using("iceberg").createOrReplace()
build_s = round(time.time() - t0, 1)

p = spark.table("demo.bus.lsh_route_pred")
s = p.agg(F.count(F.lit(1)).alias("n"),
          F.count("pred_route").alias("n_pred"),
          F.avg("correct").alias("acc"),
          F.avg(F.when(F.col("n_routes") == 1, F.col("correct"))).alias("acc_single"),
          F.avg(F.when(F.col("n_routes") > 1, F.col("correct"))).alias("acc_multi"),
          F.sum(F.when(F.col("n_routes") == 1, 1).otherwise(0)).alias("n_vd_single")).first()
top_share = vd.groupBy("route").count().agg(F.max("count")).first()[0] / vd.count()

print(f"RESULT b={B} r={R} seconds={build_s} n_pairs_diff_vehicle={n_pairs_diff} total_same={total_same}")
for t in THRESHOLDS:
    k = str(int(t * 10))
    tp, npos = pr["tp" + k], pr["np" + k]
    print(f"RESULT_PR t={t} n_pos={npos} tp={tp} precision={tp / npos if npos else float('nan'):.4f} recall={tp / total_same:.4f}")
print(f"RESULT_ACC j_min={J_MIN} n={s['n']} n_pred={s['n_pred']} coverage={s['n_pred'] / s['n']:.4f} "
      f"acc={s['acc']:.4f} acc_single={s['acc_single']:.4f} acc_multi={s['acc_multi']:.4f} "
      f"n_vd_single={s['n_vd_single']} baseline_top_route={top_share:.4f}")
ok = s["n"] == 20530 and s["n_pred"] > 0
print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
