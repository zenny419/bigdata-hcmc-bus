import sys
from pyspark.sql import SparkSession, functions as F

RUN = sys.argv[1]
REF = sys.argv[2] if len(sys.argv) > 2 else "a2"
TOL = 1e-9
SPECS = [
    ("city", "demo.bus.stream_city_10min", ["w_start"], ["n_veh_approx", "n_veh_exact", "n_msgs"], []),
    ("cell", "demo.bus.stream_cell_10min", ["w_start", "h3_r8"], ["n_veh_approx", "n_msgs", "n_mov"],
     ["s_spd", "s_spd2"]),
    ("alerts", "demo.bus.stream_alerts", ["alert_type", "w_start", "h3_r8"], [], ["value", "baseline", "ratio"]),
]

spark = SparkSession.builder.appName("08c_restart_check").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "4")


def keyed(t, run, keys, cols):
    k = F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("-")) for c in keys])
    return spark.table(t).where(F.col("run_id") == run).select(k.alias("k"), "batch_id", *cols)


def rel(a, b):
    x = F.coalesce(F.col(a), F.lit(0.0))
    y = F.coalesce(F.col(b), F.lit(0.0))
    return F.abs(x - y) / F.greatest(F.abs(y), F.lit(1.0))


ok = True
for name, t, keys, ints, flts in SPECS:
    spark.sql("REFRESH TABLE %s" % t)
    cols = ints + flts
    r = keyed(t, RUN, keys, cols).persist()
    f = keyed(t, REF, keys, cols).select("k", *[F.col(c).alias("f_" + c) for c in cols]).persist()
    n_r = r.count()
    n_f = f.count()
    rk = r.select("k").distinct()
    fk = f.select("k").distinct()
    dup = n_r - rk.count()
    dup_ref = n_f - fk.count()
    missing = fk.join(rk, "k", "left_anti").count()
    extra = rk.join(fk, "k", "left_anti").count()
    aggs = [F.count(F.lit(1)).alias("pairs")]
    aggs += [F.sum(F.when(~F.col(c).eqNullSafe(F.col("f_" + c)), 1).otherwise(0)).alias("b_" + c) for c in ints]
    aggs += [F.max(rel(c, "f_" + c)).alias("r_" + c) for c in flts]
    m = r.join(f, "k").agg(*aggs).first()
    bad_int = sum((m["b_" + c] or 0) for c in ints)
    max_rel = max([(m["r_" + c] or 0.0) for c in flts] + [0.0])
    nb = r.select("batch_id").distinct().count()
    t_ok = (n_f > 0 and n_r == n_f and dup == 0 and dup_ref == 0 and missing == 0 and extra == 0
            and bad_int == 0 and max_rel < TOL)
    print("RESULT_RESTART table=%s run=%s ref=%s rows=%d ref_rows=%d dup=%d dup_ref=%d missing=%d extra=%d pairs=%d bad_int=%d max_rel=%.2e batches=%d ok=%d"
          % (name, RUN, REF, n_r, n_f, dup, dup_ref, missing, extra, m["pairs"], bad_int, max_rel, nb, int(t_ok)))
    if dup > 0:
        d = (r.groupBy("k").agg(F.count(F.lit(1)).alias("n"), F.collect_set("batch_id").alias("b"))
             .where(F.col("n") > 1))
        bs = sorted(x["x"] for x in d.select(F.explode("b").alias("x")).distinct().collect())
        print("RESULT_DUP table=%s keys=%d batch_ids=%s" % (name, d.count(), bs))
    ok = ok and t_ok
    r.unpersist()
    f.unpersist()

print("ALL OK" if ok else "CHECK FAILED")
spark.stop()
sys.exit(0 if ok else 1)
