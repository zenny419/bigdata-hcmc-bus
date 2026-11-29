import csv
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timezone
from operator import add

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

LON_MIN, LON_MAX = 106.30, 107.10
LAT_MIN, LAT_MAX = 10.30, 11.20
OUT_DIR = "/home/iceberg/notebooks/bus"
OUT_RULES = os.path.join(OUT_DIR, "out_mapreduce_rules.csv")
RUNS = os.path.join(OUT_DIR, "runs.csv")
RUNS_HEADER = ["run_id", "technique", "config", "n_rows", "metric", "value", "seconds", "machine"]
MACHINE = "azure_E4as_v4_local4"
SILVER = {"r1_missing_fields": 0, "r2_out_of_bbox": 235207, "r3_duplicate": 4656938}


def classify(rec):
    vehicle, dt, x, y = rec
    if vehicle is None or dt is None or x is None or y is None:
        return "r1_missing_fields"
    if not (LON_MIN <= x <= LON_MAX and LAT_MIN <= y <= LAT_MAX):
        return "r2_out_of_bbox"
    return "pass"


def is_pass(rec):
    return classify(rec) == "pass"


def dup_pair(kv):
    n = kv[1]
    return (1 if n > 1 else 0, n - 1)


def add_pair(a, b):
    return (a[0] + b[0], a[1] + b[1])


def stage_metrics(sc, group):
    try:
        url = sc.uiWebUrl + "/api/v1/applications/" + sc.applicationId
        with urllib.request.urlopen(url + "/jobs") as r:
            jobs = json.load(r)
        stage_ids = {s for j in jobs if j.get("jobGroup") == group for s in j["stageIds"]}
        nbytes = nrecs = 0
        for sid in stage_ids:
            with urllib.request.urlopen(f"{url}/stages/{sid}") as r:
                for attempt in json.load(r):
                    nbytes += attempt.get("shuffleWriteBytes", 0)
                    nrecs += attempt.get("shuffleWriteRecords", 0)
        return nbytes, nrecs
    except Exception as e:
        print(f"[{group}] cannot read Spark UI metrics: {e}", flush=True)
        return -1, -1


def timed(sc, group, fn):
    sc.setJobGroup(group, group)
    t0 = time.time()
    result = fn()
    secs = round(time.time() - t0, 1)
    nbytes, nrecs = stage_metrics(sc, group)
    print(f"[{group}] {secs} s | shuffle write {nbytes / 1024 ** 2:.2f} MB, {nrecs} records", flush=True)
    return result, secs, nbytes, nrecs


def main():
    spark = SparkSession.builder.appName("05_mapreduce_cleaning").getOrCreate()
    sc = spark.sparkContext
    run_id = "mapreduce_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
    print(f"run_id {run_id} | Spark UI {sc.uiWebUrl}", flush=True)

    df = spark.table("demo.bus.gps_bronze").select("vehicle", "datetime", "x", "y")
    bronze = df.rdd.map(tuple)
    kept = bronze.filter(is_pass)

    rules, s12, b12, n12 = timed(
        sc, "rdd_r1_r2_reduceByKey",
        lambda: dict(bronze.map(lambda r: (classify(r), 1)).reduceByKey(add).collect()))
    n_in = sum(rules.values())
    n_pass = rules.get("pass", 0)
    print(f"n_in {n_in} | pass {n_pass} | {rules}", flush=True)

    (dup_keys, r3), s3, b3, n3 = timed(
        sc, "rdd_r3_reduceByKey",
        lambda: kept.map(lambda r: ((r[0], r[1]), 1)).reduceByKey(add).map(dup_pair).reduce(add_pair))
    print(f"r3 duplicate rows {r3} | duplicate keys {dup_keys}", flush=True)

    by_vehicle = kept.map(lambda r: (r[0], 1))
    rv, s_rbk, b_rbk, n_rbk = timed(
        sc, "rdd_vehicle_reduceByKey", lambda: dict(by_vehicle.reduceByKey(add).collect()))
    gv, s_gbk, b_gbk, n_gbk = timed(
        sc, "rdd_vehicle_groupByKey", lambda: dict(by_vehicle.groupByKey().mapValues(len).collect()))
    print(f"vehicles {len(rv)} | reduceByKey == groupByKey: {rv == gv}", flush=True)

    rule_col = (
        F.when(F.col("vehicle").isNull() | F.col("datetime").isNull()
               | F.col("x").isNull() | F.col("y").isNull(), "r1_missing_fields")
        .when(~(F.col("x").between(LON_MIN, LON_MAX) & F.col("y").between(LAT_MIN, LAT_MAX)), "r2_out_of_bbox")
        .otherwise("pass"))
    df_rules, s_df12, _, _ = timed(
        sc, "df_r1_r2",
        lambda: {r["rule"]: r["count"] for r in df.groupBy(rule_col.alias("rule")).count().collect()})
    df_r3, s_df3, _, _ = timed(
        sc, "df_r3",
        lambda: df.where(rule_col == "pass").groupBy("vehicle", "datetime").count()
        .where("count > 1").agg(F.sum(F.col("count") - 1)).first()[0] or 0)

    rdd_vals = {
        "r1_missing_fields": rules.get("r1_missing_fields", 0),
        "r2_out_of_bbox": rules.get("r2_out_of_bbox", 0),
        "r3_duplicate": r3,
    }
    df_vals = {
        "r1_missing_fields": df_rules.get("r1_missing_fields", 0),
        "r2_out_of_bbox": df_rules.get("r2_out_of_bbox", 0),
        "r3_duplicate": df_r3,
    }
    all_ok = True
    with open(OUT_RULES, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["rule", "rdd", "dataframe", "silver", "match"])
        for k, v in SILVER.items():
            ok = rdd_vals[k] == v and df_vals[k] == v
            all_ok = all_ok and ok
            w.writerow([k, rdd_vals[k], df_vals[k], v, ok])
            print(f"{k}: rdd {rdd_vals[k]} | dataframe {df_vals[k]} | silver {v} | {'OK' if ok else 'MISMATCH'}", flush=True)

    rows = [
        [run_id, "mapreduce_rdd", "r1_r2_reduceByKey", n_in, "r1_missing_fields", rdd_vals["r1_missing_fields"], s12, MACHINE],
        [run_id, "mapreduce_rdd", "r1_r2_reduceByKey", n_in, "r2_out_of_bbox", rdd_vals["r2_out_of_bbox"], s12, MACHINE],
        [run_id, "mapreduce_rdd", "r1_r2_reduceByKey", n_in, "shuffle_write_bytes", b12, s12, MACHINE],
        [run_id, "mapreduce_rdd", "r3_reduceByKey", n_pass, "r3_duplicate", r3, s3, MACHINE],
        [run_id, "mapreduce_rdd", "r3_reduceByKey", n_pass, "r3_duplicate_keys", dup_keys, s3, MACHINE],
        [run_id, "mapreduce_rdd", "r3_reduceByKey", n_pass, "shuffle_write_bytes", b3, s3, MACHINE],
        [run_id, "mapreduce_rdd", "r3_reduceByKey", n_pass, "shuffle_write_records", n3, s3, MACHINE],
        [run_id, "mapreduce_rdd", "vehicle_reduceByKey", n_pass, "shuffle_write_bytes", b_rbk, s_rbk, MACHINE],
        [run_id, "mapreduce_rdd", "vehicle_reduceByKey", n_pass, "shuffle_write_records", n_rbk, s_rbk, MACHINE],
        [run_id, "mapreduce_rdd", "vehicle_groupByKey", n_pass, "shuffle_write_bytes", b_gbk, s_gbk, MACHINE],
        [run_id, "mapreduce_rdd", "vehicle_groupByKey", n_pass, "shuffle_write_records", n_gbk, s_gbk, MACHINE],
        [run_id, "mapreduce_dataframe", "r1_r2_groupBy", n_in, "r2_out_of_bbox", df_vals["r2_out_of_bbox"], s_df12, MACHINE],
        [run_id, "mapreduce_dataframe", "r3_groupBy", n_pass, "r3_duplicate", df_r3, s_df3, MACHINE],
    ]
    new_file = not os.path.exists(RUNS)
    with open(RUNS, "a", newline="") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(RUNS_HEADER)
        w.writerows(rows)

    print("ALL OK" if all_ok else "SOME MISMATCH", flush=True)
    spark.stop()
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
