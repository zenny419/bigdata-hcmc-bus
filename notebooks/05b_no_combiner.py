import csv
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

from pyspark.sql import SparkSession

LON_MIN, LON_MAX = 106.30, 107.10
LAT_MIN, LAT_MAX = 10.30, 11.20
EXPECTED_PASS = 102787424
EXPECTED_VEHICLES = 525
RUNS = "/home/iceberg/notebooks/bus/runs.csv"
GROUP = "rdd_vehicle_partitionBy"

spark = SparkSession.builder.appName("b9_5_no_combiner").getOrCreate()
sc = spark.sparkContext
run_id = "mapreduce_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")


def ok(r):
    if r.vehicle is None or r.datetime is None or r.x is None or r.y is None:
        return False
    return LON_MIN <= r.x <= LON_MAX and LAT_MIN <= r.y <= LAT_MAX


def sum_partition(it):
    acc = {}
    for k, v in it:
        acc[k] = acc.get(k, 0) + v
    return iter(acc.items())


def get_json(url):
    with urllib.request.urlopen(url) as resp:
        return json.load(resp)


def shuffle_of(group):
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    stage_ids = set()
    for j in get_json(f"{base}/jobs"):
        if j.get("jobGroup") == group:
            stage_ids.update(j["stageIds"])
    total_bytes = total_records = 0
    for sid in stage_ids:
        try:
            attempts = get_json(f"{base}/stages/{sid}")
        except urllib.error.HTTPError:
            continue
        for a in attempts:
            if a.get("status") == "COMPLETE":
                total_bytes += a.get("shuffleWriteBytes", 0)
                total_records += a.get("shuffleWriteRecords", 0)
    return total_bytes, total_records


pairs = (
    spark.table("demo.bus.gps_bronze")
    .select("vehicle", "datetime", "x", "y")
    .rdd.filter(ok)
    .map(lambda r: (r.vehicle, 1))
)
n = sc.defaultParallelism

sc.setJobGroup(GROUP, GROUP)
t0 = time.time()
counts = pairs.partitionBy(n).mapPartitions(sum_partition).collect()
secs = time.time() - t0
time.sleep(3)
sb, sr = shuffle_of(GROUP)

total = sum(v for _, v in counts)
nveh = len(counts)
mb = sb / 1024 / 1024
print(
    f"RESULT group={GROUP} n_partitions={n} seconds={secs:.1f} "
    f"shuffle_mb={mb:.2f} shuffle_records={sr} pass={total} vehicles={nveh}",
    flush=True,
)

with open(RUNS, newline="") as f:
    fields = next(csv.reader(f))
config = f"{GROUP} n={n} local[4] driver12g no_combiner"
with open(RUNS, "a", newline="") as f:
    w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore", restval="")
    for metric, value in [
        ("seconds", round(secs, 1)),
        ("shuffle_write_mb", round(mb, 2)),
        ("shuffle_write_records", sr),
        ("n_vehicles", nveh),
    ]:
        w.writerow({
            "run_id": run_id,
            "technique": "mapreduce",
            "config": config,
            "n_rows": total,
            "metric": metric,
            "value": value,
            "seconds": round(secs, 1),
            "machine": "E4as_v4",
        })

good = total == EXPECTED_PASS and nveh == EXPECTED_VEHICLES
print("ALL OK" if good else "MISMATCH", flush=True)
spark.stop()
sys.exit(0 if good else 1)
