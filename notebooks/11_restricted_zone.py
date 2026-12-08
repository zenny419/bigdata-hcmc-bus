import csv
import statistics
import time
from datetime import date, timedelta
from pyspark.sql import SparkSession, functions as F

ZONE = "/home/iceberg/bus-data/vung_cam_h3_r9.csv"
MAPPING = "/home/iceberg/bus-data/ref/vehicle_route_mapping.csv"
OUT = "/home/iceberg/notebooks/bus/out_b17_routes.csv"
MIN_VEH = 3
CUT = 0.2
HOLIDAYS = {"2025-04-07", "2025-04-30", "2025-05-01"}
EVENTS = [
    ("p1_0418", "2025-04-18", 36, 45),
    ("p2_0422", "2025-04-22", 31, 45),
    ("sd_0425", "2025-04-25", 31, 45),
    ("td_0427", "2025-04-27", 2, 19),
    ("main_0430", "2025-04-30", 2, 19),
    ("x3d_0429", "2025-04-29", 32, 39),
    ("ctl_0411", "2025-04-11", 31, 45),
    ("ctl_0406", "2025-04-06", 2, 19),
]
BASE = [date(2025, 3, 21) + timedelta(i) for i in range(31)]
BASE = [d for d in BASE if d.isoformat() not in ("2025-04-07", "2025-04-18")]


def day_type(d):
    return "weekend" if d.weekday() >= 5 or d.isoformat() in HOLIDAYS else "weekday"


t0 = time.time()
spark = SparkSession.builder.appName("11_restricted_zone").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")

cov = {(r.event_date, r.hour): bool(r.is_gap) for r in spark.table("demo.bus.hourly_coverage").collect()}


def slot_ok(d, s):
    h = s // 2 + 2
    return cov.get((d + timedelta(days=h // 24), h % 24)) is False


zone = spark.read.option("header", True).csv(ZONE)
mp = spark.read.option("header", True).csv(MAPPING)
single = (mp.groupBy("vehicle")
          .agg(F.countDistinct("route_id").alias("n"), F.min("route_id").alias("route_id"))
          .where("n = 1")
          .select("vehicle", "route_id"))
rno = {r.route_id: r.route_no for r in mp.groupBy("route_id").agg(F.min("route_no").alias("route_no")).collect()}

days = set(BASE) | {date.fromisoformat(e[1]) for e in EVENTS}
scan = sorted({x for d in days for x in (d, d + timedelta(1))})

svc = F.from_utc_timestamp(F.timestamp_seconds("datetime"), "Asia/Ho_Chi_Minh") - F.expr("INTERVAL 2 HOURS")
pts = (spark.table("demo.bus.gps_silver")
       .where(F.col("event_date").isin(scan) & (F.col("is_stationary") == False))
       .join(F.broadcast(zone), F.col("h3_r9") == F.col("cell"))
       .select("vehicle", "edge", F.to_date(svc).alias("svc_date"),
               (F.hour(svc) * 2 + F.floor(F.minute(svc) / 30)).cast("int").alias("slot"))
       .join(F.broadcast(single), "vehicle", "left")
       .fillna({"route_id": "MULTI"})
       .cache())
n_pts = pts.count()
print(f"POINTS n_pts={n_pts} n_scan_days={len(scan)} n_cov_hours={len(cov)}", flush=True)

rows, problems = [], []
for variant in ("core", "core_edge"):
    p = pts.where(F.col("edge") == "0") if variant == "core" else pts
    for name, ds, s1, s2 in EVENTS:
        d = date.fromisoformat(ds)
        slots = [s for s in range(s1, s2 + 1) if slot_ok(d, s)]
        bdays = [b for b in BASE if b != d and day_type(b) == day_type(d) and all(slot_ok(b, s) for s in slots)]
        if not slots or len(bdays) < 3:
            problems.append(f"{variant}/{name}")
            print(f"RESULT_EVENT variant={variant} event={name} date={ds} n_slots={len(slots)}/{s2 - s1 + 1} n_base_days={len(bdays)} SKIPPED", flush=True)
            continue
        got = (p.where(F.col("svc_date").isin([d] + bdays) & F.col("slot").isin(slots))
               .select("route_id", "svc_date", "vehicle").distinct().collect())
        veh = {}
        for r in got:
            for k in (r.route_id, "ALL"):
                veh.setdefault(k, {}).setdefault(r.svc_date, set()).add(r.vehicle)
        aff = []
        for k, byday in sorted(veh.items()):
            base = statistics.median([len(byday.get(b, ())) for b in bdays])
            ev = len(byday.get(d, ()))
            ratio = ev / base if base else None
            flag = int(k not in ("ALL", "MULTI") and base >= MIN_VEH and ratio is not None and ratio <= CUT)
            if flag:
                aff.append(rno.get(k, k))
            rows.append([variant, name, ds, len(slots), len(bdays), k, rno.get(k, k), base, ev,
                         "" if ratio is None else round(ratio, 3), flag])
        a = veh.get("ALL", {})
        a_base = statistics.median([len(a.get(b, ())) for b in bdays])
        n_cand = sum(1 for k, byday in veh.items() if k not in ("ALL", "MULTI")
                     and statistics.median([len(byday.get(b, ())) for b in bdays]) >= MIN_VEH)
        print(f"RESULT_EVENT variant={variant} event={name} date={ds} n_slots={len(slots)}/{s2 - s1 + 1} "
              f"n_base_days={len(bdays)} all_base={a_base} all_event={len(a.get(d, ()))} "
              f"n_routes_base_ge{MIN_VEH}={n_cand} n_affected={len(aff)} affected={sorted(aff)}", flush=True)

with open(OUT, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["variant", "event", "date", "n_slots", "n_base_days", "route_id", "route_no",
                "base_med_veh", "event_veh", "ratio", "affected"])
    w.writerows(rows)

print(f"RESULT seconds={time.time() - t0:.1f} n_rows={len(rows)} problems={problems}", flush=True)
print("ALL OK" if rows else "CHECK FAILED", flush=True)