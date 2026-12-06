import time
from pyspark.sql import SparkSession

D1 = "2025-04-15"
D2 = "2025-04-21"
N_WARM = 1
N_MEASURE = 3
BC_ON = "10485760"
CONFIGS = [
    ("aqe_off_bc_off", "false", "-1"),
    ("aqe_off_bc_on", "false", BC_ON),
    ("aqe_on_bc_off", "true", "-1"),
    ("aqe_on_bc_on", "true", BC_ON),
]

SQL = ("SELECT r.route_id, hour(s.ts) AS hr, count(*) AS n_msgs, "
       "avg(s.calc_speed_kmh) AS avg_kmh "
       "FROM demo.bus.gps_silver s "
       "JOIN demo.bus.route_core_cells r ON s.h3_r9 = r.cell "
       "JOIN demo.bus.hourly_coverage c ON c.event_date = s.event_date "
       "AND c.hour = hour(s.ts) "
       "WHERE s.event_date BETWEEN DATE '" + D1 + "' AND DATE '" + D2 + "' "
       "AND NOT c.is_gap AND NOT s.is_stationary "
       "GROUP BY r.route_id, hour(s.ts)")

spark = SparkSession.builder.appName("10_spark_sql_aqe").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
spark.conf.set("spark.sql.shuffle.partitions", "200")
spark.sparkContext.setLogLevel("WARN")

summary = []
for name, aqe, bc in CONFIGS:
    spark.conf.set("spark.sql.adaptive.enabled", aqe)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", bc)
    for i in range(N_WARM):
        spark.sql(SQL).collect()
    ts = []
    for i in range(N_MEASURE):
        df = spark.sql(SQL)
        t0 = time.time()
        out = df.collect()
        ts.append(round(time.time() - t0, 1))
    med = sorted(ts)[1]
    summary.append((name, aqe, bc, str(ts), med, len(out)))
    print("RESULT_B13 %s aqe=%s bc=%s runs=%s median_s=%.1f rows=%d"
          % (name, aqe, bc, ts, med, len(out)))
    print("PLAN_B13_BEGIN " + name)
    df.explain(mode="formatted")
    print("PLAN_B13_END " + name)

print("B13_SUMMARY")
for r in summary:
    print("B13_ROW %s aqe=%s bc=%s runs=%s median_s=%.1f rows=%d" % r)
print("B13_DONE")
