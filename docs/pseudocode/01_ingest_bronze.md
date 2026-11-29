# 01_ingest_bronze.ipynb — raw JSON → Iceberg Bronze, then data checks

```
# 1. Spark
spark ← SparkSession(master local[4], driver 5g, time zone Asia/Ho_Chi_Minh, 64 shuffle partitions)

# 2. Files
files  ← all *.json under RAW, except sample.json, sorted
sample ← sample.json
PRINT number of files and total size; PRINT mapping CSV path

# 3. Schema
raw_sample ← read sample.json as multi-line JSON
SCHEMA     ← raw_sample.schema               # reused for all files, avoids inferring over 35 GB

FUNCTION flatten(df)
    keep msgType AS msg_type, every field of msgBusWayPoint, input file name AS source_file
    ts         ← datetime (epoch seconds) as timestamp
    event_date ← date(ts) in Vietnam time
    RETURN df

CHECK: min/max of x and y  → x ≈ 106 (longitude), y ≈ 10 (latitude)
CHECK: schema of 1 part1 file + 2 random part2 files equals SCHEMA

# 4. Ingest (resumable)
TABLE ← demo.bus.gps_bronze ; BATCH ← 16
done ← distinct source_file already in TABLE (empty if TABLE missing)
todo ← files NOT IN done
FOR each chunk of BATCH files in todo
    df ← flatten(read chunk with SCHEMA)
    IF TABLE missing THEN create TABLE from df, PARTITIONED BY event_date, fanout writes
    ELSE append df to TABLE                # one Iceberg commit per chunk: a failed chunk writes nothing
    PRINT progress

# 5. Checks against slide 2
SHOW n_msgs, n_vehicles, n_days, ts_from, ts_to, n_files
SHOW % null per column
SHOW columns whose name contains route / stop / station   (expected: none)
m ← mapping CSV
SHOW n_rows, n_vehicles, n_route_no, n_route_id of m
SHOW how many GPS vehicles appear in m
SHOW number and total size of Parquet files of TABLE
daily ← per event_date: weekday, n, n_vehicles, n_daytime (06:30–18:00)
WRITE daily TO out_daily_counts.csv
SHOW per-hour messages and vehicles on 2025-04-02
SHOW GPS vehicles grouped by number of routes in m; route_id with more than one route_no
```
