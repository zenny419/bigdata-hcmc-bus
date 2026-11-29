# 00_smoke_test.ipynb — check every link of the stack

```
spark ← get_spark("smoke-local")

# 1. Spark → Iceberg / MinIO
rows ← 4 fake GPS messages with the real field layout (x = longitude, y = latitude)
df   ← DataFrame(rows) + ts (from epoch seconds) + lon, lat
CREATE NAMESPACE demo.smoke
WRITE df TO demo.smoke.gps_sample PARTITIONED BY day(ts)     # create or replace
SHOW the table and its partitions metadata

# 2. Trino reads the same table
conn ← Trino connection (catalog iceberg, schema smoke)
RUN   SELECT vehicle, count, avg(speed) GROUP BY vehicle
PRINT result

# 2b. PrestoDB vs Trino on the same data
q ← reduced TPC-H Q1 on tpch.sf1.lineitem
FOR engine IN {Trino, PrestoDB}
    COUNT rows of iceberg.smoke.gps_sample           # both must see the same table
    TIME  q, PRINT seconds and number of groups

# 3. Spark standalone cluster
spark.stop()
spark ← get_spark("smoke-cluster", cluster = TRUE)
PRINT master URL and default parallelism
RUN   a 5-million-row group-by as a test job

# 4. Kafka (only with --profile stream)
WRITE gps_sample rows as JSON (key = vehicle) TO topic "gps_smoke"
READ  topic "gps_smoke" from the earliest offset and SHOW key, value
spark.stop()
```
