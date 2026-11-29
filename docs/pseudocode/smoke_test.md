# scripts/smoke_test.sh — end-to-end health check

```
FAILED ← 0
1. SHOW docker compose ps
2. HTTP GET REST catalog :8181/v1/config            → OK / FAIL
3. HTTP GET MinIO :9000/minio/health/live           → OK / FAIL
4. spark-sql: create demo.smoke.ping, insert 1 row, count  → OK if a number comes back
5. Trino: count iceberg.smoke.ping                   → OK if a number comes back
6. Trino: count tpch.tiny.lineitem                   → OK if a number comes back
6b. IF presto is running
        PrestoDB: count iceberg.smoke.ping and tpch.tiny.lineitem; print both engine versions
    ELSE print how to start it
7. Spark master JSON: count ALIVE workers
8. IF kafka is running: create topic "smoke", check it is listed
9. IF superset is running: HTTP GET :8088/health
EXIT 1 IF any step failed, ELSE print "Everything works."
```
