#!/usr/bin/env bash
set -uo pipefail
ok()   { printf "  \033[32mOK\033[0m   %s\n" "$1"; }
fail() { printf "  \033[31mFAIL\033[0m %s\n" "$1"; FAILED=1; }
FAILED=0

echo "1) Running containers"
docker compose ps --format 'table {{.Name}}\t{{.State}}\t{{.Status}}'

echo; echo "2) Iceberg REST catalog"
curl -fsS http://localhost:8181/v1/config >/dev/null && ok "REST catalog answers on :8181" || fail "REST catalog does not answer"

echo; echo "3) MinIO"
curl -fsS http://localhost:9000/minio/health/live >/dev/null && ok "MinIO is alive on :9000 (console :9001)" || fail "MinIO does not answer"

echo; echo "4) Spark writes Iceberg table demo.smoke.ping"
docker exec spark-iceberg spark-sql -S -e "
  CREATE NAMESPACE IF NOT EXISTS demo.smoke;
  CREATE TABLE IF NOT EXISTS demo.smoke.ping (id INT, msg STRING, ts TIMESTAMP) USING iceberg;
  INSERT INTO demo.smoke.ping VALUES (1, 'hello from spark', current_timestamp());
  SELECT count(*) FROM demo.smoke.ping;" 2>/dev/null | tail -1 | grep -qE '^[0-9]+$' \
  && ok "Spark can write and read the Iceberg table" || fail "Spark cannot write the table (see: docker logs spark-iceberg)"

echo; echo "5) Trino reads the same table through catalog iceberg"
OUT=$(docker exec trino trino --output-format TSV --execute "SELECT count(*) FROM iceberg.smoke.ping" 2>&1)
echo "$OUT" | grep -qE '^[0-9]+$' && ok "Trino sees $OUT rows in iceberg.smoke.ping" || fail "Trino error: $OUT"

echo; echo "6) Trino TPC-H (for the seminar)"
OUT=$(docker exec trino trino --output-format TSV --execute "SELECT count(*) FROM tpch.tiny.lineitem" 2>&1)
echo "$OUT" | grep -qE '^[0-9]+$' && ok "tpch.tiny.lineitem has $OUT rows" || fail "TPC-H error: $OUT"

if docker compose ps --services --status running | grep -qx presto; then
echo; echo "6b) PrestoDB reads the same Iceberg table and TPC-H"
OUT=$(docker exec presto presto-cli --server localhost:8080 --output-format TSV --execute "SELECT count(*) FROM iceberg.smoke.ping" 2>&1 | tail -1)
echo "$OUT" | grep -qE '^[0-9]+$' && ok "PrestoDB sees $OUT rows in iceberg.smoke.ping" || fail "PrestoDB Iceberg read error: $OUT"
OUT=$(docker exec presto presto-cli --server localhost:8080 --output-format TSV --execute "SELECT count(*) FROM tpch.tiny.lineitem" 2>&1 | tail -1)
echo "$OUT" | grep -qE '^[0-9]+$' && ok "PrestoDB tpch.tiny.lineitem has $OUT rows (must match Trino)" || fail "PrestoDB TPC-H error: $OUT"
VER_T=$(docker exec trino trino --output-format TSV --execute "SELECT node_version FROM system.runtime.nodes LIMIT 1" 2>/dev/null)
VER_P=$(docker exec presto presto-cli --server localhost:8080 --output-format TSV --execute "SELECT node_version FROM system.runtime.nodes LIMIT 1" 2>/dev/null | tail -1)
ok "Versions: Trino $VER_T | PrestoDB $VER_P"
else
  echo; echo "6b) PrestoDB is not running (skipped). Start it with: docker compose --profile seminar up -d presto"
fi

echo; echo "7) Spark workers registered with the master"
N=$(curl -fsS http://localhost:8080/json/ 2>/dev/null | python3 -c 'import sys,json; d=json.load(sys.stdin); print(sum(1 for w in d["workers"] if w["state"]=="ALIVE"))' 2>/dev/null || echo "?")
ok "Spark master has $N ALIVE workers (core: 1, profile scale: 3)"

if docker compose ps --services --status running | grep -qx kafka; then
  echo; echo "8) Kafka"
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
    --create --if-not-exists --topic smoke --partitions 1 --replication-factor 1 >/dev/null 2>&1
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list 2>/dev/null | grep -qx smoke \
    && ok "Kafka can create a topic" || fail "Kafka error (see: docker logs kafka)"
fi

if docker compose ps --services --status running | grep -qx superset; then
  echo; echo "9) Superset"
  curl -fsS http://localhost:8088/health >/dev/null && ok "Superset is alive on :8088 (admin / password in .env)" || fail "Superset is not up yet (the first start takes 1-2 minutes)"
fi

echo
[ "$FAILED" = 0 ] && echo "Everything works." || { echo "Some steps failed, see the FAIL lines above."; exit 1; }
