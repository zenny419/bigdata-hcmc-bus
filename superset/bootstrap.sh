#!/bin/bash
set -e
superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname BigData \
  --email admin@example.com --password "${SUPERSET_ADMIN_PASSWORD:-admin}" || true
superset init
superset set-database-uri --database_name "Trino Iceberg" --uri "trino://admin@trino:8080/iceberg" || true
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --timeout 120 "superset.app:create_app()"
