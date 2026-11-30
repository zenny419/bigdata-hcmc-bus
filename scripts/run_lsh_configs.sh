#!/usr/bin/env bash
set -u
cd ~/bigdata-stack
docker compose stop trino
for cfg in "8 16" "16 8" "64 2" "32 4"; do
  set -- $cfg
  for step in 06c_banding 06d_score; do
    log=logs/b10_5b_${step}_${1}x${2}.log
    echo "$(date +%T) START $step $1x$2"
    docker exec spark-iceberg spark-submit /home/iceberg/notebooks/bus/$step.py $1 $2 > $log 2>&1
    rc=$?
    echo "$(date +%T) EXIT $rc $step $1x$2"
    [ $rc -ne 0 ] && break
  done
done
docker compose start trino
echo "$(date +%T) CHAIN DONE"
