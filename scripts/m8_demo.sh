#!/usr/bin/env bash
RUN=$1
H1=$2
TOPIC=bus_gps_$RUN
cd ~/bigdata-stack || exit 1
if [ -z "$RUN" ] || [ -z "$H1" ] || [ -e "logs/${RUN}.log" ]; then echo "BAD ARGS OR RUN EXISTS"; exit 1; fi
setsid nohup bash -c "docker exec spark-iceberg python3 /home/iceberg/notebooks/bus/07c_replay_producer.py 2025-04-30 $H1 2025-04-30 10 60 $TOPIC; echo EXIT \$?" > "logs/${RUN}_prod.log" 2>&1 &
setsid nohup bash -c "docker exec spark-iceberg spark-submit /home/iceberg/notebooks/bus/08_stream_alerts.py $TOPIC $RUN live; echo EXIT \$?" > "logs/${RUN}.log" 2>&1 &
SQL="SELECT format_datetime(c.w_start AT TIME ZONE 'Asia/Ho_Chi_Minh', 'HH:mm') AS window_start, c.n_veh_approx AS buses_reporting, c.n_msgs AS messages, CASE WHEN a.w_start IS NOT NULL THEN '<<< SIGNAL LOSS ALERT' ELSE '' END AS alert FROM iceberg.bus.stream_city_10min c LEFT JOIN (SELECT DISTINCT w_start FROM iceberg.bus.stream_alerts WHERE run_id = '$RUN' AND alert_type LIKE 'signal%') a ON c.w_start = a.w_start WHERE c.run_id = '$RUN' ORDER BY c.w_start DESC LIMIT 16"
T0=$(date +%s)
while true; do
  OUT=$(docker exec trino trino --output-format ALIGNED --execute "$SQL" 2>/dev/null)
  SRC=$(grep -a "^HOUR" "logs/${RUN}_prod.log" | tail -n 1 | cut -c1-70)
  clear
  echo "Kafka -> Spark Structured Streaming -> Iceberg   |   replay of 30 Apr 2025 at 60x (1 s = 1 min of data)"
  echo "elapsed: $(( $(date +%s) - T0 )) s   |   producer: ${SRC:-starting}"
  echo
  echo "$OUT"
  sleep 1
done
