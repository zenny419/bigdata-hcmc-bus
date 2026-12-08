SELECT
  format_datetime(c.w_start AT TIME ZONE 'Asia/Ho_Chi_Minh', 'yyyy-MM-dd HH:mm') AS w_start,
  format_datetime(c.w_end AT TIME ZONE 'Asia/Ho_Chi_Minh', 'yyyy-MM-dd HH:mm') AS w_end,
  c.n_veh_approx, c.n_veh_exact, c.n_msgs, c.batch_id,
  format_datetime(c.emit_ts AT TIME ZONE 'UTC', 'yyyy-MM-dd HH:mm:ss') AS emit_utc,
  CASE WHEN a.w_start IS NULL THEN 0 ELSE 1 END AS signal_alert,
  a.ratio, a.baseline
FROM iceberg.bus.stream_city_10min c
LEFT JOIN (
  SELECT w_start, max(ratio) AS ratio, max(baseline) AS baseline
  FROM iceberg.bus.stream_alerts
  WHERE run_id = 'm8c' AND alert_type LIKE 'signal%'
  GROUP BY w_start
) a ON c.w_start = a.w_start
WHERE c.run_id = 'm8c'
ORDER BY c.w_start
