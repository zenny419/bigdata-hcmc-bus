WITH x AS (
  SELECT event_date AS d, h3_r9 AS cell,
         hour(lt) * 60 + minute(lt) / 10 * 10 AS slot_min,
         vehicle, is_stationary
  FROM (
    SELECT event_date, h3_r9, vehicle, is_stationary,
           ts AT TIME ZONE 'Asia/Ho_Chi_Minh' AS lt
    FROM iceberg.bus.gps_silver
    WHERE event_date = DATE '2025-04-30'
       OR (event_date BETWEEN DATE '2025-03-21' AND DATE '2025-04-20'
           AND event_date <> DATE '2025-04-07')
  ) t
  WHERE hour(lt) BETWEEN 6 AND 10
),
c AS (
  SELECT d, cell, slot_min,
         count(DISTINCT vehicle) AS n_veh,
         count(DISTINCT CASE WHEN NOT is_stationary THEN vehicle END) AS n_mov
  FROM x
  GROUP BY d, cell, slot_min
)
SELECT cell, slot_min,
       coalesce(max(CASE WHEN d = DATE '2025-04-30' THEN n_veh END), 0) AS n_veh,
       coalesce(max(CASE WHEN d = DATE '2025-04-30' THEN n_mov END), 0) AS n_mov,
       round(sum(CASE WHEN d <> DATE '2025-04-30' THEN n_veh ELSE 0 END) / 30.0, 2) AS base_avg_veh,
       round(sum(CASE WHEN d <> DATE '2025-04-30' THEN n_mov ELSE 0 END) / 30.0, 2) AS base_avg_mov,
       count(DISTINCT CASE WHEN d <> DATE '2025-04-30' THEN d END) AS n_base_days_seen
FROM c
GROUP BY cell, slot_min
ORDER BY slot_min, cell
