# 02_silver.py — Bronze → Silver (cleaning, motion, stationary flag, H3)

```
PARAMETERS
    bounding box   lon 106.30–107.10, lat 10.30–11.20
    MAX_KMH        120
    STAT_WINDOW_S  600 s,  STAT_RADIUS_M 100 m

FUNCTION haversine_m(lat1, lon1, lat2, lon2)      # great-circle distance in metres
FUNCTION add_motion(df)
    FOR each vehicle, ordered by datetime
        dt_s           ← datetime − previous datetime
        dist_m         ← haversine(previous point, this point)
        calc_speed_kmh ← dist_m / dt_s × 3.6   IF dt_s > 0 ELSE null

FUNCTION process_day(day)
    raw ← Bronze rows WHERE event_date = day, with x→lon, y→lat     (cached)
    IF raw empty THEN RETURN nothing
    d1 ← raw WHERE vehicle, datetime, lon, lat all present            # R1
    d2 ← d1  WHERE lon, lat inside bounding box                        # R2
    d3 ← d2  keeping 1 row per (vehicle, datetime),
             preferring a row with non-null speed                      # R3
    d4 ← add_motion(d3) WHERE calc_speed_kmh is null OR ≤ MAX_KMH      # R4
    d4 ← add_motion(d4)                                                # recompute after removing jumps

    FOR each row, window = same vehicle, last STAT_WINDOW_S seconds
        diag ← diagonal of the bounding box of points in the window
        span ← datetime − earliest datetime in the window
        is_stationary ← diag < STAT_RADIUS_M AND span ≥ 0.8 × STAT_WINDOW_S
    h3_r8, h3_r9 ← H3 cell of (lat, lon) at resolution 8 and 9   (vectorised pandas UDF)

    out ← selected columns, 4 partitions by vehicle, sorted by (vehicle, datetime)
    IF Silver missing THEN create Silver PARTITIONED BY event_date FROM out
    ELSE overwrite only partition event_date = day WITH out           # idempotent

    stats ← count, sum(is_stationary), distinct vehicles of the new partition
    RETURN { n_in, r1..r4 dropped counts, n_out, pct_kept, n_stationary, n_vehicles, seconds }

FUNCTION upsert_log(row)
    rows ← existing out_silver_log.csv rows except the one for row.event_date
    WRITE rows + row, sorted by event_date

MAIN(--dates d1,d2 | --all, [--skip-done])
    days ← given dates, or every event_date in Bronze
    IF --skip-done THEN remove days already in Silver
    FOR each day
        TRY row ← process_day(day)  ON ERROR print and continue
        IF row THEN upsert_log(row); PRINT progress
```
