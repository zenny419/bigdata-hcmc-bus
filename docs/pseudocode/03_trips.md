# 03_trips.py — hourly coverage (gap mask) and trip segmentation

```
PARAMETERS  GAP_MIN_VEHICLES 100, GAP_MIN_MSGS 40000, BREAK_S 300,
            MIN_TRIP_MIN 10, MIN_TRIP_KM 2

FUNCTION build_coverage()
    cov ← Silver GROUP BY (event_date, hour of ts): n_vehicles, n_msgs
    is_gap ← hour in 6..21 AND (n_vehicles < GAP_MIN_VEHICLES OR n_msgs < GAP_MIN_MSGS)
    WRITE cov TO demo.bus.hourly_coverage          # create or replace
    RETURN map  event_date → sorted list of gap hours

FUNCTION load_mapping()
    m ← vehicle_route_mapping.csv
    PER vehicle: n_routes ← distinct route_id
        route_id, route_no (leading zeros removed) ← only IF n_routes = 1, ELSE null

FUNCTION trips_for_day(day, gap_hours, mapping)
    moving ← Silver rows of day WHERE NOT is_stationary
    FOR each vehicle ordered by datetime
        new_trip ← 1 IF first point OR (datetime − previous datetime) > BREAK_S ELSE 0
        trip_seq ← running sum of new_trip
        d        ← 0 IF new_trip ELSE dist_m (null → 0)
    trips ← GROUP BY (vehicle, event_date, trip_seq):
              start_ts, end_ts, n_points, dist_km = Σd / 1000,
              start/end H3 r8 cell, cells_r9 = set of H3 r9 cells
    duration_min ← end_ts − start_ts in minutes
    KEEP trips WITH duration_min ≥ MIN_TRIP_MIN AND dist_km ≥ MIN_TRIP_KM
    avg_speed_kmh ← dist_km / hours
    touches_gap ← any hour from hour(start_ts) to hour(end_ts) is in gap_hours
    LEFT JOIN mapping ON vehicle (broadcast)
    IF trips table missing THEN create it PARTITIONED BY event_date
    ELSE overwrite partition of day
    RETURN { n, n_vehicles, medians of duration / distance / speed, n_touch_gap, seconds }

MAIN(--dates | --all)
    gap_map ← build_coverage()
    mapping ← load_mapping()   (cached)
    FOR each day
        TRY s ← trips_for_day(day, gap_map[day], mapping)  ON ERROR print and continue
        PRINT summary
    upsert all summaries into out_trips_log.csv (one row per event_date)
```
