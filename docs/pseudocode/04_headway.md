# 04_headway.py — headway and bus bunching per route

```
PARAMETERS  BASELINE 2025-03-21..2025-04-20 excluding 2025-04-07,
            TOP_K 40, MIN_AB_KM 2, MIN_FREQ 0.5, MAX_HEADWAY_MIN 120, BUNCH_RATIO 0.25

FUNCTION period(date)
    21/4–30/4 → "2_parade_week" ; 1/5–4/5 → "3_may_day_holiday" ; ≥ 5/5 → "4_post_holiday"
    7/4 → "0_hung_kings_day" ; otherwise → "1_baseline"

trips ← trips WHERE route_id is not null        # single-route vehicles only
base  ← trips in BASELINE, not excluded, NOT touches_gap

# 1. Two checkpoints per route
FOR each route
    freq(cell) ← share of the route's baseline trips whose cells_r9 contain the cell
    candidates ← top TOP_K cells with freq ≥ MIN_FREQ
    (A, B) ← pair of candidates at least MIN_AB_KM apart
             maximising (min(freq A, freq B), distance)
    IF no pair THEN print warning
WRITE checkpoints TO demo.bus.route_checkpoints

# 2. Passing times
pts ← moving Silver points of single-route vehicles that fall in their route's A or B cell
FOR each trip (join on vehicle, day, route, ts within [start_ts, end_ts])
    A_ts ← first time in A ; B_ts ← first time in B
    KEEP trips with both; direction ← "AB" IF A_ts < B_ts ELSE "BA"; pass_ts ← A_ts

# 3. Headways
FOR each (route, direction, day) ordered by pass_ts
    headway_min ← pass_ts − previous pass_ts
    DROP IF any hour between the two passes is a gap hour, OR headway_min > MAX_HEADWAY_MIN
    hour ← hour(pass_ts); day_type ← weekend / weekday; period ← period(event_date)

# 4. Bunching
ref ← baseline median headway per (route, direction, day_type, hour), only groups with ≥ 10 headways
is_bunched ← headway_min < BUNCH_RATIO × ref median
WRITE headways TO demo.bus.headways PARTITIONED BY event_date

# Summaries
per (event_date, day_type, period) and per (period, day_type):
    n_headway, p50_min, p90_min, pct_bunched, n_routes
WRITE out_headway_by_day.csv, out_headway_by_period.csv; PRINT checkpoints and period table
```
