# Pseudocode

One file per source file. Each one explains what the code does, step by step, without Spark syntax.

| Source | Pseudocode |
|---|---|
| `notebooks/bus_spark.py` | [bus_spark.md](bus_spark.md) |
| `notebooks/00_smoke_test.ipynb` | [00_smoke_test.md](00_smoke_test.md) |
| `notebooks/01_ingest_bronze.ipynb` | [01_ingest_bronze.md](01_ingest_bronze.md) |
| `notebooks/02_silver.py` | [02_silver.md](02_silver.md) |
| `notebooks/03_trips.py` | [03_trips.md](03_trips.md) |
| `notebooks/04_headway.py` | [04_headway.md](04_headway.md) |
| `scripts/smoke_test.sh` | [smoke_test.md](smoke_test.md) |

Data flow:

```
raw JSON ──01──► gps_bronze ──02──► gps_silver ──03──► hourly_coverage (gap mask)
                                         │          └──► trips ──04──► route_checkpoints
                                         └───────────────────────04──► headways
```
