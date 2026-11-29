# bus_spark.py — shared SparkSession factory

```
CONSTANTS
    MASTER_URL ← "spark://spark-iceberg:7077"
    RAW_DIR    ← "/home/iceberg/bus-data/raw"

FUNCTION get_spark(app_name, cluster, cores_max, executor_memory, shuffle_partitions)
    builder ← new SparkSession builder named app_name
    IF cluster THEN
        builder.master ← MASTER_URL
        builder.executor_memory ← executor_memory
        IF cores_max given THEN builder.cores_max ← cores_max
    ELSE
        builder.master ← "local[*]"            # all cores of the container
    IF shuffle_partitions given THEN builder.shuffle_partitions ← shuffle_partitions
    RETURN builder.getOrCreate()               # reuses an existing session if there is one
```

Caveat: `getOrCreate` returns the session that already exists, so `master` and driver memory
only apply to a fresh session.
