from pyspark.sql import SparkSession

MASTER_URL = "spark://spark-iceberg:7077"
RAW_DIR = "/home/iceberg/bus-data/raw"


def get_spark(app_name="bus", cluster=False, cores_max=None, executor_memory="1800m",
              shuffle_partitions=None):
    b = SparkSession.builder.appName(app_name)
    if cluster:
        b = b.master(MASTER_URL).config("spark.executor.memory", executor_memory)
        if cores_max:
            b = b.config("spark.cores.max", str(cores_max))
    else:
        b = b.master("local[*]")
    if shuffle_partitions:
        b = b.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    return b.getOrCreate()
