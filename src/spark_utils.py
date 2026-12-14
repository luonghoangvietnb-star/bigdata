# src/spark_utils.py
import sys
from pathlib import Path
from pyspark.sql import SparkSession

sys.path.append(str(Path(__file__).resolve().parent.parent))
from configs.settings import (
    CASSANDRA_HOST,
    CASSANDRA_PORT,
    SPARK_MASTER_DEFAULT,
    SPARK_SHUFFLE_PARTITIONS,
    STORAGE_TIMEZONE,
)

CASSANDRA_CONNECTOR_PKG = "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"

import os
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
if os.name == "nt" and Path(r"C:\hadoop\bin\winutils.exe").exists():
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

def get_spark_session(
    app_name: str,
    master: str = SPARK_MASTER_DEFAULT,
    shuffle_partitions: str = SPARK_SHUFFLE_PARTITIONS,
    optimize: bool = True,
) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.jars.packages", CASSANDRA_CONNECTOR_PKG)
        .config("spark.sql.extensions", "com.datastax.spark.connector.CassandraSparkExtensions")
        .config("spark.cassandra.connection.host", CASSANDRA_HOST)
        .config("spark.cassandra.connection.port", str(CASSANDRA_PORT))
        .config("spark.sql.session.timeZone", STORAGE_TIMEZONE)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.memory", "2g")
        .config("spark.driver.extraJavaOptions", r"-Djava.library.path=C:\hadoop\bin")
    )

    if optimize:
        builder = (
            builder.config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.autoBroadcastJoinThreshold", "10485760")  # 10 MB
        )
    else:
        builder = (
            builder.config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.autoBroadcastJoinThreshold", "-1")  # Tắt Broadcast Join
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

