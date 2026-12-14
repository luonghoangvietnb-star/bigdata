# src/ingest_raw.py
import argparse
import subprocess
import sys
import time
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

sys.path.append(str(Path(__file__).resolve().parent.parent))
from configs.settings import CASSANDRA_KEYSPACE
from src.spark_utils import get_spark_session

HUB_SCHEMA = StructType([
    StructField("hub_id", StringType(), True),
    StructField("region", StringType(), True),
    StructField("capacity_per_hour", IntegerType(), True),
])

PARCEL_SCHEMA = StructType([
    StructField("parcel_id", StringType(), True),
    StructField("created_time", TimestampType(), True),
    StructField("promised_time", TimestampType(), True),
    StructField("origin_hub", StringType(), True),
    StructField("dest_hub", StringType(), True),
    StructField("service_type", StringType(), True),
    StructField("weight_kg", DoubleType(), True),
])

TRACKING_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("parcel_id", StringType(), True),
    StructField("hub_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("ingest_time", TimestampType(), True),
    StructField("status", StringType(), True),
])


def truncate_raw_tables():
    cql = (
        "TRUNCATE raw_hubs; "
        "TRUNCATE raw_parcels; "
        "TRUNCATE raw_tracking; "
        "TRUNCATE quarantine_events;"
    )
    subprocess.run(
        ["docker", "exec", "-i", "cassandra-logistics", "cqlsh", "-k", CASSANDRA_KEYSPACE, "-e", cql],
        check=True,
    )


def write_to_cassandra(df, table_name: str):
    (
        df.write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(table=table_name, keyspace=CASSANDRA_KEYSPACE)
        .save()
    )


def main():
    parser = argparse.ArgumentParser(description="Ingest JSONL raw files into Cassandra")
    parser.add_argument("--input-dir", type=str, required=True, help="Thư mục dữ liệu (vd: data/scale_S)")
    parser.add_argument("--master", type=str, default="local[2]")
    parser.add_argument("--truncate", action="store_true", help="Xóa dữ liệu Raw cũ trước khi nạp")
    args = parser.parse_args()

    in_dir = Path(args.input_dir)
    if not in_dir.exists():
        raise FileNotFoundError(f"Không tìm thấy thư mục: {in_dir}")

    if args.truncate:
        print("[INFO] Truncating existing Cassandra raw tables...")
        truncate_raw_tables()

    t_init_start = time.perf_counter()
    spark = get_spark_session("Logistics-Ingest-Raw", master=args.master)
    t_init = round(time.perf_counter() - t_init_start, 2)

    t_proc_start = time.perf_counter()

    # 1. Nạp raw_hubs
    hubs_df = spark.read.schema(HUB_SCHEMA).json(str(in_dir / "hubs.jsonl"))
    hub_count = hubs_df.count()
    write_to_cassandra(hubs_df, "raw_hubs")

    # 2. Nạp raw_parcels
    parcels_df = (
        spark.read.schema(PARCEL_SCHEMA)
        .json(str(in_dir / "parcels" / "*.jsonl"))
        .withColumn("created_date", F.to_date("created_time"))
    )
    parcel_count = parcels_df.count()
    write_to_cassandra(parcels_df, "raw_parcels")

    # 3. Nạp raw_tracking (gắn thêm raw_seq để bảo toàn bản sao ở tầng Raw)
    tracking_raw_df = spark.read.schema(TRACKING_SCHEMA).json(str(in_dir / "tracking" / "*.jsonl"))
    tracking_df = (
        tracking_raw_df.withColumn("event_date", F.to_date("event_time"))
        .withColumn("raw_seq", F.monotonically_increasing_id())
    )

    # Tách riêng các bản ghi thiếu khóa chính bắt buộc của Cassandra (nếu có) sang quarantine
    pk_valid_cond = (
        F.col("event_date").isNotNull()
        & F.col("hub_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("event_id").isNotNull()
    )
    valid_pk_df = tracking_df.filter(pk_valid_cond)
    null_pk_df = tracking_df.filter(~pk_valid_cond)

    if null_pk_df.limit(1).count() > 0:
        q_df = (
            null_pk_df.withColumn("ingest_date", F.coalesce(F.to_date("ingest_time"), F.current_date()))
            .withColumn("event_id", F.coalesce(F.col("event_id"), F.concat(F.lit("NULL_ID_"), F.col("raw_seq"))))
            .withColumn("error_reason", F.lit("NULL_CASSANDRA_PRIMARY_KEY"))
            .drop("event_date", "raw_seq")
        )
        write_to_cassandra(q_df, "quarantine_events")

    tracking_count = valid_pk_df.count()
    write_to_cassandra(valid_pk_df, "raw_tracking")

    t_proc = round(time.perf_counter() - t_proc_start, 2)
    spark.stop()

    print(
        f"[INGEST DONE] Init={t_init}s | Load&Write={t_proc}s | "
        f"Hubs={hub_count:,} | Parcels={parcel_count:,} | Tracking={tracking_count:,}"
    )


if __name__ == "__main__":
    main()