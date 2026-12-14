# src/stream_pipeline.py
import argparse
import csv
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

sys.path.append(str(Path(__file__).resolve().parent.parent))
from configs.settings import CASSANDRA_KEYSPACE
from generator.generator import generate_hubs
from src.spark_utils import get_spark_session

STREAM_TRACKING_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("parcel_id", StringType(), True),
    StructField("hub_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("ingest_time", TimestampType(), True),
    StructField("status", StringType(), True),
])


def write_batch_to_cassandra(df, table_name: str):
    (
        df.write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(table=table_name, keyspace=CASSANDRA_KEYSPACE)
        .save()
    )


def main():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming Pipeline (F05)")
    parser.add_argument("--input-dir", type=str, default="data/stream_live", help="Thư mục nguồn stream")
    parser.add_argument("--checkpoint-dir", type=str, default="checkpoint/stream_f05", help="Thư mục checkpoint")
    parser.add_argument("--master", type=str, default="local[2]")
    parser.add_argument("--trigger-sec", type=int, default=5, help="Chu kỳ kích hoạt micro-batch (giây)")
    parser.add_argument("--rate-label", type=str, default="150_eps", help="Nhãn tốc độ phát để ghi log benchmark")
    parser.add_argument("--metrics-csv", type=str, default="output/stream_benchmark.csv")
    args = parser.parse_args()

    in_path = Path(args.input_dir)
    tracking_dir = in_path / "tracking"
    tracking_dir.mkdir(parents=True, exist_ok=True)
    Path(args.checkpoint_dir).mkdir(parents=True, exist_ok=True)

    spark = get_spark_session(
        app_name=f"Logistics-Stream-{args.rate_label}",
        master=args.master,
        shuffle_partitions="4",
        optimize=True,
    )

    # Nạp danh mục 100 Hub (từ file nếu có, hoặc sinh chuẩn theo seed=42) để Broadcast Join
    hubs_file = in_path / "hubs.jsonl"
    if hubs_file.exists():
        hubs_df = spark.read.json(str(hubs_file)).select("hub_id", "region", "capacity_per_hour")
    else:
        hubs_data = generate_hubs(random.Random(42), 100)
        hubs_df = spark.createDataFrame(hubs_data).select("hub_id", "region", "capacity_per_hour")

    hubs_broadcast = F.broadcast(hubs_df)

    # 1. Đọc luồng file JSONL từ thư mục tracking
    raw_stream = (
        spark.readStream.schema(STREAM_TRACKING_SCHEMA)
        .option("maxFilesPerTrigger", 2)
        .json(tracking_dir.resolve().as_uri())
    )

    allowed_statuses = ["CREATED", "PICKED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "RETURNED"]

    # 2. Làm sạch, áp dụng Watermark 10 phút và khử trùng theo event_id
    clean_stream = (
        raw_stream.filter(
            F.col("event_id").isNotNull()
            & F.col("parcel_id").isNotNull()
            & F.col("hub_id").isNotNull()
            & F.col("event_time").isNotNull()
            & F.col("status").isin(allowed_statuses)
        )
        .withWatermark("event_time", "10 minutes")
        .dropDuplicates(["event_id"])
        .join(hubs_broadcast, "hub_id", "inner")
    )

    # 3. Tính KPI luồng theo cửa sổ thời gian 5 phút & từng Hub
    windowed_kpi = (
        clean_stream.groupBy(F.window("event_time", "5 minutes"), "hub_id", "region")
        .agg(
            F.count("*").alias("total_events"),
            F.sum(F.when(F.col("status") == "FAILED", 1).otherwise(0)).alias("late_parcels_count"),
        )
        .select(
            F.to_date(F.col("window.start")).alias("window_date"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "hub_id",
            "region",
            "total_events",
            "late_parcels_count",
        )
    )

    # Query 1: Ghi tổng hợp cửa sổ 5 phút vào serving_stream_kpi (Idempotent Upsert)
    def sink_kpi_batch(batch_df, batch_id: int):
        t0 = time.perf_counter()
        row_cnt = batch_df.count()
        if row_cnt > 0:
            write_batch_to_cassandra(batch_df, "serving_stream_kpi")
        proc_ms = round((time.perf_counter() - t0) * 1000, 2)
        print(f"[STREAM KPI | Batch {batch_id}] Upserted {row_cnt} window-hub rows in {proc_ms} ms", flush=True)
    ckpt_base = Path(args.checkpoint_dir).resolve()
    q_kpi = (
        windowed_kpi.writeStream.outputMode("update")
        .foreachBatch(sink_kpi_batch)
        .option("checkpointLocation", (ckpt_base / "kpi").as_uri())
        .trigger(processingTime=f"{args.trigger_sec} seconds")
        .start()
    )

    # Query 2: Ghi dòng sự kiện sạch gần nhất vào serving_stream_events
    def sink_events_batch(batch_df, batch_id: int):
        if batch_df.limit(1).count() > 0:
            out_ev = batch_df.select(
                F.to_date("event_time").alias("event_date"),
                "event_time",
                "event_id",
                "parcel_id",
                "hub_id",
                "region",
                "status",
                "ingest_time",
            )
            write_batch_to_cassandra(out_ev, "serving_stream_events")

    q_events = (
        clean_stream.writeStream.outputMode("append")
        .foreachBatch(sink_events_batch)
        .option("checkpointLocation", (ckpt_base / "events").as_uri())
        .trigger(processingTime=f"{args.trigger_sec} seconds")
        .start()
    )

    # Theo dõi tiến độ & ghi log Benchmark Stream (throughput, latency, backlog, dropped)
    metrics_path = Path(args.metrics_csv)
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    if not metrics_path.exists():
        with metrics_path.open("w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([
                "timestamp_utc", "rate_label", "batch_id", "num_input_rows",
                "trigger_exec_ms", "input_rows_per_sec", "processed_rows_per_sec",
                "late_dropped_rows", "backlog_files"
            ])

    seen_batches = set()
    print(f"[STREAM STARTED] Đang lắng nghe dữ liệu tại '{tracking_dir}'... (Bấm Ctrl+C để dừng)", flush=True)

    try:
        while q_kpi.isActive and q_events.isActive:
            prog = q_kpi.lastProgress
            if prog and prog["batchId"] not in seen_batches and prog["numInputRows"] > 0:
                b_id = prog["batchId"]
                seen_batches.add(b_id)
                n_rows = prog["numInputRows"]
                dur_ms = prog.get("durationMs", {}).get("triggerExecution", 0)
                in_eps = round(prog.get("inputRowsPerSecond", 0.0), 2)
                proc_eps = round(prog.get("processedRowsPerSecond", 0.0), 2)
                state_ops = prog.get("stateOperators", [])
                dropped = state_ops[0].get("numRowsDroppedByWatermark", 0) if state_ops else 0
                backlog_files = len(list(tracking_dir.glob("*.jsonl")))

                with metrics_path.open("a", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerow([
                        datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        args.rate_label, b_id, n_rows, dur_ms, in_eps, proc_eps,
                        dropped, backlog_files
                    ])
            time.sleep(2)
    except KeyboardInterrupt:
        print("\n[STREAM STOPPING] Đang dừng an toàn và lưu checkpoint...")
    finally:
        err_msgs = []
        for name, q in [("q_kpi", q_kpi), ("q_events", q_events)]:
            if q.exception():
                err_msgs.append(f"[STREAM ERROR - {name}] {q.exception()}")
            if q.isActive:
                q.stop()
        spark.stop()
        for msg in err_msgs:
            print(msg, flush=True)


if __name__ == "__main__":
    main()