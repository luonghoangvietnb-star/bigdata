# src/batch_pipeline.py
import argparse
import csv
import json
import platform
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import Window, functions as F

sys.path.append(str(Path(__file__).resolve().parent.parent))
from configs.settings import CASSANDRA_KEYSPACE, VALID_TRANSITIONS
from src.spark_utils import get_spark_session


def read_from_cassandra(spark, table_name: str):
    return (
        spark.read.format("org.apache.spark.sql.cassandra")
        .options(table=table_name, keyspace=CASSANDRA_KEYSPACE)
        .load()
    )


def write_to_cassandra(df, table_name: str):
    (
        df.write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(table=table_name, keyspace=CASSANDRA_KEYSPACE)
        .save()
    )


def truncate_serving_tables():
    cql = (
        "TRUNCATE quarantine_events; "
        "TRUNCATE serving_parcel_status; "
        "TRUNCATE serving_sla_daily; "
        "TRUNCATE serving_hub_bottleneck;"
    )
    subprocess.run(
        ["docker", "exec", "-i", "cassandra-logistics", "cqlsh", "-k", CASSANDRA_KEYSPACE, "-e", cql],
        check=True,
    )


def build_transition_valid_expr():
    """Tạo biểu thức Spark SQL kiểm tra cặp (prev_status -> status) hợp lệ."""
    branches = []
    for prev_st, next_set in VALID_TRANSITIONS.items():
        if not next_set:
            continue
        allowed_sql = ", ".join(f"'{s}'" for s in sorted(next_set))
        if prev_st is None:
            branches.append(f"WHEN prev_status IS NULL AND status IN ({allowed_sql}) THEN TRUE")
        else:
            branches.append(f"WHEN prev_status = '{prev_st}' AND status IN ({allowed_sql}) THEN TRUE")
    case_sql = "CASE " + " ".join(branches) + " ELSE FALSE END"
    return F.expr(case_sql)


def main():
    parser = argparse.ArgumentParser(description="Batch Processing Pipeline F01-F04")
    parser.add_argument("--scale", type=str, default="S")
    parser.add_argument("--as-of", type=str, default="2026-01-31T00:00:00Z")
    parser.add_argument("--master", type=str, default="local[2]")
    parser.add_argument("--shuffle-partitions", type=str, default="4")
    parser.add_argument("--no-optimize", action="store_true", help="Tắt Broadcast Join và AQE để benchmark")
    parser.add_argument("--gt-file", type=str, default=None, help="Đường dẫn ground_truth.json để đối chiếu")
    parser.add_argument("--metrics-csv", type=str, default="output/batch_benchmark.csv")
    args = parser.parse_args()

    optimize_flag = not args.no_optimize
    as_of_ts = datetime.fromisoformat(args.as_of.replace("Z", "+00:00")).astimezone(timezone.utc)

    truncate_serving_tables()

    # 1. Khởi tạo Spark
    t0 = time.perf_counter()
    spark = get_spark_session(
        app_name=f"Logistics-Batch-{args.scale}",
        master=args.master,
        shuffle_partitions=args.shuffle_partitions,
        optimize=optimize_flag,
    )
    t_init = round(time.perf_counter() - t0, 3)

    # 2. Đọc dữ liệu từ Cassandra Raw
    t1 = time.perf_counter()
    raw_hubs = read_from_cassandra(spark, "raw_hubs")
    raw_parcels = read_from_cassandra(spark, "raw_parcels")
    raw_tracking = read_from_cassandra(spark, "raw_tracking")

    if optimize_flag:
        raw_hubs = F.broadcast(raw_hubs)

    total_raw_events = raw_tracking.count()
    t_read = round(time.perf_counter() - t1, 3)

    # 3. Xử lý nghiệp vụ F01 -> F04
    t2 = time.perf_counter()

    # --- F01: Join, kiểm tra khóa/miền giá trị, khử trùng, gắn cờ sai chuyển trạng thái ---
    parcels_lookup = raw_parcels.select(
        F.col("parcel_id").alias("p_parcel_id"),
        "created_time",
        "promised_time",
        "origin_hub",
        "dest_hub",
        "service_type",
        "weight_kg",
    )
    hubs_lookup = raw_hubs.select(
        F.col("hub_id").alias("h_hub_id"),
        F.col("region").alias("hub_region"),
        "capacity_per_hour",
    )

    joined_raw = raw_tracking.join(
        parcels_lookup, raw_tracking["parcel_id"] == parcels_lookup["p_parcel_id"], "left"
    ).join(
        hubs_lookup, raw_tracking["hub_id"] == hubs_lookup["h_hub_id"], "left"
    )

    allowed_statuses = ["CREATED", "PICKED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "FAILED", "RETURNED"]
    allowed_services = ["EXPRESS", "STANDARD", "ECONOMY"]

    error_reason_col = (
        F.when(F.col("event_id").isNull() | F.col("parcel_id").isNull() | F.col("event_time").isNull(), "NULL_REQUIRED_FIELD")
        .when(F.col("p_parcel_id").isNull(), "INVALID_PARCEL_FK")
        .when(F.col("h_hub_id").isNull(), "INVALID_HUB_FK")
        .when(~F.col("status").isin(allowed_statuses), "INVALID_STATUS_VALUE")
        .when(~F.col("service_type").isin(allowed_services), "INVALID_SERVICE_TYPE")
        .when((F.col("weight_kg") <= 0) | (F.col("promised_time") <= F.col("created_time")), "INVALID_PARCEL_DOMAIN")
        .otherwise(None)
    )

    checked_df = joined_raw.withColumn("error_reason", error_reason_col)

    invalid_df = checked_df.filter(F.col("error_reason").isNotNull())
    schema_valid_df = checked_df.filter(F.col("error_reason").isNull())

    # Khử trùng theo event_id (giữ bản ghi có ingest_time sớm nhất)
    w_dedup = Window.partitionBy("event_id").orderBy(F.col("ingest_time").asc(), F.col("raw_seq").asc())
    deduped_df = schema_valid_df.withColumn("dup_rn", F.row_number().over(w_dedup))

    valid_unique_df = deduped_df.filter(F.col("dup_rn") == 1).drop("dup_rn")
    duplicate_count = deduped_df.filter(F.col("dup_rn") > 1).count()
    invalid_count = invalid_df.count()

    # Sắp xếp event_time, tie-break event_id và kiểm tra chuyển trạng thái
    w_parcel = Window.partitionBy("parcel_id").orderBy(F.col("event_time").asc(), F.col("event_id").asc())
    ordered_events = (
        valid_unique_df.withColumn("prev_status", F.lag("status").over(w_parcel))
        .withColumn("is_valid_transition", build_transition_valid_expr())
        .withColumn("is_invalid_transition", ~F.col("is_valid_transition"))
    )

    if optimize_flag:
        ordered_events = ordered_events.cache()

    valid_unique_count = ordered_events.count()
    invalid_trans_count = ordered_events.filter(F.col("is_invalid_transition")).count()
    accounting_ok = total_raw_events == (valid_unique_count + invalid_count + duplicate_count)

    # Lọc các sự kiện đúng quy trình và <= as_of để tính trạng thái/SLA/dwell time chính xác
    clean_timeline = ordered_events.filter(
        (~F.col("is_invalid_transition")) & (F.col("event_time") <= F.lit(as_of_ts))
    )

    # Cờ đánh dấu kiện hàng có từng gặp lỗi chuyển trạng thái hay không
    parcel_invalid_flag = ordered_events.groupBy("parcel_id").agg(
        F.max(F.col("is_invalid_transition").cast("int")).cast("boolean").alias("has_invalid_transition")
    )

    # --- F02: Trạng thái cuối từng kiện tại as_of & xác định trễ SLA ---
    w_latest = Window.partitionBy("parcel_id").orderBy(F.col("event_time").desc(), F.col("event_id").desc())
    latest_events = (
        clean_timeline.withColumn("rev_rn", F.row_number().over(w_latest))
        .filter(F.col("rev_rn") == 1)
        .select(
            "parcel_id",
            F.col("status").alias("current_status"),
            F.col("event_time").alias("last_event_time"),
            F.col("hub_id").alias("last_hub_id"),
        )
    )

    origin_hub_region = raw_hubs.select(
        F.col("hub_id").alias("o_hub_id"), F.col("region").alias("region")
    )

    parcel_status_df = (
        raw_parcels.join(latest_events, "parcel_id", "inner")
        .join(parcel_invalid_flag, "parcel_id", "left")
        .join(origin_hub_region, raw_parcels["origin_hub"] == origin_hub_region["o_hub_id"], "left")
        .withColumn(
            "is_late",
            ((F.col("current_status") == "DELIVERED") & (F.col("last_event_time") > F.col("promised_time")))
            | (
                (~F.col("current_status").isin(["DELIVERED", "RETURNED", "FAILED"]))
                & (F.lit(as_of_ts) > F.col("promised_time"))
            ),
        )
        .select(
            F.coalesce(F.col("region"), F.lit("Unknown")).alias("region"),
            "is_late",
            "current_status",
            "parcel_id",
            "service_type",
            "created_time",
            "promised_time",
            "last_event_time",
            "last_hub_id",
            F.coalesce(F.col("has_invalid_transition"), F.lit(False)).alias("has_invalid_transition"),
        )
    )

    if optimize_flag:
        parcel_status_df = parcel_status_df.cache()

    # --- F03: Tỷ lệ giao đúng hạn & Median/P95 Lead Time trên kiện DELIVERED ---
    delivered_df = (
        parcel_status_df.filter(F.col("current_status") == "DELIVERED")
        .withColumn("delivery_date", F.to_date("last_event_time"))
        .withColumn("is_on_time", F.when(F.col("last_event_time") <= F.col("promised_time"), 1).otherwise(0))
        .withColumn(
            "lead_time_hours",
            (F.unix_timestamp("last_event_time") - F.unix_timestamp("created_time")) / 3600.0,
        )
    )

    sla_daily_df = (
        delivered_df.groupBy("region", "delivery_date", "service_type")
        .agg(
            F.count("*").alias("total_delivered"),
            F.sum("is_on_time").alias("on_time_count"),
            F.percentile_approx("lead_time_hours", F.array(F.lit(0.5), F.lit(0.95))).alias("pcts"),
        )
        .withColumn("on_time_rate", F.round(F.col("on_time_count") / F.col("total_delivered"), 4))
        .withColumn("median_lead_time_hours", F.round(F.col("pcts")[0], 2))
        .withColumn("p95_lead_time_hours", F.round(F.col("pcts")[1], 2))
        .drop("pcts")
    )

    # --- F04: Dwell time tại hub & thống kê điểm nghẽn ---
    events_with_next = clean_timeline.withColumn("next_event_time", F.lead("event_time").over(w_parcel))
    in_transit_df = (
        events_with_next.filter(F.col("status") == "IN_TRANSIT")
        .withColumn("is_open", F.col("next_event_time").isNull())
        .withColumn(
            "dwell_minutes",
            F.when(~F.col("is_open"), (F.unix_timestamp("next_event_time") - F.unix_timestamp("event_time")) / 60.0),
        )
    )

    hub_stats_df = (
        in_transit_df.groupBy("hub_id")
        .agg(
            F.sum(F.when(F.col("is_open"), 1).otherwise(0)).alias("open_parcels_count"),
            F.sum(F.when(~F.col("is_open"), 1).otherwise(0)).alias("completed_visits"),
            F.round(F.avg("dwell_minutes"), 2).alias("avg_dwell_minutes"),
            F.round(F.percentile_approx("dwell_minutes", 0.95), 2).alias("p95_dwell_minutes"),
        )
        .join(raw_hubs, "hub_id", "inner")
        .withColumn("as_of_date", F.to_date(F.lit(as_of_ts)))
        .select(
            "as_of_date",
            "hub_id",
            "region",
            "capacity_per_hour",
            "open_parcels_count",
            "completed_visits",
            F.coalesce(F.col("avg_dwell_minutes"), F.lit(0.0)).alias("avg_dwell_minutes"),
            F.coalesce(F.col("p95_dwell_minutes"), F.lit(0.0)).alias("p95_dwell_minutes"),
        )
    )

    t_proc = round(time.perf_counter() - t2, 3)

    # 4. Ghi dữ liệu ra Cassandra Quarantine & Serving
    t3 = time.perf_counter()

    quarantine_out = invalid_df.select(
        F.coalesce(F.to_date("ingest_time"), F.current_date()).alias("ingest_date"),
        "event_id",
        "parcel_id",
        "hub_id",
        "event_time",
        "ingest_time",
        "status",
        "error_reason",
    )
    write_to_cassandra(quarantine_out, "quarantine_events")
    write_to_cassandra(parcel_status_df, "serving_parcel_status")
    write_to_cassandra(sla_daily_df, "serving_sla_daily")
    write_to_cassandra(hub_stats_df, "serving_hub_bottleneck")

    t_write = round(time.perf_counter() - t3, 3)
    t_total = round(t_init + t_read + t_proc + t_write, 3)
    records_per_sec = round(total_raw_events / max(0.001, t_proc), 1)

    # In báo cáo kiểm chứng F01-F04
    print("\n================ BÁO CÁO BATCH PIPELINE (F01 - F04) ================")
    print(f"Tổng đầu vào Raw     : {total_raw_events:,}")
    print(f"Hợp lệ (duy nhất)    : {valid_unique_count:,} (trong đó sai chuyển trạng thái: {invalid_trans_count:,})")
    print(f"Lỗi schema/FK        : {invalid_count:,}")
    print(f"Bản sao (duplicate)  : {duplicate_count:,}")
    print(f"Kiểm tra cân bằng    : {'ĐẠT (OK)' if accounting_ok else 'LỖI'} "
          f"[{total_raw_events} == {valid_unique_count} + {invalid_count} + {duplicate_count}]")

    # Tính tổng hợp toàn cục để đối chiếu Ground Truth
    summary_p = parcel_status_df.agg(
        F.count("*").alias("total_parcels"),
        F.sum(F.when(F.col("current_status") == "DELIVERED", 1).otherwise(0)).alias("delivered"),
        F.sum(F.when((F.col("current_status") == "DELIVERED") & (~F.col("is_late")), 1).otherwise(0)).alias("on_time"),
        F.sum(F.when((F.col("current_status") == "DELIVERED") & (F.col("is_late")), 1).otherwise(0)).alias("late_deliv"),
        F.sum(F.when((~F.col("current_status").isin(["DELIVERED", "RETURNED", "FAILED"])) & (F.col("is_late")), 1).otherwise(0)).alias("open_late"),
        F.sum(F.when(F.col("current_status").isin(["RETURNED", "FAILED"]), 1).otherwise(0)).alias("ret_fail"),
    ).collect()[0]

    spark_on_time_rate = round(summary_p["on_time"] / max(1, summary_p["delivered"]), 4)
    print(f"\n[F02/F03] Kiện DELIVERED: {summary_p['delivered']:,} | Đúng hạn: {spark_on_time_rate*100:.2f}% | "
          f"Trễ (đã giao): {summary_p['late_deliv']:,} | Trễ (chưa giao): {summary_p['open_late']:,} | "
          f"RETURNED/FAILED: {summary_p['ret_fail']:,}")

    print("\n[F04] Top 5 Hub có P95 Dwell Time cao nhất:")
    hub_stats_df.orderBy(F.col("p95_dwell_minutes").desc()).show(5, truncate=False)

    if args.gt_file and Path(args.gt_file).exists():
        gt = json.loads(Path(args.gt_file).read_text(encoding="utf-8"))["summary_metrics"]
        print("[ĐỐI CHIẾU GROUND TRUTH]")
        print(f"  - Tổng kiện hàng : Spark={summary_p['total_parcels']:,} vs GT={gt['total_parcels']:,}")
        print(f"  - Kiện DELIVERED : Spark={summary_p['delivered']:,} vs GT={gt['delivered_parcels']:,}")
        print(f"  - Tỷ lệ đúng hạn : Spark={spark_on_time_rate} vs GT={gt['on_time_rate']}")
        print(f"  - RETURNED/FAILED: Spark={summary_p['ret_fail']:,} vs GT={gt['returned_or_failed_parcels']:,}")

    print(
        f"\n[HIỆU NĂNG] Master={args.master} | Shuffle={args.shuffle_partitions} | Optimize={optimize_flag}\n"
        f"  Init={t_init}s | Read={t_read}s | Process={t_proc}s | Write={t_write}s | "
        f"Total={t_total}s | Throughput={records_per_sec:,.1f} events/s"
    )
    print("===================================================================\n")

    # Ghi log CSV phục vụ Benchmark
    metrics_path = Path(args.metrics_csv)
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    file_exists = metrics_path.exists()
    with metrics_path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow([
                "timestamp_utc", "scale", "master", "shuffle_partitions", "optimize",
                "total_raw_events", "init_s", "read_s", "process_s", "write_s",
                "total_s", "process_records_per_sec", "machine_cpu"
            ])
        writer.writerow([
            datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            args.scale, args.master, args.shuffle_partitions, optimize_flag,
            total_raw_events, t_init, t_read, t_proc, t_write,
            t_total, records_per_sec, platform.processor()
        ])

    spark.stop()


if __name__ == "__main__":
    main()