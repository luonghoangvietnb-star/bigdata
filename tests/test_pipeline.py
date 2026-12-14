# tests/test_pipeline.py
import json
import os
import sys
from pathlib import Path
import pytest
from pyspark.sql import SparkSession, Window, functions as F

if os.name == "nt" and Path(r"C:\hadoop\bin\winutils.exe").exists():
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

sys.path.append(str(Path(__file__).resolve().parent.parent))
from src.batch_pipeline import build_transition_valid_expr
from src.ingest_raw import HUB_SCHEMA, PARCEL_SCHEMA, TRACKING_SCHEMA


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.appName("Logistics-Unit-Tests")
        .master("local[1]")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.driver.extraJavaOptions", r"-Djava.library.path=C:\hadoop\bin")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def write_jsonl(path: Path, rows: list[dict]):
    with path.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def test_f01_to_f04_handcrafted_ground_truth(spark, tmp_path):
    """
    Kiểm thử bằng bộ dữ liệu tính tay (3 kiện hàng, 16 sự kiện thô):
    - 1 bản ghi lỗi khóa ngoại (HUB_999) -> Quarantine
    - 1 bản ghi trùng lặp (EVT_01) -> Deduplicate
    - 1 bản ghi sai chuyển trạng thái (PCL_02 nhảy từ IN_TRANSIT -> DELIVERED)
    - PCL_01 (EXPRESS 24h): Giao sau 4h -> Đúng hạn (is_late=False), dwell tại HUB_001 = 120 phút
    - PCL_03 (STANDARD 48h): Giao sau 50h -> Trễ hạn (is_late=True)
    """
    hubs_file = tmp_path / "hubs.jsonl"
    parcels_file = tmp_path / "parcels.jsonl"
    tracking_file = tmp_path / "tracking.jsonl"

    write_jsonl(hubs_file, [
        {"hub_id": "HUB_001", "region": "North", "capacity_per_hour": 200},
        {"hub_id": "HUB_002", "region": "South", "capacity_per_hour": 180},
    ])

    write_jsonl(parcels_file, [
        {"parcel_id": "PCL_01", "created_time": "2026-01-10T08:00:00Z", "promised_time": "2026-01-11T08:00:00Z", "origin_hub": "HUB_001", "dest_hub": "HUB_002", "service_type": "EXPRESS", "weight_kg": 1.5},
        {"parcel_id": "PCL_02", "created_time": "2026-01-10T08:00:00Z", "promised_time": "2026-01-11T08:00:00Z", "origin_hub": "HUB_001", "dest_hub": "HUB_002", "service_type": "EXPRESS", "weight_kg": 2.0},
        {"parcel_id": "PCL_03", "created_time": "2026-01-10T08:00:00Z", "promised_time": "2026-01-12T08:00:00Z", "origin_hub": "HUB_001", "dest_hub": "HUB_002", "service_type": "STANDARD", "weight_kg": 3.0},
    ])

    write_jsonl(tracking_file, [
        # PCL_01: Chuỗi hợp lệ + 1 bản sao EVT_01
        {"event_id": "EVT_01", "parcel_id": "PCL_01", "hub_id": "HUB_001", "event_time": "2026-01-10T08:00:00Z", "ingest_time": "2026-01-10T08:00:05Z", "status": "CREATED"},
        {"event_id": "EVT_01", "parcel_id": "PCL_01", "hub_id": "HUB_001", "event_time": "2026-01-10T08:00:00Z", "ingest_time": "2026-01-10T08:00:20Z", "status": "CREATED"},
        {"event_id": "EVT_02", "parcel_id": "PCL_01", "hub_id": "HUB_001", "event_time": "2026-01-10T08:30:00Z", "ingest_time": "2026-01-10T08:30:05Z", "status": "PICKED"},
        {"event_id": "EVT_03", "parcel_id": "PCL_01", "hub_id": "HUB_001", "event_time": "2026-01-10T09:00:00Z", "ingest_time": "2026-01-10T09:00:05Z", "status": "IN_TRANSIT"},
        {"event_id": "EVT_04", "parcel_id": "PCL_01", "hub_id": "HUB_002", "event_time": "2026-01-10T11:00:00Z", "ingest_time": "2026-01-10T11:00:05Z", "status": "OUT_FOR_DELIVERY"},
        {"event_id": "EVT_05", "parcel_id": "PCL_01", "hub_id": "HUB_002", "event_time": "2026-01-10T12:00:00Z", "ingest_time": "2026-01-10T12:00:05Z", "status": "DELIVERED"},
        # PCL_02: Sai chuyển trạng thái (IN_TRANSIT -> DELIVERED bỏ qua OUT_FOR_DELIVERY)
        {"event_id": "EVT_06", "parcel_id": "PCL_02", "hub_id": "HUB_001", "event_time": "2026-01-10T08:00:00Z", "ingest_time": "2026-01-10T08:00:05Z", "status": "CREATED"},
        {"event_id": "EVT_07", "parcel_id": "PCL_02", "hub_id": "HUB_001", "event_time": "2026-01-10T09:00:00Z", "ingest_time": "2026-01-10T09:00:05Z", "status": "PICKED"},
        {"event_id": "EVT_08", "parcel_id": "PCL_02", "hub_id": "HUB_001", "event_time": "2026-01-10T10:00:00Z", "ingest_time": "2026-01-10T10:00:05Z", "status": "IN_TRANSIT"},
        {"event_id": "EVT_09", "parcel_id": "PCL_02", "hub_id": "HUB_002", "event_time": "2026-01-10T15:00:00Z", "ingest_time": "2026-01-10T15:00:05Z", "status": "DELIVERED"},
        # PCL_03: Hợp lệ nhưng giao trễ 2 giờ so với promised_time (50h > 48h)
        {"event_id": "EVT_10", "parcel_id": "PCL_03", "hub_id": "HUB_001", "event_time": "2026-01-10T08:00:00Z", "ingest_time": "2026-01-10T08:00:05Z", "status": "CREATED"},
        {"event_id": "EVT_11", "parcel_id": "PCL_03", "hub_id": "HUB_001", "event_time": "2026-01-10T09:00:00Z", "ingest_time": "2026-01-10T09:00:05Z", "status": "PICKED"},
        {"event_id": "EVT_12", "parcel_id": "PCL_03", "hub_id": "HUB_001", "event_time": "2026-01-10T10:00:00Z", "ingest_time": "2026-01-10T10:00:05Z", "status": "IN_TRANSIT"},
        {"event_id": "EVT_13", "parcel_id": "PCL_03", "hub_id": "HUB_002", "event_time": "2026-01-12T09:00:00Z", "ingest_time": "2026-01-12T09:00:05Z", "status": "OUT_FOR_DELIVERY"},
        {"event_id": "EVT_14", "parcel_id": "PCL_03", "hub_id": "HUB_002", "event_time": "2026-01-12T10:00:00Z", "ingest_time": "2026-01-12T10:00:05Z", "status": "DELIVERED"},
        # Bản ghi lỗi khóa ngoại Hub
        {"event_id": "EVT_BAD", "parcel_id": "PCL_01", "hub_id": "HUB_999", "event_time": "2026-01-10T09:30:00Z", "ingest_time": "2026-01-10T09:30:05Z", "status": "IN_TRANSIT"},
    ])

    hubs = spark.read.schema(HUB_SCHEMA).json(hubs_file.as_uri())
    parcels = spark.read.schema(PARCEL_SCHEMA).json(parcels_file.as_uri())
    raw_events = (
        spark.read.schema(TRACKING_SCHEMA)
        .json(tracking_file.as_uri())
        .withColumn("raw_seq", F.monotonically_increasing_id())
    )

    # F01: Kiểm tra FK & khử trùng lặp
    joined = raw_events.join(parcels.select("parcel_id"), "parcel_id", "left").join(
        hubs.select(F.col("hub_id").alias("h_id")), raw_events["hub_id"] == F.col("h_id"), "left"
    )
    invalid_cnt = joined.filter(F.col("h_id").isNull()).count()
    schema_valid = joined.filter(F.col("h_id").isNotNull())

    w_dedup = Window.partitionBy("event_id").orderBy(F.col("ingest_time").asc(), F.col("raw_seq").asc())
    deduped = schema_valid.withColumn("rn", F.row_number().over(w_dedup))
    dup_cnt = deduped.filter(F.col("rn") > 1).count()
    valid_unique = deduped.filter(F.col("rn") == 1).drop("rn", "h_id")

    assert raw_events.count() == 16
    assert invalid_cnt == 1
    assert dup_cnt == 1
    assert valid_unique.count() == 14
    assert 16 == (14 + 1 + 1)

    # Kiểm tra chuyển trạng thái
    w_parcel = Window.partitionBy("parcel_id").orderBy(F.col("event_time").asc(), F.col("event_id").asc())
    ordered = valid_unique.withColumn("prev_status", F.lag("status").over(w_parcel)).withColumn(
        "is_valid_trans", build_transition_valid_expr()
    )
    assert ordered.filter(~F.col("is_valid_trans")).count() == 1

    clean = ordered.filter(F.col("is_valid_trans"))

    # F02 & F03: Trạng thái cuối & SLA trên PCL_01 và PCL_03
    w_latest = Window.partitionBy("parcel_id").orderBy(F.col("event_time").desc(), F.col("event_id").desc())
    latest = clean.withColumn("rev_rn", F.row_number().over(w_latest)).filter(F.col("rev_rn") == 1)

    status_df = (
        parcels.join(latest, "parcel_id", "inner")
        .filter(F.col("status") == "DELIVERED")
        .withColumn("is_late", F.col("event_time") > F.col("promised_time"))
        .withColumn("lead_hours", (F.unix_timestamp("event_time") - F.unix_timestamp("created_time")) / 3600.0)
    )
    rows = {r["parcel_id"]: r for r in status_df.collect()}
    assert rows["PCL_01"]["is_late"] is False
    assert rows["PCL_01"]["lead_hours"] == 4.0
    assert rows["PCL_03"]["is_late"] is True
    assert rows["PCL_03"]["lead_hours"] == 50.0

    # F04: Dwell time của PCL_01 tại HUB_001 = 120 phút
    with_next = clean.withColumn("next_time", F.lead("event_time").over(w_parcel))
    dwell_pcl1 = (
        with_next.filter((F.col("parcel_id") == "PCL_01") & (F.col("status") == "IN_TRANSIT"))
        .select(((F.unix_timestamp("next_time") - F.unix_timestamp("event_time")) / 60.0).alias("dwell"))
        .collect()[0]["dwell"]
    )
    assert dwell_pcl1 == 120.0