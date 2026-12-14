# Hệ thống Phân tích Dữ liệu Lớn Vận chuyển & Giao hàng (Big Data Logistics)

Hệ thống mô phỏng, lưu trữ, xử lý theo lô (Batch) và xử lý luồng thời gian thực (Structured Streaming) phục vụ bài toán giám sát **SLA giao hàng**, **phát hiện điểm nghẽn tại Hub** và **cảnh báo ngoại lệ vận hành**.

---

## 1. Kiến trúc tổng thể

```text
[Generator CLI (Python)]
   ├── Batch mode  ──> JSONL (hubs, parcels, tracking) ──> [Cassandra Raw Layer]
   │                                                          │
   │                                            [PySpark Batch (F01 - F04)]
   │                                              ├── Quarantine (Bản ghi lỗi)
   │                                              └── Serving (SLA, Hub, Status)
   │                                                          │
   └── Stream mode ──> JSONL Micro-batches ──> [Spark Structured Streaming (F05)]
                                                  (Watermark 10m + Deduplicate)
                                                              │
                                                  [Cassandra Serving Layer]
                                                              │
                                                  [Streamlit Web Dashboard]
```

---

## 2. Cấu trúc thư mục dự án

```text
BigData_Logistics/
├── configs/
│   └── settings.py           # Cấu hình Cassandra, Spark, SLA (24h/48h/72h) và luật chuyển trạng thái
├── docker/
│   └── init_cassandra.cql    # Script khởi tạo Keyspace và các bảng Raw / Quarantine / Serving
├── generator/
│   └── generator.py          # Bộ sinh dữ liệu đa quy mô (SAMPLE/S/M/L) & xuất Ground Truth
├── src/
│   ├── spark_utils.py        # Quản lý SparkSession, Cassandra Connector & tối ưu AQE/Broadcast
│   ├── ingest_raw.py         # Nạp dữ liệu JSONL vào tầng Raw của Cassandra
│   ├── batch_pipeline.py     # Pipeline xử lý F01 - F04 & đối chiếu Ground Truth
│   ├── stream_pipeline.py    # Pipeline Structured Streaming F05 (Watermark + Checkpoint)
│   └── dashboard.py          # Giao diện trực quan Streamlit (múi giờ Asia/Ho_Chi_Minh)
├── tests/
│   └── test_pipeline.py      # Kiểm thử tự động (pytest) trên bộ dữ liệu tính tay
├── data/
│   └── sample_5k/            # Bộ dữ liệu mẫu 5.000 events kèm manifest.json & ground_truth.json
├── output/                   # Log benchmark hiệu năng (batch_benchmark.csv, stream_benchmark.csv)
├── .gitignore
├── README.md
└── requirements.txt
```

---

## 3. Yêu cầu môi trường & Cài đặt

- **Hệ điều hành:** Windows 10/11 (cấu hình `HADOOP_HOME=C:\hadoop` chứa `winutils.exe` và `hadoop.dll` trong `C:\hadoop\bin`).
- **Công cụ:** Python 3.12, Java 17 (Eclipse Temurin JDK 17), Docker Desktop.

### Cài đặt thư viện & Khởi tạo Apache Cassandra
```powershell
# 1. Kích hoạt môi trường ảo và cài đặt gói phụ thuộc (bao gồm pyasyncore cho Python 3.12)
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Khởi chạy container Cassandra 4.1 và nạp schema
docker run -d --name cassandra-logistics -p 9042:9042 cassandra:4.1
docker cp docker/init_cassandra.cql cassandra-logistics:/init_cassandra.cql
docker exec -i cassandra-logistics cqlsh -f /init_cassandra.cql
```

---

## 4. Hướng dẫn vận hành các chức năng

### A. Sinh dữ liệu & Xuất Ground Truth
```powershell
# Sinh bộ dữ liệu mẫu 5.000 events
python generator/generator.py --scale SAMPLE --seed 42 --output data/sample_5k --batch-size 2500

# Sinh bộ dữ liệu quy mô S (500.000 tracking events)
python generator/generator.py --scale S --seed 42 --output data/scale_S --batch-size 50000
```

### B. Nạp tầng Raw & Chạy Batch Pipeline (`F01` – `F04`)
```powershell
# Nạp dữ liệu vào Cassandra Raw
python src/ingest_raw.py --input-dir data/scale_S --master local[2] --truncate

# Chạy xử lý F01-F04, lưu bảng Serving và đối chiếu Ground Truth
python src/batch_pipeline.py --scale S --master local[2] --shuffle-partitions 4 --gt-file data/scale_S/ground_truth.json
```

### C. Chạy Spark Structured Streaming (`F05`)
Mở 2 cửa sổ Terminal song song tại thư mục gốc dự án:
```powershell
# Terminal 1: Khởi động bộ lắng nghe luồng (Watermark 10 phút & Checkpoint)
python src/stream_pipeline.py --input-dir data/stream_live --checkpoint-dir checkpoint/stream_f05 --rate-label 150_eps

# Terminal 2: Bơm dữ liệu luồng với tốc độ 150 event/giây
python generator/generator.py --n 5000 --seed 99 --mode stream --rate 150 --batch-size 1000 --output data/stream_live
```

### D. Khởi chạy Dashboard trực quan (Streamlit)
```powershell
streamlit run src/dashboard.py
```
Truy cập địa chỉ `http://localhost:8501` trên trình duyệt. Toàn bộ thời gian lưu trữ chuẩn `UTC` được tự động quy đổi sang `Asia/Ho_Chi_Minh`.

### E. Chạy kiểm thử tự động (Unit Tests)
```powershell
pytest -v
```