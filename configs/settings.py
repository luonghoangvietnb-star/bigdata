# configs/settings.py
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

# Cấu hình Cassandra
CASSANDRA_HOST = "127.0.0.1"
CASSANDRA_PORT = 9042
CASSANDRA_KEYSPACE = "logistics_ks"

# Cấu hình Spark
SPARK_MASTER_DEFAULT = "local[2]"
SPARK_SHUFFLE_PARTITIONS = "4"
STORAGE_TIMEZONE = "UTC"
DISPLAY_TIMEZONE = "Asia/Ho_Chi_Minh"

# Cấu hình quy mô dữ liệu (S = 10%, M = 50%, L = 100% của 5.000.000 tracking events)
SCALES = {
    "SAMPLE": {"events": 5_000, "hubs": 20},
    "S": {"events": 500_000, "hubs": 100},
    "M": {"events": 2_500_000, "hubs": 100},
    "L": {"events": 5_000_000, "hubs": 100},
}

# Quy định SLA theo loại dịch vụ (giờ)
SERVICE_SLA_HOURS = {
    "EXPRESS": 24,
    "STANDARD": 48,
    "ECONOMY": 72,
}

# Danh sách vùng địa lý
REGIONS = ["North", "North-Central", "Central", "South-Central", "South"]

# Bảng chuyển trạng thái hợp lệ (prev_status -> set of allowed next_status)
VALID_TRANSITIONS = {
    None: {"CREATED"},
    "CREATED": {"PICKED"},
    "PICKED": {"IN_TRANSIT"},
    "IN_TRANSIT": {"IN_TRANSIT", "OUT_FOR_DELIVERY"},
    "OUT_FOR_DELIVERY": {"DELIVERED", "FAILED"},
    "FAILED": {"OUT_FOR_DELIVERY", "RETURNED"},
    "DELIVERED": set(),
    "RETURNED": set(),
}

TERMINAL_STATUSES = {"DELIVERED", "RETURNED"}