# src/dashboard.py
import sys
import time
from datetime import datetime
from pathlib import Path
import pandas as pd
import streamlit as st
from cassandra.cluster import Cluster

sys.path.append(str(Path(__file__).resolve().parent.parent))
from configs.settings import CASSANDRA_HOST, CASSANDRA_KEYSPACE, CASSANDRA_PORT

st.set_page_config(
    page_title="Logistics & Delivery Analytics",
    page_icon="🚚",
    layout="wide",
)


@st.cache_resource
def get_cassandra_session():
    cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
    return cluster.connect(CASSANDRA_KEYSPACE)


def query_df(cql: str) -> pd.DataFrame:
    session = get_cassandra_session()
    rows = session.execute(cql)
    return pd.DataFrame(list(rows))


def to_vn_time(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    """Chuyển đổi timestamp UTC từ Cassandra sang múi giờ hiển thị Asia/Ho_Chi_Minh."""
    if df.empty:
        return df
    out = df.copy()
    for c in cols:
        if c in out.columns:
            s = pd.to_datetime(out[c], errors="coerce", utc=True)
            out[c] = s.dt.tz_convert("Asia/Ho_Chi_Minh").dt.strftime("%Y-%m-%d %H:%M:%S")
    return out


# ================= SIDEBAR BỘ LỌC & CẤU HÌNH =================
st.sidebar.title("🎛️ Bộ lọc Điều phối")
refresh_mode = st.sidebar.selectbox(
    "Chu kỳ tự động làm mới (F05)",
    options=["Tắt tự động", "10 giây (Demo trực tiếp)", "1 phút (Mô phỏng)", "5 phút (Mô phỏng)"],
    index=0,
)
if st.sidebar.button("🔄 Làm mới dữ liệu ngay"):
    st.rerun()

# Tải dữ liệu từ tầng Serving của Cassandra
df_sla = query_df("SELECT * FROM serving_sla_daily;")
df_hub = query_df("SELECT * FROM serving_hub_bottleneck;")
df_parcels = query_df("SELECT * FROM serving_parcel_status LIMIT 20000;")
df_quarantine = query_df("SELECT COUNT(*) AS cnt FROM quarantine_events;")
df_stream_kpi = query_df("SELECT * FROM serving_stream_kpi LIMIT 500;")
df_stream_ev = query_df("SELECT * FROM serving_stream_events LIMIT 50;")

regions = ["Tất cả"] + sorted(df_sla["region"].dropna().unique().tolist()) if not df_sla.empty else ["Tất cả"]
services = ["Tất cả"] + sorted(df_sla["service_type"].dropna().unique().tolist()) if not df_sla.empty else ["Tất cả"]

sel_region = st.sidebar.selectbox("Khu vực (Region)", regions)
sel_service = st.sidebar.selectbox("Loại dịch vụ (Service Type)", services)

# Áp dụng bộ lọc
if not df_sla.empty:
    if sel_region != "Tất cả":
        df_sla = df_sla[df_sla["region"] == sel_region]
    if sel_service != "Tất cả":
        df_sla = df_sla[df_sla["service_type"] == sel_service]

if not df_hub.empty and sel_region != "Tất cả":
    df_hub = df_hub[df_hub["region"] == sel_region]

if not df_parcels.empty:
    if sel_region != "Tất cả":
        df_parcels = df_parcels[df_parcels["region"] == sel_region]
    if sel_service != "Tất cả":
        df_parcels = df_parcels[df_parcels["service_type"] == sel_service]

# ================= HEADER & KPI TỔNG QUAN =================
now_vn = pd.Timestamp.now(tz="Asia/Ho_Chi_Minh").strftime("%Y-%m-%d %H:%M:%S")
st.title("🚚 Hệ thống Giám sát Vận chuyển & Giao hàng (SLA & Điểm nghẽn Hub)")
st.caption(f"Kho lưu trữ: Apache Cassandra (`{CASSANDRA_KEYSPACE}`) | Múi giờ hiển thị: **Asia/Ho_Chi_Minh** | Cập nhật lúc: **{now_vn}**")

total_deliv = int(df_sla["total_delivered"].sum()) if not df_sla.empty else 0
total_ontime = int(df_sla["on_time_count"].sum()) if not df_sla.empty else 0
sla_rate = (total_ontime / total_deliv * 100) if total_deliv > 0 else 0.0
open_backlog = int(df_hub["open_parcels_count"].sum()) if not df_hub.empty else 0
late_parcels_cnt = int(df_parcels[df_parcels["is_late"] == True].shape[0]) if not df_parcels.empty else 0
quarantine_cnt = int(df_quarantine["cnt"].iloc[0]) if not df_quarantine.empty else 0

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Tỷ lệ giao đúng hạn (SLA)", f"{sla_rate:.2f}%", delta="Mục tiêu ≥ 92%")
c2.metric("Tổng kiện đã giao (DELIVERED)", f"{total_deliv:,}")
c3.metric("Tồn kho tại Hub (Backlog)", f"{open_backlog:,}")
c4.metric("Kiện trễ SLA (Mẫu truy vấn)", f"{late_parcels_cnt:,}")
c5.metric("Bản ghi lỗi cách ly (Quarantine)", f"{quarantine_cnt:,}")

st.divider()

# ================= PHẦN 1: PHÂN TÍCH SLA & LEAD TIME (F03) =================
st.subheader("📊 1. Phân tích Tỷ lệ Đúng hạn SLA & Lead Time (F03)")
col_left, col_right = st.columns(2)

with col_left:
    st.markdown("**Tỷ lệ giao đúng hạn (%) theo Khu vực & Dịch vụ**")
    if not df_sla.empty:
        grp_sla = (
            df_sla.groupby(["region", "service_type"], as_index=False)
            .agg(delivered=("total_delivered", "sum"), on_time=("on_time_count", "sum"))
        )
        grp_sla["on_time_pct"] = (grp_sla["on_time"] / grp_sla["delivered"] * 100).round(2)
        pivot_sla = grp_sla.pivot(index="region", columns="service_type", values="on_time_pct")
        st.bar_chart(pivot_sla)
    else:
        st.info("Chưa có dữ liệu trong bảng serving_sla_daily.")

with col_right:
    st.markdown("**Median & P95 Lead Time (Giờ) theo Ngày giao hàng**")
    if not df_sla.empty:
        df_sla["delivery_date_str"] = df_sla["delivery_date"].astype(str)
        daily_lt = (
            df_sla.groupby("delivery_date_str", as_index=False)
            .agg(
                Median_Hours=("median_lead_time_hours", "mean"),
                P95_Hours=("p95_lead_time_hours", "mean"),
            )
            .sort_values("delivery_date_str")
            .set_index("delivery_date_str")
        )
        st.line_chart(daily_lt)

# ================= PHẦN 2: ĐIỂM NGHẼN TẠI HUB (F04) =================
st.subheader("🏭 2. Phân tích Điểm nghẽn & Tồn kho tại Hub (F04)")
if not df_hub.empty:
    top_hubs = df_hub.sort_values("p95_dwell_minutes", ascending=False).head(15)
    h_col1, h_col2 = st.columns([1.1, 1.2])
    with h_col1:
        st.markdown("**Top 15 Hub có thời gian lưu kho P95 cao nhất (Phút)**")
        st.bar_chart(top_hubs.set_index("hub_id")["p95_dwell_minutes"])
    with h_col2:
        st.markdown("**Chi tiết năng lực & tồn kho các Hub trọng điểm**")
        st.dataframe(
            top_hubs[["hub_id", "region", "capacity_per_hour", "open_parcels_count", "completed_visits", "avg_dwell_minutes", "p95_dwell_minutes"]],
            use_container_width=True,
            hide_index=True,
        )
else:
    st.info("Chưa có dữ liệu trong bảng serving_hub_bottleneck.")

# ================= PHẦN 3: DANH SÁCH KIỆN TRỄ & NGOẠI LỆ (F02 / F05) =================
st.subheader("⚠️ 3. Danh sách Kiện hàng Trễ SLA & Ngoại lệ RETURNED / FAILED")
if not df_parcels.empty:
    tab_late, tab_exc = st.tabs(["🚨 Kiện hàng trễ hạn (is_late = True)", "↩️ Kiện hoàn / Giao thất bại (RETURNED / FAILED)"])
    with tab_late:
        late_df = df_parcels[df_parcels["is_late"] == True].head(100)
        late_df = to_vn_time(late_df, ["created_time", "promised_time", "last_event_time"])
        st.dataframe(late_df, use_container_width=True, hide_index=True)
    with tab_exc:
        exc_df = df_parcels[df_parcels["current_status"].isin(["RETURNED", "FAILED"])].head(100)
        exc_df = to_vn_time(exc_df, ["created_time", "promised_time", "last_event_time"])
        st.dataframe(exc_df, use_container_width=True, hide_index=True)

# ================= PHẦN 4: GIÁM SÁT LUỒNG THỜI GIAN THỰC (F05 STREAM) =================
st.subheader("⚡ 4. Giám sát Luồng Sự kiện Thời gian thực (Spark Structured Streaming)")
s_col1, s_col2 = st.columns(2)
with s_col1:
    st.markdown("**KPI cửa sổ 5 phút gần nhất theo Hub**")
    if not df_stream_kpi.empty:
        disp_kpi = to_vn_time(df_stream_kpi.head(20), ["window_start", "window_end"])
        st.dataframe(disp_kpi[["window_start", "window_end", "hub_id", "region", "total_events", "late_parcels_count"]], use_container_width=True, hide_index=True)
    else:
        st.info("Chưa có dữ liệu Stream KPI. Hãy chạy stream_pipeline.py và generator --mode stream.")

with s_col2:
    st.markdown("**Dòng trạng thái sự kiện mới nhất (Live Feed)**")
    if not df_stream_ev.empty:
        disp_ev = to_vn_time(df_stream_ev.head(20), ["event_time", "ingest_time"])
        st.dataframe(disp_ev[["event_time", "event_id", "parcel_id", "hub_id", "status", "ingest_time"]], use_container_width=True, hide_index=True)
    else:
        st.info("Chưa có sự kiện trực tiếp mới.")

# Cơ chế tự động làm mới theo cấu hình
sleep_map = {
    "10 giây (Demo trực tiếp)": 10,
    "1 phút (Mô phỏng)": 60,
    "5 phút (Mô phỏng)": 300,
}
if refresh_mode in sleep_map:
    time.sleep(sleep_map[refresh_mode])
    st.rerun()