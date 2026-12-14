# generator/generator.py
import argparse
import hashlib
import json
import os
import random
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parent.parent))
from configs.settings import REGIONS, SCALES, SERVICE_SLA_HOURS


def parse_utc(ts_str: str) -> datetime:
    return datetime.fromisoformat(ts_str.replace("Z", "+00:00")).astimezone(timezone.utc)


def fmt_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_file(filepath: Path) -> str:
    h = hashlib.sha256()
    with filepath.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def generate_hubs(rng: random.Random, num_hubs: int) -> list[dict]:
    hubs = []
    # 15% số hub là điểm nghẽn có công suất xử lý thấp
    bottleneck_count = max(2, int(num_hubs * 0.15))
    for i in range(1, num_hubs + 1):
        hub_id = f"HUB_{i:03d}"
        region = REGIONS[(i - 1) % len(REGIONS)]
        if i <= bottleneck_count:
            capacity = rng.randint(40, 75)
        else:
            capacity = rng.randint(150, 320)
        hubs.append({
            "hub_id": hub_id,
            "region": region,
            "capacity_per_hour": capacity,
        })
    return hubs


def simulate_parcel_and_events(
    rng: random.Random,
    parcel_idx: int,
    event_seq_start: int,
    hubs: list[dict],
    bottleneck_ids: set[str],
    start_dt: datetime,
    end_dt: datetime,
    as_of_dt: datetime,
) -> tuple[dict, list[dict], dict]:
    """
    Sinh 1 kiện hàng và chuỗi 5-10 sự kiện tracking sạch,
    đồng thời trả về thông tin ground truth độc lập cho kiện hàng đó.
    """
    parcel_id = f"PCL_{parcel_idx:07d}"
    origin = rng.choice(hubs)
    dest = rng.choice(hubs)
    while dest["hub_id"] == origin["hub_id"]:
        dest = rng.choice(hubs)

    service_type = rng.choices(
        ["EXPRESS", "STANDARD", "ECONOMY"], weights=[0.25, 0.50, 0.25], k=1
    )[0]
    sla_hours = SERVICE_SLA_HOURS[service_type]
    weight_kg = round(rng.uniform(0.2, 25.0), 2)

    # 95% kiện tạo trước end_dt 4 ngày để hoàn tất chu trình; 5% tạo sát cuối kỳ để tạo backlog mở
    total_span_sec = int((end_dt - start_dt).total_seconds())
    if rng.random() < 0.95:
        max_offset = max(3600, total_span_sec - 4 * 86400)
        created_dt = start_dt + timedelta(seconds=rng.randint(0, max_offset))
    else:
        tail_offset = rng.randint(max(0, total_span_sec - 36 * 3600), max(0, total_span_sec - 600))
        created_dt = start_dt + timedelta(seconds=tail_offset)

    promised_dt = created_dt + timedelta(hours=sla_hours)

    parcel_rec = {
        "parcel_id": parcel_id,
        "created_time": fmt_utc(created_dt),
        "promised_time": fmt_utc(promised_dt),
        "origin_hub": origin["hub_id"],
        "dest_hub": dest["hub_id"],
        "service_type": service_type,
        "weight_kg": weight_kg,
    }

    # Xây dựng chuỗi trạng thái hợp lệ (5 đến 10 sự kiện)
    events = []
    ev_seq = event_seq_start
    curr_dt = created_dt

    def add_ev(hub_id: str, dt: datetime, status: str):
        nonlocal ev_seq
        ev_id = f"EVT_{ev_seq:09d}"
        ev_seq += 1
        ingest_dt = dt + timedelta(seconds=rng.randint(1, 25))
        events.append({
            "event_id": ev_id,
            "parcel_id": parcel_id,
            "hub_id": hub_id,
            "event_time": fmt_utc(dt),
            "ingest_time": fmt_utc(ingest_dt),
            "status": status,
        })

    # 1. CREATED
    add_ev(origin["hub_id"], curr_dt, "CREATED")

    # 2. PICKED
    curr_dt += timedelta(minutes=rng.randint(20, 120))
    if curr_dt <= as_of_dt:
        add_ev(origin["hub_id"], curr_dt, "PICKED")

    # 3. Chuỗi IN_TRANSIT qua 2 đến 5 hub (gồm hub trung chuyển + dest_hub)
    num_hops = rng.randint(2, 5)
    route_hubs = []
    for _ in range(num_hops - 1):
        # Ưu tiên đi qua hub nghẽn để tạo điểm nghẽn thực tế
        if rng.random() < 0.35:
            h = rng.choice([x for x in hubs if x["hub_id"] in bottleneck_ids])
        else:
            h = rng.choice(hubs)
        route_hubs.append(h["hub_id"])
    route_hubs.append(dest["hub_id"])

    # Quyết định trước ~8% kiện sẽ bị nghẽn trễ SLA
    force_slow = rng.random() < 0.085
    hub_dwells = []

    for h_id in route_hubs:
        if curr_dt > as_of_dt:
            break
        add_ev(h_id, curr_dt, "IN_TRANSIT")
        enter_dt = curr_dt

        is_peak = curr_dt.hour in {8, 9, 10, 18, 19, 20}
        is_bottleneck = h_id in bottleneck_ids

        if force_slow and (is_bottleneck or is_peak):
            dwell_mins = rng.randint(480, 1680)  # 8h - 28h gây trễ SLA
        elif is_bottleneck or is_peak:
            dwell_mins = rng.randint(120, 420)   # 2h - 7h
        else:
            dwell_mins = rng.randint(30, 180)    # 0.5h - 3h

        curr_dt += timedelta(minutes=dwell_mins)
        if curr_dt <= as_of_dt:
            hub_dwells.append((h_id, float(dwell_mins)))

    # 4. OUT_FOR_DELIVERY & kết thúc (DELIVERED hoặc FAILED -> RETURNED)
    if curr_dt <= as_of_dt:
        add_ev(dest["hub_id"], curr_dt, "OUT_FOR_DELIVERY")
        curr_dt += timedelta(minutes=rng.randint(30, 240))

        if curr_dt <= as_of_dt:
            outcome_roll = rng.random()
            if outcome_roll < 0.91:
                add_ev(dest["hub_id"], curr_dt, "DELIVERED")
            elif outcome_roll < 0.97:
                # Giao thất bại lần 1, giao lại thành công
                add_ev(dest["hub_id"], curr_dt, "FAILED")
                curr_dt += timedelta(hours=rng.randint(4, 18))
                if curr_dt <= as_of_dt:
                    add_ev(dest["hub_id"], curr_dt, "OUT_FOR_DELIVERY")
                    curr_dt += timedelta(minutes=rng.randint(30, 180))
                    if curr_dt <= as_of_dt:
                        add_ev(dest["hub_id"], curr_dt, "DELIVERED")
            else:
                # Giao thất bại -> Hoàn hàng
                add_ev(dest["hub_id"], curr_dt, "FAILED")
                curr_dt += timedelta(hours=rng.randint(6, 24))
                if curr_dt <= as_of_dt:
                    add_ev(dest["hub_id"], curr_dt, "RETURNED")

    last_ev = events[-1]
    last_status = last_ev["status"]
    last_time = parse_utc(last_ev["event_time"])

    is_delivered = last_status == "DELIVERED"
    is_returned_or_failed = last_status in {"RETURNED", "FAILED"}
    is_late = (
        (is_delivered and last_time > promised_dt)
        or (not is_delivered and not is_returned_or_failed and as_of_dt > promised_dt)
    )
    lead_hours = (last_time - created_dt).total_seconds() / 3600.0 if is_delivered else None

    gt_info = {
        "region": origin["region"],
        "service_type": service_type,
        "last_status": last_status,
        "is_delivered": is_delivered,
        "is_late": is_late,
        "lead_hours": lead_hours,
        "hub_dwells": hub_dwells,
    }
    return parcel_rec, events, gt_info


def write_jsonl_atomic(records: list[dict], target_path: Path, staging_dir: Path):
    target_path.parent.mkdir(parents=True, exist_ok=True)
    staging_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = staging_dir / f".tmp_{target_path.name}"
    with tmp_path.open("w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    os.replace(tmp_path, target_path)


def main():
    parser = argparse.ArgumentParser(description="Logistics Big Data Generator CLI")
    parser.add_argument("--scale", choices=["SAMPLE", "S", "M", "L"], default="S")
    parser.add_argument("--n", type=int, default=None, help="Tổng số tracking events mục tiêu")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start", type=str, default="2026-01-01T00:00:00Z")
    parser.add_argument("--end", type=str, default="2026-01-31T00:00:00Z")
    parser.add_argument("--output", type=str, default=None)
    parser.add_argument("--batch-size", type=int, default=50_000, help="Số event mỗi file chunk")
    parser.add_argument("--mode", choices=["batch", "stream"], default="batch")
    parser.add_argument("--rate", type=int, default=150, help="Tốc độ phát event/giây ở chế độ stream")
    args = parser.parse_args()

    target_events = args.n if args.n is not None else SCALES[args.scale]["events"]
    num_hubs = SCALES[args.scale]["hubs"]
    out_dir = Path(args.output) if args.output else Path(f"data/scale_{args.scale}")
    staging_dir = out_dir / "_staging"

    start_dt = parse_utc(args.start)
    end_dt = parse_utc(args.end)
    as_of_dt = end_dt

    rng = random.Random(args.seed)
    t0 = time.perf_counter()

    # 1. Sinh danh mục Hubs
    hubs = generate_hubs(rng, num_hubs)
    bottleneck_ids = {h["hub_id"] for h in hubs[: max(2, int(num_hubs * 0.15))]}
    write_jsonl_atomic(hubs, out_dir / "hubs.jsonl", staging_dir)

    # Bộ đếm thống kê & Ground Truth độc lập
    gt_stats = {
        "total_parcels": 0,
        "delivered_parcels": 0,
        "on_time_delivered_parcels": 0,
        "late_delivered_parcels": 0,
        "open_late_parcels": 0,
        "returned_or_failed_parcels": 0,
        "clean_valid_events": 0,
    }
    lead_times_sample = []
    hub_dwell_map: dict[str, list[float]] = {h["hub_id"]: [] for h in hubs}

    counts = {
        "total_emitted_events": 0,
        "valid_events": 0,
        "duplicate_events": 0,
        "late_arriving_events": 0,
        "invalid_transition_events": 0,
        "invalid_schema_events": 0,
    }

    parcel_buf = []
    event_buf = []
    parcel_idx = 1
    event_seq = 1
    parcel_part = 1
    event_part = 1
    generated_files = [out_dir / "hubs.jsonl"]

    def flush_parcels():
        nonlocal parcel_part, parcel_buf
        if not parcel_buf:
            return
        p_file = out_dir / "parcels" / f"part_{parcel_part:05d}.jsonl"
        write_jsonl_atomic(parcel_buf, p_file, staging_dir)
        generated_files.append(p_file)
        parcel_part += 1
        parcel_buf = []

    def flush_events():
        nonlocal event_part, event_buf
        if not event_buf:
            return
        prefix = "stream" if args.mode == "stream" else "part"
        e_file = out_dir / "tracking" / f"{prefix}_{event_part:05d}.jsonl"
        n_rows = len(event_buf)
        write_jsonl_atomic(event_buf, e_file, staging_dir)
        generated_files.append(e_file)
        event_part += 1
        event_buf = []
        if args.mode == "stream":
            sleep_sec = n_rows / max(1, args.rate)
            print(f"[STREAM] Published {e_file.name} ({n_rows} events) | sleep {sleep_sec:.2f}s", flush=True)
            time.sleep(sleep_sec)

    # 2. Sinh cuốn chiếu từng kiện hàng và tiêm nhiễu
    while counts["total_emitted_events"] < target_events:
        p_rec, clean_evs, gt = simulate_parcel_and_events(
            rng, parcel_idx, event_seq, hubs, bottleneck_ids, start_dt, end_dt, as_of_dt
        )
        parcel_idx += 1
        event_seq += len(clean_evs) + 2

        # Cập nhật Ground Truth từ dữ liệu sạch trước khi tiêm nhiễu
        gt_stats["total_parcels"] += 1
        gt_stats["clean_valid_events"] += len(clean_evs)
        if gt["is_delivered"]:
            gt_stats["delivered_parcels"] += 1
            if gt["is_late"]:
                gt_stats["late_delivered_parcels"] += 1
            else:
                gt_stats["on_time_delivered_parcels"] += 1
            if len(lead_times_sample) < 150_000:
                lead_times_sample.append(gt["lead_hours"])
        else:
            if gt["last_status"] in {"RETURNED", "FAILED"}:
                gt_stats["returned_or_failed_parcels"] += 1
            elif gt["is_late"]:
                gt_stats["open_late_parcels"] += 1

        for h_id, d_min in gt["hub_dwells"]:
            if len(hub_dwell_map[h_id]) < 10_000:
                hub_dwell_map[h_id].append(d_min)

        parcel_buf.append(p_rec)
        if len(parcel_buf) >= 20_000:
            flush_parcels()

        # Xử lý từng sự kiện + tiêm nhiễu có kiểm soát
        for ev in clean_evs:
            if counts["total_emitted_events"] >= target_events:
                break

            # 2% event tới muộn (ingest_time trễ 15 - 180 phút so với event_time)
            if rng.random() < 0.02:
                ev_dt = parse_utc(ev["event_time"])
                ev["ingest_time"] = fmt_utc(ev_dt + timedelta(minutes=rng.randint(15, 180)))
                counts["late_arriving_events"] += 1

            event_buf.append(ev)
            counts["valid_events"] += 1
            counts["total_emitted_events"] += 1

            # 1% bản sao (duplicate giữ nguyên event_id)
            if counts["total_emitted_events"] < target_events and rng.random() < 0.01:
                dup_ev = dict(ev)
                event_buf.append(dup_ev)
                counts["duplicate_events"] += 1
                counts["total_emitted_events"] += 1

            # 0.5% sai chuyển trạng thái (ví dụ: sau DELIVERED lại phát sinh IN_TRANSIT)
            if (
                counts["total_emitted_events"] < target_events
                and ev["status"] == "DELIVERED"
                and rng.random() < 0.05  # ~0.5% trên tổng số sự kiện
            ):
                bad_trans = {
                    "event_id": f"EVT_{event_seq:09d}",
                    "parcel_id": ev["parcel_id"],
                    "hub_id": ev["hub_id"],
                    "event_time": fmt_utc(parse_utc(ev["event_time"]) + timedelta(minutes=10)),
                    "ingest_time": fmt_utc(parse_utc(ev["event_time"]) + timedelta(minutes=11)),
                    "status": "IN_TRANSIT",
                }
                event_seq += 1
                event_buf.append(bad_trans)
                counts["valid_events"] += 1  # Schema hợp lệ nhưng sẽ bị F01 gắn cờ sai trạng thái
                counts["invalid_transition_events"] += 1
                counts["total_emitted_events"] += 1

            # 0.2% lỗi schema / khóa ngoại để kiểm thử Quarantine F01
            if counts["total_emitted_events"] < target_events and rng.random() < 0.002:
                corrupt_ev = {
                    "event_id": f"EVT_{event_seq:09d}",
                    "parcel_id": ev["parcel_id"],
                    "hub_id": "HUB_INVALID_999",
                    "event_time": ev["event_time"],
                    "ingest_time": ev["ingest_time"],
                    "status": "UNKNOWN_STATE",
                }
                event_seq += 1
                event_buf.append(corrupt_ev)
                counts["invalid_schema_events"] += 1
                counts["total_emitted_events"] += 1

            if len(event_buf) >= args.batch_size:
                flush_events()

    flush_parcels()
    flush_events()
    if staging_dir.exists():
        staging_dir.rmdir()

    elapsed = round(time.perf_counter() - t0, 2)

    # Tính toán Ground Truth tổng hợp
    delivered_n = max(1, gt_stats["delivered_parcels"])
    on_time_rate = round(gt_stats["on_time_delivered_parcels"] / delivered_n, 4)
    lead_sorted = sorted(lead_times_sample) if lead_times_sample else [0.0]
    median_lead = round(statistics.median(lead_sorted), 2)
    p95_lead = round(lead_sorted[int(0.95 * (len(lead_sorted) - 1))], 2)

    hub_p95_list = []
    for h_id, dwells in hub_dwell_map.items():
        if dwells:
            s_d = sorted(dwells)
            p95_d = round(s_d[int(0.95 * (len(s_d) - 1))], 2)
            hub_p95_list.append({"hub_id": h_id, "p95_dwell_minutes": p95_d})
    hub_p95_list.sort(key=lambda x: x["p95_dwell_minutes"], reverse=True)

    ground_truth = {
        "as_of_utc": fmt_utc(as_of_dt),
        "summary_metrics": {
            **gt_stats,
            "on_time_rate": on_time_rate,
            "median_lead_time_hours": median_lead,
            "p95_lead_time_hours": p95_lead,
        },
        "top_5_bottleneck_hubs_gt": hub_p95_list[:5],
    }

    gt_path = out_dir / "ground_truth.json"
    with gt_path.open("w", encoding="utf-8") as f:
        json.dump(ground_truth, f, indent=2, ensure_ascii=False)

    # Xuất Manifest kèm dung lượng & checksum
    total_bytes = sum(p.stat().st_size for p in generated_files if p.exists())
    manifest = {
        "generated_at_utc": fmt_utc(datetime.now(timezone.utc)),
        "seed": args.seed,
        "scale": args.scale,
        "mode": args.mode,
        "rate_eps": args.rate if args.mode == "stream" else None,
        "start_utc": args.start,
        "end_utc": args.end,
        "batch_size": args.batch_size,
        "elapsed_seconds": elapsed,
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024 * 1024), 2),
        "record_accounting": {
            "total_input_events": counts["total_emitted_events"],
            "valid_schema_events": counts["valid_events"],
            "invalid_schema_events": counts["invalid_schema_events"],
            "duplicate_events": counts["duplicate_events"],
            "check_equation_passed": (
                counts["total_emitted_events"]
                == counts["valid_events"] + counts["invalid_schema_events"] + counts["duplicate_events"]
            ),
            "late_arriving_events": counts["late_arriving_events"],
            "invalid_transition_events": counts["invalid_transition_events"],
        },
        "sample_checksums_sha256": {
            str(p.relative_to(out_dir)): sha256_file(p) for p in generated_files[:5] if p.exists()
        },
    }

    manifest_path = out_dir / "manifest.json"
    with manifest_path.open("w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)

    print(f"[DONE] Scale={args.scale} | Events={counts['total_emitted_events']:,} | "
          f"Parcels={gt_stats['total_parcels']:,} | Size={manifest['total_mb']} MB | Time={elapsed}s")


if __name__ == "__main__":
    main()