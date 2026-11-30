"""Silver -> Gold marts bằng dbt. Chỉ đọc Silver ĐÃ CÔNG BỐ, kiểm tra nhất quán trước khi ghi.

  python -m lakehouse gold --dates 2026-11-19
  python -m lakehouse gold --start 2026-11-19T00:00:00Z --end 2026-11-19T03:00:00Z

Luồng cho mỗi ngày (giờ VN):
  1. Lấy snapshot công bố gần nhất của fact/reply Silver (ops.partition_status). Không measurement nào có bản công bố
     -> không ghi đè mart, đánh dấu blocked_upstream.
  2. dbt build tag:gold_build: cohort (chỉ probe set thực sự được ingest giờ đó, Silver đọc `FOR VERSION AS OF`),
     7 mart nháp, kiểm tra nhất quán giữa các mart + khóa/quan hệ.
  3. Lỗi critical -> không ghi, blocked. Không lỗi -> dbt run tag:gold_publish (xóa ngày rồi chèn, kể cả kết quả rỗng),
     cập nhật ops.partition_status.
  4. dbt run tag:gold_anomaly: network_anomaly_hourly của ngày, đọc quality_hourly_country/asn vừa công bố và N ngày
     trước làm mức nền (robust z-score).
  5. Đẩy metric độ tươi/độ phủ và bất thường của giờ gần nhất lên Pushgateway.
Mã thoát 2 nếu có ngày bị chặn. Định nghĩa metric: docs/metric-dictionary.md.
"""

from __future__ import annotations

import csv
from collections import Counter
from datetime import date

from lakehouse.common import DBT_DIR, SQL_DIR, add_day_args, iso_z, log_event, new_run_id, selected_days, utc_now, validate_day_args
from lakehouse.dbt_runner import dbt
from lakehouse.dq import CRITICAL, DqRecorder, failed_names, from_dbt, has_critical_failure, has_warning
from lakehouse.publication import (
    PUBLISHED,
    PartitionStatus,
    partition_statuses,
    published_snapshot,
    push_partition_days,
    readable_measurements,
    set_partition_status,
)
from lakehouse.trino_db import Trino, work_schema

SILVER_FACT = "nessie.silver.fact_ping_result"
SILVER_REPLY = "nessie.silver.fact_ping_reply"
MARTS = [
    "quality_hourly_target",
    "quality_hourly_country",
    "quality_hourly_asn",
    "quality_hourly_probe",
    "rtt_histogram_hourly",
    "ipv4_ipv6_paired_hourly",
    "coverage_hourly",
]
# Mart suy diễn từ quality_hourly_country/asn đã công bố (không thuộc MARTS: không bản nháp, không partition_status).
ANOMALY_TABLE = "gold.network_anomaly_hourly"


def ensure_probe_set_seed(db: Trino) -> None:
    """Nạp seed probe_set_member và asn_info khi bảng chưa có hoặc khác file CSV, tránh nạp lại ở mỗi lần chạy theo
    giờ. So toàn bộ nội dung (multiset): đổi một probe mà tổng số dòng giữ nguyên vẫn bị phát hiện (~400 dòng)."""
    with (DBT_DIR / "seeds" / "probe_set_member.csv").open(encoding="utf-8") as f:
        expected = Counter((r["probe_set_version"], int(r["af"]), int(r["probe_id"])) for r in csv.DictReader(f))
    current = (
        Counter(tuple(r) for r in db.query("SELECT probe_set_version, af, probe_id FROM ops.probe_set_member"))
        if db.table_exists("ops.probe_set_member")
        else Counter()
    )
    if current != expected:
        run = dbt("seed", "probe_set_member", {})
        if not run.success:
            raise RuntimeError("dbt seed probe_set_member thất bại")
    # Tên nhà mạng theo ASN (~200 dòng, có thể sửa tay): nạp lại khi nội dung bảng khác file CSV. `dbt seed` nạp ô trống
    # thành NULL nên mọi ô trống đổi sang None trước khi so, nếu không bảng không bao giờ "khớp" và seed bị nạp lại mỗi giờ.
    # ASN trùng bị chặn ngay ở file, ở MỌI lần chạy: test dbt chỉ chạy khi nạp seed, mà bảng đã nạp bản trùng thì lần sau
    # "khớp" file và bước nạp (cùng test) bị bỏ qua. So theo multiset (Counter) để bảng có dòng trùng cũng bị nạp lại.
    with (DBT_DIR / "seeds" / "asn_info.csv").open(encoding="utf-8") as f:
        rows = [(int(r["asn"]), *(r[c] or None for c in ("as_holder", "isp_name", "isp_type"))) for r in csv.DictReader(f)]
    dup = sorted(a for a, n in Counter(r[0] for r in rows).items() if n > 1)
    if dup:
        raise RuntimeError(f"asn_info.csv có ASN trùng: {dup}; sửa file rồi chạy lại")
    wanted = Counter(rows)
    loaded = (
        Counter(tuple(r) for r in db.query("SELECT asn, as_holder, isp_name, isp_type FROM ops.asn_info"))
        if db.table_exists("ops.asn_info")
        else Counter()
    )
    if loaded != wanted:
        # build = seed + test (asn duy nhất, không NULL): ASN trùng sẽ nhân đôi fact khi join trong gold_cohort.
        run = dbt("build", "asn_info", {})
        if not run.success:
            raise RuntimeError(
                f"dbt build asn_info thất bại (seed hoặc test): {[n.name for n in run.nodes if n.status in ('error', 'fail')]}"
            )


def mart_counts(db: Trino, ws: str, mart: str) -> dict[int, int]:
    """measurement_id -> số dòng của mart nháp; một cặp IPv4/IPv6 tính cho cả hai measurement của cặp."""
    source = f"{ws}.{mart}_candidate"
    if mart == "ipv4_ipv6_paired_hourly":
        source += " CROSS JOIN UNNEST(ARRAY[measurement_id_v4, measurement_id_v6]) AS t(measurement_id)"
    return dict(db.query(f"SELECT measurement_id, count(*) FROM {source} GROUP BY 1"))


def mark_marts_blocked(db: Trino, day: date, measurement_ids: list[int], status: str, reason: str, run_id: str, dq_run_id: str):
    """Đánh dấu mọi mart của ngày `day` là bị chặn; snapshot Gold đã công bố trước đó được giữ nguyên."""
    now = utc_now()
    rows = [
        PartitionStatus("gold", f"nessie.gold.{k}", day, m, status, None, run_id, dq_run_id, None, reason, now)
        for k in MARTS
        for m in measurement_ids
    ]
    set_partition_status(db, rows)


def build_day(db: Trino, ws: str, day: date, run_id: str, dq: DqRecorder) -> str:
    silver_status = partition_statuses(db, SILVER_FACT, day)
    readable = readable_measurements(db, SILVER_FACT, day)
    log_event("gold", "day_start", ictrl_dt=str(day), silver_status=silver_status, readable=readable)
    if not readable:
        # Không measurement nào có bản Silver công bố: KHÔNG ghi đè mart (bản Gold cũ, nếu có, giữ nguyên).
        reason = "no published silver snapshot"
        mark_marts_blocked(db, day, sorted(silver_status) or [-1], "blocked_upstream", reason, run_id, dq.dq_run_id)
        log_event("gold", "day_skipped", ictrl_dt=str(day), reason=reason)
        return "blocked_upstream"

    # Cohort đã ingest trong ngày nhưng không còn thành viên trong seed (probe set đã bỏ): bảng nháp của cohort đó rỗng,
    # kiểm tra lưới giờ vẫn qua (0 = 0) và replace_day sẽ XÓA Gold đã công bố của cohort. Chặn cả ngày, giữ bản cũ.
    unknown = [
        v
        for (v,) in db.query(f"""
            SELECT DISTINCT probe_set_version FROM bronze.ingest_manifest
            WHERE entity = 'ping_result_raw' AND ictrl_dt = DATE '{day}' AND bronze_status = 'loaded'
              AND probe_set_version NOT IN (SELECT DISTINCT probe_set_version FROM ops.probe_set_member)""")
    ]
    if unknown:
        reason = f"probe set không có trong seed probe_set_member: {sorted(unknown)}; giữ Gold đã công bố"
        mark_marts_blocked(db, day, readable, "blocked", reason, run_id, dq.dq_run_id)
        log_event("gold", "day_blocked", ictrl_dt=str(day), reason=reason)
        return "blocked"

    pinned = {t: published_snapshot(db, t, day) for t in (SILVER_FACT, SILVER_REPLY)}
    log_event("gold", "silver_pinned", ictrl_dt=str(day), snapshots=pinned)
    missing = [t for t, s in pinned.items() if s is None]
    if missing:
        raise RuntimeError(f"{day}: chưa có snapshot Silver công bố cho {missing}")
    variables = {
        "day": str(day),
        "run_id": run_id,
        "run_ts": iso_z(utc_now()),
        "work_schema": ws,
        "measurement_ids": readable,
        "fact_snapshot": pinned[SILVER_FACT],
        "reply_snapshot": pinned[SILVER_REPLY],
    }

    run = dbt("build", "tag:gold_build", variables)
    if run.errors():
        raise RuntimeError(f"{day}: dbt lỗi khi tính Gold: {[n.name for n in run.errors()]}")
    checks = from_dbt(run.tests())
    scope = f"ictrl_dt={day}"
    measurement_ids = sorted(set(silver_status) | set(readable))

    if has_critical_failure(checks):
        dq.write("gold", "nessie.gold.*", scope, checks, None)
        failed = failed_names(checks, CRITICAL)
        mark_marts_blocked(db, day, measurement_ids, "blocked", "critical: " + "; ".join(failed)[:900], run_id, dq.dq_run_id)
        log_event("gold", "day_blocked", ictrl_dt=str(day), failed=failed)
        return "blocked"

    publish = dbt("run", "tag:gold_publish", variables)
    if not publish.success:
        raise RuntimeError(f"{day}: dbt lỗi khi ghi Gold: {[n.name for n in publish.errors()]}")
    snapshots = {k: db.latest_snapshot(f"gold.{k}") for k in MARTS}
    counts = {k: mart_counts(db, ws, k) for k in MARTS}
    dq.write("gold", "nessie.gold.*", scope, checks, snapshots["quality_hourly_target"])

    status = "published_with_warnings" if has_warning(checks) else "published"
    now = utc_now()
    rows = []
    for k in MARTS:
        for m in measurement_ids:
            if m not in readable:
                reason = f"silver status {silver_status.get(m)}"
                rows.append(
                    PartitionStatus("gold", f"nessie.gold.{k}", day, m, "blocked_upstream", None, run_id, dq.dq_run_id, None, reason, now)
                )
                continue
            # Silver lần gần nhất bị chặn nhưng còn bản công bố cũ: Gold dựng từ bản đó và ghi chú lại.
            stale = silver_status.get(m) not in PUBLISHED
            note = f"silver latest run {silver_status.get(m)}; built from last published snapshot" if stale else None
            rows.append(
                PartitionStatus(
                    "gold", f"nessie.gold.{k}", day, m, status, counts[k].get(m, 0), run_id, dq.dq_run_id, snapshots[k], note, now
                )
            )
    set_partition_status(db, rows)
    log_event("gold", "day_written", ictrl_dt=str(day), status=status, rows=counts)

    # Mart suy diễn: đọc chính các mart vừa công bố (cùng N ngày trước) nên chạy SAU publish; không có bản nháp hay kiểm
    # tra chặn công bố. Lỗi ở đây làm job lỗi (Airflow retry, dựng lại cả ngày) nhưng không động tới mart đã ghi.
    anomaly = dbt("run", "tag:gold_anomaly", variables)
    if not anomaly.success:
        raise RuntimeError(f"{day}: dbt lỗi khi tính {ANOMALY_TABLE}: {[n.name for n in anomaly.errors()]}")
    flagged = db.query(f"SELECT count(*) FILTER (WHERE is_anomaly), count(*) FROM {ANOMALY_TABLE} WHERE ictrl_dt = DATE '{day}'")[0]
    log_event("gold", "anomaly_written", ictrl_dt=str(day), anomalies=flagged[0], points=flagged[1])
    return status


# ---------------------------------------------------------------------------- metric vận hành
def push_freshness(db: Trino, m) -> None:
    """Độ tươi và độ phủ theo cohort × measurement, đọc từ Gold đã công bố (mọi ngày)."""
    if not db.table_exists("gold.coverage_hourly"):
        return
    for r in db.dicts("""
        SELECT probe_set_version, measurement_id, to_unixtime(max(max_event_time)) AS mx
        FROM gold.coverage_hourly WHERE data_state = 'measured' GROUP BY 1, 2
    """):
        m.set(
            "ripe_gold_max_event_timestamp_seconds",
            "event_time lớn nhất đã có trong Gold (Unix giây)",
            r["mx"],
            probe_set_version=r["probe_set_version"],
            measurement_id=str(r["measurement_id"]),
        )
    for r in db.dicts("""
        WITH latest AS (
            SELECT probe_set_version, measurement_id, max(event_hour_utc) AS h
            FROM gold.coverage_hourly WHERE data_state <> 'not_processed' GROUP BY 1, 2
        )
        SELECT c.probe_set_version, c.measurement_id, c.results_total_raw, c.expected_results, c.data_state,
               to_unixtime(c.event_hour_utc) AS h
        FROM gold.coverage_hourly c
        JOIN latest l ON c.probe_set_version = l.probe_set_version AND c.measurement_id = l.measurement_id AND c.event_hour_utc = l.h
    """):
        labels = {"probe_set_version": r["probe_set_version"], "measurement_id": str(r["measurement_id"])}
        m.set("ripe_gold_latest_hour_results", "Số result của giờ gần nhất đã xử lý", r["results_total_raw"], **labels)
        if r["expected_results"]:  # expected = 0 (vd probe set không có probe IPv6): độ đầy đủ không xác định, không đẩy
            m.set(
                "ripe_gold_latest_hour_completeness_ratio",
                "Độ đầy đủ ước tính của giờ gần nhất đã xử lý",
                r["results_total_raw"] / r["expected_results"],
                **labels,
            )
        m.set("ripe_gold_latest_hour_timestamp_seconds", "Giờ gần nhất đã xử lý (Unix giây)", r["h"], **labels)
        m.set(
            "ripe_gold_latest_hour_measured", "1 nếu giờ gần nhất đã xử lý có dữ liệu", 1 if r["data_state"] == "measured" else 0, **labels
        )


def push_anomalies(db: Trino, m) -> None:
    """Bất thường của giờ gần nhất đã có trong mart (mỗi cohort): một series cho mỗi (nhóm, measurement, metric) đang bất
    thường, giá trị = robust z. PUT thay cả group nên bất thường đã hết tự biến mất ở lần chạy sau (alert tự resolve)."""
    if not db.table_exists(ANOMALY_TABLE):
        return
    rows = db.dicts(f"""
        WITH latest AS (SELECT probe_set_version, max(event_hour_utc) AS h FROM {ANOMALY_TABLE} GROUP BY 1)
        SELECT a.probe_set_version, a.scope, a.group_key, a.group_name, coalesce(a.country_code, 'ZZ') AS country_code,
               a.measurement_id, a.metric, a.direction, a.severity, a.robust_z, a.value, a.baseline_median, a.is_anomaly,
               to_unixtime(a.event_hour_utc) AS h
        FROM {ANOMALY_TABLE} a JOIN latest l ON a.probe_set_version = l.probe_set_version AND a.event_hour_utc = l.h
    """)
    checked: Counter = Counter()
    for r in rows:
        checked[(r["probe_set_version"], r["h"])] += 1
        if not r["is_anomaly"]:
            continue
        labels = {
            k: str(r[k]) for k in ("probe_set_version", "scope", "group_key", "group_name", "country_code", "measurement_id", "metric")
        }
        labels.update(direction=r["direction"], severity=r["severity"])
        m.set("ripe_network_anomaly_robust_z", "Robust z của nhóm đang bất thường ở giờ gần nhất (Gold)", r["robust_z"], **labels)
        m.set("ripe_network_anomaly_value", "Giá trị metric của nhóm đang bất thường ở giờ gần nhất", r["value"], **labels)
        m.set("ripe_network_anomaly_baseline", "Mức nền (trung vị) của nhóm đang bất thường", r["baseline_median"], **labels)
    for (version, hour), n in checked.items():
        m.set("ripe_network_anomaly_points_checked", "Số điểm (nhóm × measurement × metric) của giờ gần nhất", n, probe_set_version=version)
        m.set(
            "ripe_network_anomaly_latest_hour_timestamp_seconds",
            "Giờ gần nhất đã xét bất thường (Unix giây)",
            hour,
            probe_set_version=version,
        )


# ---------------------------------------------------------------------------- CLI
add_args = add_day_args
validate = validate_day_args


def run(args, m) -> int:
    db = Trino.connect()
    db.run_file(SQL_DIR / "ops.sql")
    db.execute("CREATE SCHEMA IF NOT EXISTS gold")
    ensure_probe_set_seed(db)
    run_id = new_run_id("gold")
    days = selected_days(args)
    dq = DqRecorder(db, run_id)
    try:
        with work_schema(db, run_id) as ws:
            results = {str(d): build_day(db, ws, d, run_id, dq) for d in days}
        log_event("gold", "run_finished", run_id=run_id, results=results)
        push_partition_days(m, "gold", results, ("published", "published_with_warnings", "blocked", "blocked_upstream"))
        push_freshness(db, m)
        push_anomalies(db, m)
        return 0 if "blocked" not in results.values() else 2
    finally:
        dq.push_metrics(m, "gold")
