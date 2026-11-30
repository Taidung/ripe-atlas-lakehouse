"""Bronze traceroute -> Silver hop -> Gold đường đi AS bằng dbt, kiểm tra trước khi ghi.

  python -m lakehouse traceroute --dates 2026-11-27
  python -m lakehouse traceroute --start 2026-11-27T00:00:00Z --end 2026-11-27T03:00:00Z

Luồng:
  1. Nạp seed (probe_set_member, asn_info) nếu khác file; dbt build tag:traceroute_dims: silver.dim_ip_asn và
     silver.dim_asn_name từ cache tra ASN trên staging (ingestion/hop_asn.py).
  2. Với mỗi ngày (giờ VN) có Bronze: dbt build tag:traceroute_build (hop, đường đi AS, cạnh AS -> AS nháp + test).
  3. Lỗi critical -> không ghi, partition = blocked (bản đã công bố trước đó giữ nguyên). Không lỗi -> dbt run
     tag:traceroute_publish (thay cả ngày trong silver.fact_traceroute_hop, gold.traceroute_path_hourly,
     gold.traceroute_as_link_hourly) -> ops.partition_status.
Silver và Gold của traceroute chạy chung một lệnh: Gold chỉ đọc bản nháp vừa qua kiểm tra của cùng lần chạy, nên không
cần ghim snapshot như ping. Mã thoát 2 nếu có ngày bị chặn. Định nghĩa: docs/metric-dictionary.md mục 6.
"""

from __future__ import annotations

from datetime import date

from lakehouse.common import SQL_DIR, add_day_args, iso_z, log_event, new_run_id, selected_days, sql_str, utc_now, validate_day_args
from lakehouse.dbt_runner import dbt
from lakehouse.dq import CRITICAL, DqRecorder, failed_names, from_dbt, has_critical_failure, has_warning
from lakehouse.gold import ensure_probe_set_seed
from lakehouse.publication import PartitionStatus, push_partition_days, set_partition_status
from lakehouse.trino_db import Trino, work_schema

BRONZE = "bronze.traceroute_result_raw"
TABLES = {  # bảng công bố -> bảng nháp trong schema tạm
    "silver.fact_traceroute_hop": "fact_traceroute_hop_candidate",
    "gold.traceroute_path_hourly": "traceroute_path_hourly_candidate",
    "gold.traceroute_as_link_hourly": "traceroute_as_link_hourly_candidate",
}


def _counts(db: Trino, table: str, day: date) -> dict[int, int]:
    return dict(db.query(f"SELECT measurement_id, count(*) FROM {table} WHERE ictrl_dt = {sql_str(day)} GROUP BY 1"))


def build_dims(variables: dict) -> None:
    run = dbt("build", "tag:traceroute_dims", variables)
    if not run.success:
        raise RuntimeError(f"dbt lỗi khi dựng dim_ip_asn/dim_asn_name: {[n.name for n in run.nodes if n.status in ('error', 'fail')]}")


def build_day(db: Trino, ws: str, day: date, run_id: str, dq: DqRecorder) -> str:
    measurements = [r[0] for r in db.query(f"SELECT DISTINCT measurement_id FROM {BRONZE} WHERE ictrl_dt = {sql_str(day)}")]
    if not measurements:
        log_event("traceroute", "day_empty", ictrl_dt=str(day))
        return "empty"
    variables = {"day": str(day), "run_id": run_id, "run_ts": iso_z(utc_now()), "work_schema": ws}
    run = dbt("build", "tag:traceroute_build", variables)
    if run.errors():
        raise RuntimeError(f"{day}: dbt lỗi khi tính traceroute: {[n.name for n in run.errors()]}")
    checks = from_dbt(run.tests())
    scope, now = f"ictrl_dt={day}", utc_now()

    if has_critical_failure(checks):
        dq.write("traceroute", "nessie.silver.fact_traceroute_hop", scope, checks, None)
        failed = failed_names(checks, CRITICAL)
        reason = "critical: " + "; ".join(failed)[:900]
        rows = [
            PartitionStatus(t.split(".")[0], f"nessie.{t}", day, m, "blocked", None, run_id, dq.dq_run_id, None, reason, now)
            for t in TABLES
            for m in measurements
        ]
        set_partition_status(db, rows)
        log_event("traceroute", "day_blocked", ictrl_dt=str(day), failed=failed)
        return "blocked"

    publish = dbt("run", "tag:traceroute_publish", variables)
    if not publish.success:
        raise RuntimeError(f"{day}: dbt lỗi khi ghi traceroute: {[n.name for n in publish.errors()]}")
    counts = {t: _counts(db, f"{ws}.{c}", day) for t, c in TABLES.items()}
    snapshots = {t: db.latest_snapshot(t) for t in TABLES}
    dq.write("traceroute", "nessie.silver.fact_traceroute_hop", scope, checks, snapshots["silver.fact_traceroute_hop"])
    status = "published_with_warnings" if has_warning(checks) else "published"
    reason = "; ".join(failed_names(checks))[:900] if status == "published_with_warnings" else None
    rows = [
        PartitionStatus(
            t.split(".")[0], f"nessie.{t}", day, m, status, counts[t].get(m, 0), run_id, dq.dq_run_id, snapshots[t], reason, now
        )
        for t in TABLES
        for m in measurements
    ]
    set_partition_status(db, rows)
    log_event("traceroute", "day_written", ictrl_dt=str(day), status=status, rows=counts)
    return status


def push_metrics(db: Trino, m) -> None:
    """Tỷ lệ traceroute tới đích và tỷ lệ hop công khai chưa có ASN của ngày gần nhất (mỗi measurement)."""
    if not db.table_exists("gold.traceroute_path_hourly"):
        return
    for r in db.dicts("""
        SELECT measurement_id, sum(traces) AS traces, sum(traces_dst_responded) AS ok,
               to_unixtime(max(event_hour_utc)) AS latest
        FROM gold.traceroute_path_hourly
        WHERE ictrl_dt = (SELECT max(ictrl_dt) FROM gold.traceroute_path_hourly)
        GROUP BY 1
    """):
        labels = {"measurement_id": str(r["measurement_id"])}
        m.set("ripe_traceroute_latest_hour_timestamp_seconds", "Giờ traceroute mới nhất trong Gold (Unix giây)", r["latest"], **labels)
        if r["traces"]:
            m.set("ripe_traceroute_dst_responded_ratio", "Tỷ lệ traceroute tới được đích, ngày gần nhất", r["ok"] / r["traces"], **labels)
    for r in db.dicts("""
        SELECT count_if(ip_scope = 'unresolved') AS unresolved, count_if(ip_scope IN ('public', 'unannounced', 'unresolved')) AS public
        FROM silver.fact_traceroute_hop WHERE ictrl_dt = (SELECT max(ictrl_dt) FROM silver.fact_traceroute_hop)
    """):
        if r["public"]:
            m.set(
                "ripe_traceroute_hop_unresolved_ratio", "Tỷ lệ hop IP công khai chưa có ASN, ngày gần nhất", r["unresolved"] / r["public"]
            )


# ---------------------------------------------------------------------------- CLI
add_args = add_day_args
validate = validate_day_args


def run(args, m) -> int:
    db = Trino.connect()
    db.run_file(SQL_DIR / "ops.sql")
    for schema in ("silver", "gold"):
        db.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    ensure_probe_set_seed(db)
    run_id = new_run_id("traceroute")
    dq = DqRecorder(db, run_id)
    days = selected_days(args)
    try:
        with work_schema(db, run_id) as ws:
            build_dims({"run_id": run_id, "run_ts": iso_z(utc_now()), "work_schema": ws})
            results = {str(d): build_day(db, ws, d, run_id, dq) for d in days}
        log_event("traceroute", "run_finished", run_id=run_id, results=results)
        push_partition_days(m, "traceroute", results, ("published", "published_with_warnings", "blocked", "empty"))
        push_metrics(db, m)
        return 0 if "blocked" not in results.values() else 2
    finally:
        dq.push_metrics(m, "traceroute")
