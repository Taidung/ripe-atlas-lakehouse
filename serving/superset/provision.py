"""Dựng dashboard "Global Network Quality" trên Superset bằng REST API (idempotent: tạo hoặc cập nhật theo tên).

Chạy trong container superset:
  docker compose exec -T superset /app/.venv/bin/python /app/project/provision.py

Các bước:
  1. Dataset vật lý cho các Gold mart + dataset ảo (datasets/*.sql), gắn saved metric từ config/metrics.json.
  2. Chart kèm query_context; mỗi chart dùng API mới được chạy thử qua POST /api/v1/chart/data.
  3. Dashboard (position_json + native filters). Phạm vi filter tính từ cột thật của dataset.
  4. Xuất ZIP (export/global_network_quality.zip) để import ở môi trường khác.
Mã thoát 1 nếu có chart chạy truy vấn lỗi.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path

import requests

BASE = os.environ.get("SUPERSET_URL", "http://localhost:8088")
PROJECT = Path(__file__).resolve().parent
# Định nghĩa metric dùng chung (config/metrics.json, mount vào /app/config trong container).
METRICS_FILE = Path(os.environ.get("METRICS_FILE", "/app/config/metrics.json"))
METRICS = json.loads(METRICS_FILE.read_text(encoding="utf-8"))
DB_NAME = "RIPE Atlas Lakehouse (Trino)"
SCHEMA = "gold"
SLUG = "global-network-quality"
# Cohort mặc định của filter = probe set pipeline đang thu, để dashboard mở ra là có dữ liệu.
DEFAULT_COHORT = os.environ.get("PROBE_SET_VERSION", "dev-200-v2")
TIME_COL = "event_hour_local"


# ---------------------------------------------------------------------------- API helpers
def rison(value) -> str:
    if isinstance(value, dict):
        return "(" + ",".join(f"{k}:{rison(v)}" for k, v in value.items()) + ")"
    if isinstance(value, list):
        return "!(" + ",".join(rison(v) for v in value) + ")"
    if isinstance(value, bool):
        return "!t" if value else "!f"
    if isinstance(value, (int, float)):
        return str(value)
    s = str(value)
    return (
        s
        if s and all(c.isalnum() or c in "-_./~" for c in s) and not s[0].isdigit()
        else "'" + s.replace("!", "!!").replace("'", "!'") + "'"
    )


class Api:
    def __init__(self):
        self.s = requests.Session()
        r = self.s.post(
            f"{BASE}/api/v1/security/login",
            json={
                "username": os.environ.get("SUPERSET_ADMIN_USER", "admin"),
                "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
                "provider": "db",
                "refresh": False,
            },
        )
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        csrf = self.s.get(f"{BASE}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers.update({"X-CSRFToken": csrf, "Referer": BASE})

    def call(self, method: str, path: str, **kw):
        r = self.s.request(method, f"{BASE}{path}", **kw)
        if r.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:800]}")
        return r.json() if r.content and r.headers.get("content-type", "").startswith("application/json") else r

    def find(self, resource: str, col: str, value: str) -> dict | None:
        q = rison({"filters": [{"col": col, "opr": "eq", "value": value}], "page_size": 5})
        res = self.call("GET", f"/api/v1/{resource}/?q={q}")["result"]
        return res[0] if res else None


# ---------------------------------------------------------------------------- datasets
EXTRA_METRICS = {
    "probes": [
        {
            "metric_name": "probes_observed",
            "verbose_name": "Số probe",
            "expression": "COUNT(DISTINCT probe_id)",
            "d3format": ",d",
        },
        {
            "metric_name": "countries_observed",
            "verbose_name": "Số quốc gia",
            "expression": "COUNT(DISTINCT CASE WHEN country_code <> 'ZZ' THEN country_code END)",
            "d3format": ",d",
        },
        {
            "metric_name": "asns_observed",
            "verbose_name": "Số ASN",
            "expression": "COUNT(DISTINCT CASE WHEN asn <> -1 THEN asn END)",
            "d3format": ",d",
        },
    ],
    "anomaly": [
        {
            "metric_name": "anomalies_up",
            "verbose_name": "Số bất thường",
            "expression": "COUNT_IF(is_anomaly AND direction = 'up')",
            "d3format": ",d",
        },
        {
            "metric_name": "anomalies_critical",
            "verbose_name": "Số bất thường nghiêm trọng",
            "expression": "COUNT_IF(is_anomaly AND severity = 'critical')",
            "d3format": ",d",
        },
        {
            "metric_name": "max_robust_z",
            "verbose_name": "Mức lệch (z) lớn nhất",
            "expression": "MAX(robust_z)",
            "d3format": ".1f",
        },
    ],
    "traceroute": [
        {"metric_name": "traces", "verbose_name": "Số traceroute", "expression": "SUM(traces)", "d3format": ",d"},
        {
            "metric_name": "dst_responded_pct",
            "verbose_name": "Tới được đích (%)",
            "expression": "100 * CAST(SUM(traces_dst_responded) AS DOUBLE) / NULLIF(SUM(traces), 0)",
            "d3format": ".1f",
        },
        {
            "metric_name": "dst_rtt_ms",
            "verbose_name": "Độ trễ tới đích (ms)",
            "expression": "SUM(dst_rtt_sum_ms) / NULLIF(SUM(dst_rtt_count), 0)",
            "d3format": ".1f",
        },
        {
            "metric_name": "hop_count_mean",
            "verbose_name": "Số hop TB",
            "expression": "CAST(SUM(hop_count_sum) AS DOUBLE) / NULLIF(SUM(traces), 0)",
            "d3format": ".1f",
        },
        {"metric_name": "probes_traced", "verbose_name": "Số probe", "expression": "COUNT(DISTINCT probe_id)", "d3format": ",d"},
    ],
    "as_link": [
        {"metric_name": "link_traces", "verbose_name": "Số traceroute", "expression": "SUM(traces)", "d3format": ",d"},
    ],
}

DATASETS = {
    "quality_hourly_probe": {
        "metric_groups": ["quality", "probes"],
        "desc": "Gold: giờ × cohort × measurement × probe. Mọi tỷ lệ tính lại từ tổng.",
    },
    "quality_hourly_country": {"metric_groups": ["quality"], "desc": "Gold: giờ × cohort × measurement × quốc gia (ZZ = chưa biết)."},
    "quality_hourly_asn": {"metric_groups": ["quality"], "desc": "Gold: giờ × cohort × measurement × ASN theo af (-1 = chưa biết)."},
    "quality_hourly_target": {"metric_groups": ["quality"], "desc": "Gold: giờ × cohort × measurement."},
    "rtt_histogram_hourly": {
        "sql": "datasets/rtt_histogram_hourly.sql",
        "metric_groups": ["histogram"],
        "desc": "Gold: histogram RTT log-bucket (tỉ lệ 1.02); percentile gộp được.",
    },
    "ipv4_ipv6_paired_hourly": {"metric_groups": ["paired"], "desc": "Gold: cặp IPv4/IPv6 cùng probe, cùng target, |dt| <= 120 s."},
    "network_anomaly_hourly": {
        "sql": "datasets/network_anomaly_hourly.sql",
        "metric_groups": ["anomaly"],
        "desc": "Gold: bất thường RTT/loss theo giờ × quốc gia/ASN so với mức nền 7 ngày (robust z; ngưỡng đề xuất).",
    },
    "traceroute_path_hourly": {
        "sql": "datasets/traceroute_path_hourly.sql",
        "metric_groups": ["traceroute"],
        "desc": "Gold: đường đi AS của traceroute theo giờ × probe; tỷ lệ tới đích, RTT tới đích, RTT khi vào từng AS.",
    },
    "traceroute_as_link_hourly": {
        "metric_groups": ["as_link"],
        "desc": "Gold: cạnh AS -> AS theo bước trên đường đi traceroute, theo quốc gia probe (Sankey).",
    },
    "coverage_hourly": {"metric_groups": ["coverage"], "desc": "Gold: lưới đủ 24 giờ × cohort × measurement; completeness là ước tính."},
    "v_pipeline_status": {"sql": "datasets/v_pipeline_status.sql", "metric_groups": [], "desc": "Độ tươi và trạng thái công bố."},
    "v_degraded_groups": {
        "sql": "datasets/v_degraded_groups.sql",
        "metric_groups": [],
        "desc": "Quốc gia/ASN suy giảm (so cùng probe; ngưỡng đề xuất).",
    },
}


# Nhãn ngắn hiển thị trên dashboard; nhãn đầy đủ của config/metrics.json nằm ở mô tả metric.
METRIC_LABELS = {
    "results": "Số result",
    "results_all_lost": "Mất toàn bộ gói",
    "packet_loss_pct": "Mất gói (%)",
    "response_rate_observed_pct": "Có phản hồi (%)",
    "rtt_mean_ms": "Độ trễ TB (ms)",
    "rtt_p50_ms": "Độ trễ p50 (ms)",
    "rtt_p95_ms": "Độ trễ p95 (ms)",
    "rtt_p99_ms": "Độ trễ p99 (ms)",
    "pairs": "Số cặp",
    "v4_rtt_mean_ms": "Độ trễ IPv4 (ms)",
    "v6_rtt_mean_ms": "Độ trễ IPv6 (ms)",
    "delta_rtt_v6_minus_v4_ms": "Chênh IPv6 − IPv4 (ms)",
    "v4_packet_loss_pct": "Mất gói IPv4 (%)",
    "v6_packet_loss_pct": "Mất gói IPv6 (%)",
    "unpaired_v4": "IPv4 không có cặp",
    "unpaired_v6": "IPv6 không có cặp",
    "completeness_est_pct": "Độ đầy đủ (%)",
}

# Tên cột hiển thị (verbose name), áp cho mọi dataset có cột đó.
COLUMN_LABELS = {
    "country_code": "Quốc gia",
    "isp_name": "Nhà mạng",
    "isp_type": "Loại mạng",
    "asn": "ASN",
    "asn_primary_country": "Quốc gia của ASN",
    "probe_id": "Probe",
    "measurement_id": "Mã phép đo",
    "target": "Root server",
    "af": "IPv",
    "event_hour_local": "Giờ (VN)",
    "probe_set_version": "Bộ probe",
    "source_as_name": "Nhà mạng nguồn",
    "as_path_names": "Đường đi qua các mạng (AS)",
    "from_node": "Từ",
    "to_node": "Đến",
    "value": "Giá trị giờ đó",
    "baseline_median": "Mức nền (7 ngày)",
    "robust_z": "Mức lệch (z)",
    "probes_observed": "Số probe",
    "latest_measured_hour_local": "Dữ liệu mới nhất (giờ VN)",
    "freshness_minutes": "Trễ (phút)",
    "freshness_state": "Độ tươi",
    "hours_not_processed_past_slo": "Giờ chưa xử lý quá hạn",
    "silver_status": "Silver",
    "gold_status": "Gold",
    "gold_built_at": "Gold cập nhật lúc",
    "data_state": "Trạng thái",
    "expected_probes": "Probe kỳ vọng",
    "results_total_raw": "Số result",
    "expected_results": "Result kỳ vọng",
    "results_excluded_clock": "Loại: lệch đồng hồ",
    "results_excluded_not_public": "Loại: probe không công khai",
    "quarantine_records": "Quarantine",
    "group_key": "Nhóm",
    "common_probes": "Probe chung",
    "recent_loss_pct": "Mất gói 3 giờ gần nhất (%)",
    "baseline_loss_pct": "Mất gói 24 giờ trước (%)",
    "recent_rtt_mean_ms": "Độ trễ 3 giờ gần nhất (ms)",
    "baseline_rtt_mean_ms": "Độ trễ 24 giờ trước (ms)",
}
COLUMN_KEYS = (
    "id",
    "column_name",
    "type",
    "verbose_name",
    "description",
    "expression",
    "filterable",
    "groupby",
    "is_active",
    "is_dttm",
    "python_date_format",
    "advanced_data_type",
    "extra",
    "uuid",
)


def metric_defs(groups: list[str]) -> list[dict]:
    out = []
    for g in groups:
        if g in EXTRA_METRICS:
            out += EXTRA_METRICS[g]
            continue
        for name, m in METRICS[g].items():
            out.append(
                {
                    "metric_name": name,
                    "verbose_name": METRIC_LABELS.get(name, m["label"]),
                    "expression": m["expression"],
                    "d3format": m.get("format"),
                    "description": f"{m['label']}. Xem docs/metric-dictionary.md",
                }
            )
    return out


def column_defs(columns: list[dict]) -> list[dict]:
    """Cột của dataset kèm verbose name tiếng Việt (PUT columns phải gửi đủ mọi cột, cột thiếu sẽ bị xóa)."""
    out = []
    for c in columns:
        item = {k: c[k] for k in COLUMN_KEYS if c.get(k) is not None}
        if c["column_name"] in COLUMN_LABELS:
            item["verbose_name"] = COLUMN_LABELS[c["column_name"]]
        out.append(item)
    return out


def ensure_dataset(api: Api, db_id: int, name: str, spec: dict) -> dict:
    existing = api.find("dataset", "table_name", name)
    body = {"database": db_id, "schema": SCHEMA, "table_name": name}
    if "sql" in spec:
        sql_lines = (PROJECT / spec["sql"]).read_text(encoding="utf-8").splitlines()
        body["sql"] = "\n".join(line for line in sql_lines if not line.strip().startswith("--"))
    if existing:
        ds_id = existing["id"]
        if "sql" in spec:
            api.call("PUT", f"/api/v1/dataset/{ds_id}", json={"sql": body["sql"]})
    else:
        ds_id = api.call("POST", "/api/v1/dataset/", json=body)["id"]
    api.call("PUT", f"/api/v1/dataset/{ds_id}/refresh")
    detail = api.call("GET", f"/api/v1/dataset/{ds_id}")["result"]
    current = {m["metric_name"]: m for m in detail.get("metrics", [])}
    metrics = []
    for m in metric_defs(spec["metric_groups"]):
        if m["metric_name"] in current:
            m = {**m, "id": current[m["metric_name"]]["id"]}
        metrics.append(m)
    columns = [c["column_name"] for c in detail["columns"]]
    update = {
        "description": spec["desc"],
        "cache_timeout": 60 if name == "v_pipeline_status" else 300,
        "columns": column_defs(detail["columns"]),
    }
    if metrics:
        update["metrics"] = metrics
    if TIME_COL in columns:
        update["main_dttm_col"] = TIME_COL
    api.call("PUT", f"/api/v1/dataset/{ds_id}", json=update)
    print(f"dataset {name}: id={ds_id} columns={len(columns)} metrics={len(metrics)}")
    return {"id": ds_id, "columns": set(columns)}


# ---------------------------------------------------------------------------- charts
def axis(col: str, grain: str | None = "PT1H") -> dict:
    a = {"columnType": "BASE_AXIS", "sqlExpression": col, "label": col, "expressionType": "SQL"}
    if grain:
        a["timeGrain"] = grain
    return a


def query_context(ds_id: int, form: dict, columns: list, metrics: list, orderby=None, row_limit=1000, filters=None) -> dict:
    """filters: [(cột, toán tử, giá trị)], cùng dạng với adhoc()."""
    q = {
        "filters": [{"col": c, "op": o, "val": v} for c, o, v in (filters or [])],
        "extras": {"having": "", "where": "", **({"time_grain_sqla": form["time_grain_sqla"]} if form.get("time_grain_sqla") else {})},
        "applied_time_extras": {},
        "columns": columns,
        "metrics": metrics,
        "orderby": orderby or [],
        "annotation_layers": [],
        "row_limit": row_limit,
        "series_limit": 0,
        "order_desc": True,
        "url_params": {},
        "custom_params": {},
        "custom_form_data": {},
        "time_range": "No filter",
    }
    if form.get("viz_type", "").startswith("echarts_timeseries") or form.get("viz_type") == "heatmap_v2":
        q["post_processing"] = []
    return {
        "datasource": {"id": ds_id, "type": "table"},
        "force": False,
        "queries": [q],
        "form_data": form,
        "result_format": "json",
        "result_type": "full",
    }


def adhoc(col: str, op: str, val) -> dict:
    sql_op = {"!=": "!=", "==": "==", "IN": "IN", "TEMPORAL_RANGE": "TEMPORAL_RANGE"}[op]
    return {"expressionType": "SIMPLE", "subject": col, "operator": sql_op, "comparator": val, "clause": "WHERE"}


def col(label: str, sql: str) -> dict:
    """Cột tính bằng SQL, đặt nhãn dễ đọc cho người xem."""
    return {"label": label, "sqlExpression": sql, "expressionType": "SQL"}


def sql_metric(label: str, sql: str) -> dict:
    option = "metric_" + hashlib.md5(label.encode()).hexdigest()[:10]
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "hasCustomLabel": True, "optionName": option}


def warn(column: str, threshold: float) -> dict:
    """Tô đỏ ô có giá trị >= ngưỡng (conditional formatting của bảng)."""
    return {"column": column, "operator": "≥", "targetValue": threshold, "colorScheme": "colorError"}


def fmt(columns: dict[str, str]) -> dict:
    return {c: {"d3NumberFormat": f} for c, f in columns.items()}


# Nhãn gộp target × af, ví dụ "K-root · IPv4": dễ đọc hơn "k.root-servers.net, 4".
DICH = col("Đích", "CONCAT(UPPER(SUBSTR(target, 1, 1)), '-root · IPv', CAST(af AS VARCHAR))")
CHI_SO = col("Chỉ số", "CASE metric WHEN 'rtt_mean_ms' THEN 'Độ trễ' ELSE 'Mất gói' END")
MUC_DO = col("Mức độ", "CASE severity WHEN 'critical' THEN 'Nghiêm trọng' ELSE 'Cảnh báo' END")
NHOM = col(
    "Quốc gia / nhà mạng",
    "CASE WHEN scope = 'country' THEN 'Quốc gia ' || country_code ELSE group_name || ' (' || country_code || ')' END",
)
CAP = col("Cấp", "CASE level WHEN 'country' THEN 'Quốc gia' ELSE 'ASN' END")
TRANG_THAI = col("Trạng thái", "CASE status WHEN 'degraded' THEN 'Xấu đi' ELSE 'Bình thường' END")


def charts(ds: dict) -> list[tuple]:
    """Định nghĩa chart: (tên, dataset, form_data, query_context hoặc None nếu là plugin API cũ, mô tả)."""
    P, H, C, PR, CV = (
        ds["quality_hourly_probe"]["id"],
        ds["rtt_histogram_hourly"]["id"],
        ds["quality_hourly_country"]["id"],
        ds["ipv4_ipv6_paired_hourly"]["id"],
        ds["coverage_hourly"]["id"],
    )
    A, ST, DG = ds["quality_hourly_asn"]["id"], ds["v_pipeline_status"]["id"], ds["v_degraded_groups"]["id"]
    AN = ds["network_anomaly_hourly"]["id"]
    TP, TL = ds["traceroute_path_hourly"]["id"], ds["traceroute_as_link_hourly"]["id"]
    out = []

    def add(name, ds_id, form, columns, metrics, desc, orderby=None, row_limit=1000, filters=None):
        adhoc_filters = [adhoc(*f) for f in (filters or [])]
        if ds_id not in (ST, DG):  # hai view trạng thái không có cột giờ
            # Filter "Khoảng thời gian" của dashboard chỉ tác động lên chart có sẵn điều kiện TEMPORAL_RANGE.
            adhoc_filters.append(adhoc(TIME_COL, "TEMPORAL_RANGE", "No filter"))
            filters = [*(filters or []), (TIME_COL, "TEMPORAL_RANGE", "No filter")]
        form = {"adhoc_filters": adhoc_filters, "time_range": "No filter", **form}
        qc = query_context(ds_id, form, columns, metrics, orderby=orderby, row_limit=row_limit, filters=filters)
        out.append((name, ds_id, form, qc, desc))

    def big(name, ds_id, metric, number_format, subheader, filters=None):
        """Thẻ một con số: metric tính trên toàn khoảng lọc, kèm một dòng chú thích."""
        form = {
            "viz_type": "big_number_total",
            "metric": metric,
            "y_axis_format": number_format,
            "subheader": subheader,
            # Cỡ chữ cố định theo chiều cao thẻ; 0,3 đủ nhỏ để số dài nhất (vd 3.353.000) không bị tự thu nhỏ,
            # nên mọi thẻ có cùng cỡ chữ.
            "header_font_size": 0.3,
            "subheader_font_size": 0.125,
        }
        add(name, ds_id, form, [], [metric], subheader, filters=filters)

    def series(name, ds_id, metrics, groupby, desc, number_format=".2f", grain="PT1H", filters=None, bar=False):
        form = {
            "viz_type": "echarts_timeseries_bar" if bar else "echarts_timeseries_line",
            "x_axis": TIME_COL,
            "time_grain_sqla": grain,
            "metrics": metrics,
            "groupby": groupby,
            "row_limit": 10000,
            "show_legend": True,
            "legendOrientation": "top",
            "rich_tooltip": True,
            "tooltipTimeFormat": "%d/%m/%Y %H:%M",
            "x_axis_time_format": "%d/%m",
            "y_axis_format": number_format,
            "truncate_metric": True,
            "zoomable": True,
            **({"stack": "Stack"} if bar else {"markerEnabled": False}),
        }
        add(name, ds_id, form, [axis(TIME_COL, grain), *groupby], metrics, desc, row_limit=10000, filters=filters)

    def table(name, ds_id, groupby, metrics, order, desc, limit=500, filters=None, formatting=None, bars=True):
        form = {
            "viz_type": "table",
            "query_mode": "aggregate",
            "groupby": groupby,
            "metrics": metrics,
            "all_columns": [],
            "row_limit": limit,
            "order_desc": True,
            "timeseries_limit_metric": order,
            "include_search": limit > 50,
            "server_pagination": False,
            "show_cell_bars": bars,
            "conditional_formatting": formatting or [],
        }
        add(name, ds_id, form, groupby, metrics, desc, orderby=[[order, False]], row_limit=limit, filters=filters)

    def raw(name, ds_id, columns, order, desc, limit=500, filters=None, number_formats=None, formatting=None):
        form = {
            "viz_type": "table",
            "query_mode": "raw",
            "all_columns": columns,
            "groupby": [],
            "metrics": [],
            "row_limit": limit,
            "order_by_cols": [json.dumps([order, False])],
            "include_search": True,
            "column_config": fmt(number_formats or {}),
            "conditional_formatting": formatting or [],
        }
        add(name, ds_id, form, columns, [], desc, orderby=[[order, False]], row_limit=limit, filters=filters)

    vn = [("country_code", "==", "VN")]
    up = [("direction", "==", "up")]
    quality = ["probes_observed", "results", "packet_loss_pct", "rtt_mean_ms", "response_rate_observed_pct"]
    loss_red = [warn("packet_loss_pct", 5)]
    anomaly_cols = [TIME_COL, MUC_DO, NHOM, DICH, CHI_SO, "value", "baseline_median", "robust_z", "probes_observed"]
    anomaly_fmt = {"value": ".1f", "baseline_median": ".1f", "robust_z": ".1f"}
    trace = ["traces", "probes_traced", "dst_responded_pct", "dst_rtt_ms", "hop_count_mean"]

    # ---- Tab Tổng quan
    big("Số probe đang đo", P, "probes_observed", ",d", "Probe có ít nhất 1 kết quả trong khoảng lọc")
    big("Số quốc gia có probe", P, "countries_observed", ",d", "Theo vị trí đăng ký của probe")
    big("Tỷ lệ mất gói (%)", P, "packet_loss_pct", ".2f", "Số gói mất / số gói gửi")
    big("Độ trễ trung bình (ms)", P, "rtt_mean_ms", ".1f", "RTT trung bình của các gói có phản hồi")
    big("Độ trễ p95 (ms)", H, "rtt_p95_ms", ".1f", "95% số gói nhanh hơn mức này")
    big("Tỷ lệ có phản hồi (%)", P, "response_rate_observed_pct", ".1f", "Lần đo nhận được ít nhất 1 phản hồi")
    form_map = {
        "viz_type": "world_map",
        "entity": "country_code",
        "country_fieldtype": "cca2",
        "metric": "packet_loss_pct",
        "secondary_metric": "probes_observed",
        "show_bubbles": False,
        "adhoc_filters": [adhoc(TIME_COL, "TEMPORAL_RANGE", "No filter")],
        "time_range": "No filter",
        "row_limit": 10000,
        "linear_color_scheme": "schemeYlOrRd",
    }
    out.append(
        (
            "Bản đồ tỷ lệ mất gói theo quốc gia",
            P,
            form_map,
            None,
            "Màu càng đỏ, mất gói càng nhiều. Vị trí là nơi đặt probe, không phải vị trí máy chủ root (anycast).",
        )
    )
    table(
        "Quốc gia nhiều probe nhất",
        P,
        ["country_code"],
        ["probes_observed", "packet_loss_pct", "rtt_mean_ms"],
        "probes_observed",
        "Đi kèm bản đồ: số probe cho biết số liệu của quốc gia đó đáng tin tới đâu. ZZ = chưa rõ quốc gia.",
        limit=300,
        formatting=loss_red,
    )
    series("Độ trễ trung bình theo thời gian (ms)", P, ["rtt_mean_ms"], [DICH], "Mỗi đường là một root server × IPv4/IPv6.", ".1f")
    series("Tỷ lệ mất gói theo thời gian (%)", P, ["packet_loss_pct"], [DICH], "Tính lại từ tổng gói, đổi time grain vẫn đúng.")
    series("Độ trễ p95 theo thời gian (ms)", H, ["rtt_p95_ms"], [DICH], "Xấp xỉ từ histogram (sai số ≤ ~1,6%).", ".1f")
    series(
        "Tỷ lệ có phản hồi theo thời gian (%)",
        P,
        ["response_rate_observed_pct"],
        [DICH],
        "Không tính lần đo lỗi gửi (send error).",
        ".1f",
    )
    table(
        "Xếp hạng mạng (ASN) theo số lần đo",
        A,
        ["asn", "isp_name", "isp_type", "asn_primary_country"],
        ["results", "packet_loss_pct", "rtt_mean_ms", "response_rate_observed_pct"],
        "results",
        "ASN theo IPv4/IPv6 của phép đo; -1 = chưa rõ. Tên mạng: viết tay cho VN, còn lại từ PeeringDB/RIPEstat.",
        formatting=loss_red,
    )

    # ---- Tab Việt Nam
    big("Số probe tại Việt Nam", P, "probes_observed", ",d", "Probe đặt tại Việt Nam", filters=vn)
    big(
        "Số nhà mạng Việt Nam",
        P,
        sql_metric("Số nhà mạng", "COUNT(DISTINCT isp_name)"),
        ",d",
        "Gộp nhiều ASN của cùng nhà mạng",
        filters=vn,
    )
    big("Tỷ lệ mất gói tại Việt Nam (%)", P, "packet_loss_pct", ".2f", "Tới K-root và F-root", filters=vn)
    big("Độ trễ trung bình tại Việt Nam (ms)", P, "rtt_mean_ms", ".1f", "Tới K-root và F-root", filters=vn)
    big("Độ trễ p95 tại Việt Nam (ms)", H, "rtt_p95_ms", ".1f", "95% số gói nhanh hơn mức này", filters=vn)
    big(
        "Tỷ lệ có phản hồi tại Việt Nam (%)",
        P,
        "response_rate_observed_pct",
        ".1f",
        "Lần đo nhận được ít nhất 1 phản hồi",
        filters=vn,
    )
    form_isp = {
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "isp_name",
        "metrics": ["rtt_mean_ms"],
        "groupby": [],
        "orientation": "horizontal",
        "row_limit": 100,
        "show_legend": False,
        "y_axis_format": ".1f",
        "show_value": True,
        "x_axis_sort": "rtt_mean_ms",
        "x_axis_sort_asc": False,
    }
    add(
        "Độ trễ trung bình theo nhà mạng Việt Nam (ms)",
        P,
        form_isp,
        [axis("isp_name", None)],
        ["rtt_mean_ms"],
        "Thanh càng ngắn càng tốt. Xem số probe của từng nhà mạng ở bảng bên cạnh.",
        row_limit=100,
        filters=vn,
    )
    table(
        "Bảng so sánh nhà mạng Việt Nam",
        P,
        ["isp_name", "isp_type"],
        quality,
        "probes_observed",
        "ISP = nhà mạng cho người dùng; Hosting/DC = máy chủ, trung tâm dữ liệu (không đại diện người dùng gia đình).",
        filters=vn,
        formatting=loss_red,
    )
    series(
        "Độ trễ theo ngày của các nhà mạng truy cập Việt Nam (ms)",
        P,
        ["rtt_mean_ms"],
        ["isp_name"],
        "Chỉ nhà mạng loại ISP; mỗi điểm là trung bình một ngày.",
        ".1f",
        grain="P1D",
        filters=[*vn, ("isp_type", "==", "ISP")],
    )
    raw(
        "Bất thường của nhà mạng Việt Nam",
        AN,
        anomaly_cols,
        TIME_COL,
        "Giờ mà độ trễ hoặc mất gói của nhà mạng Việt Nam tăng mạnh so với 7 ngày trước.",
        filters=[*up, *vn, ("scope", "==", "asn")],
        number_formats=anomaly_fmt,
    )

    # ---- Tab Bất thường
    series(
        "Số bất thường theo giờ",
        AN,
        ["anomalies_up"],
        [CHI_SO],
        "Số quốc gia/nhà mạng xấu đi mạnh trong mỗi giờ. Cột cao vọt = nhiều nơi cùng gặp sự cố.",
        ",d",
        filters=up,
        bar=True,
    )
    raw(
        "Danh sách bất thường gần đây",
        AN,
        anomaly_cols,
        TIME_COL,
        "Giá trị giờ đó so với mức nền (trung vị 7 ngày). z càng lớn càng bất thường.",
        limit=1000,
        filters=up,
        number_formats=anomaly_fmt,
    )
    form_hm = {
        "viz_type": "heatmap_v2",
        "x_axis": TIME_COL,
        "time_grain_sqla": "P1D",
        "groupby": "country_code",
        "metric": "packet_loss_pct",
        "row_limit": 10000,
        "sort_x_axis": "alpha_asc",
        "sort_y_axis": "alpha_asc",
        "normalize_across": "heatmap",
        "linear_color_scheme": "schemeYlOrRd",
        "show_values": False,
        "value_bounds": [None, None],
        "x_axis_time_format": "%d/%m",
        "y_axis_format": ".1f",
    }
    add(
        "Mất gói theo quốc gia và ngày (%)",
        C,
        form_hm,
        [axis(TIME_COL, "P1D"), "country_code"],
        ["packet_loss_pct"],
        "Ô đỏ = ngày đó quốc gia đó mất gói nhiều. Ô trống = không có dữ liệu (khác với 100% = mất hết).",
        row_limit=10000,
    )
    raw(
        "Quốc gia / mạng xấu đi trong 3 giờ gần nhất",
        DG,
        [CAP, "group_key", DICH, "common_probes", "recent_loss_pct", "baseline_loss_pct"]
        + ["recent_rtt_mean_ms", "baseline_rtt_mean_ms", TRANG_THAI],
        "recent_loss_pct",
        "So 3 giờ gần nhất với 24 giờ trước đó, chỉ trên các probe có dữ liệu ở cả hai. "
        "Xấu đi khi mất gói tăng ≥ 2 điểm % hoặc độ trễ tăng ≥ 20%.",
        filters=[("status", "!=", "insufficient_sample")],
        number_formats={
            "recent_loss_pct": ".2f",
            "baseline_loss_pct": ".2f",
            "recent_rtt_mean_ms": ".1f",
            "baseline_rtt_mean_ms": ".1f",
        },
    )

    # ---- Tab Đường đi mạng
    form_sk = {"viz_type": "sankey_v2", "source": "from_node", "target": "to_node", "metric": "link_traces", "row_limit": 1000}
    add(
        "Đường đi qua các mạng (AS) từ Việt Nam tới root server",
        TL,
        form_sk,
        ["from_node", "to_node"],
        ["link_traces"],
        "Mỗi nút = '<bước>. <mạng>'; dải càng dày càng nhiều traceroute đi qua. "
        "Lọc Root server / IPv để tách từng đích; không lọc được theo nhà mạng.",
        filters=vn,
    )
    table(
        "Đường đi phổ biến của từng nhà mạng Việt Nam",
        TP,
        ["source_as_name", DICH, "as_path_names"],
        trace,
        "traces",
        "Mỗi dòng là một đường đi (chuỗi mạng) từ nhà mạng của probe tới root server.",
        filters=vn,
    )
    table(
        "Traceroute theo quốc gia",
        TP,
        ["country_code", DICH],
        trace,
        "traces",
        "Độ trễ traceroute (UDP, 30 phút/lần) có thể khác độ trễ ping (ICMP, 4 phút/lần).",
    )

    # ---- Tab IPv4 / IPv6
    form_bar = {
        "viz_type": "echarts_timeseries_bar",
        "x_axis": "target",
        "metrics": ["v4_rtt_mean_ms", "v6_rtt_mean_ms"],
        "groupby": [],
        "row_limit": 100,
        "show_legend": True,
        "legendOrientation": "top",
        "y_axis_format": ".1f",
        "show_value": True,
    }
    add(
        "Độ trễ IPv4 và IPv6 trên cùng probe (ms)",
        PR,
        form_bar,
        [axis("target", None)],
        ["v4_rtt_mean_ms", "v6_rtt_mean_ms"],
        "Chỉ tính các cặp đo cùng probe, cùng root server, cách nhau ≤ 2 phút.",
        row_limit=100,
    )
    series(
        "Chênh lệch độ trễ IPv6 − IPv4 theo ngày (ms)",
        PR,
        ["delta_rtt_v6_minus_v4_ms"],
        ["target"],
        "Trên 0 = IPv6 chậm hơn IPv4.",
        ".1f",
        grain="P1D",
    )
    table(
        "So sánh IPv4 / IPv6 theo cặp đo",
        PR,
        ["target"],
        [
            "pairs",
            "v4_packet_loss_pct",
            "v6_packet_loss_pct",
            "v4_rtt_mean_ms",
            "v6_rtt_mean_ms",
            "delta_rtt_v6_minus_v4_ms",
            "unpaired_v4",
            "unpaired_v6",
        ],
        "pairs",
        "Số cặp và số lần đo không có cặp cho biết phép so sánh đáng tin tới đâu.",
        limit=50,
        bars=False,
    )

    # ---- Tab Chất lượng dữ liệu
    raw(
        "Dữ liệu mới tới đâu",
        ST,
        [
            DICH,
            "latest_measured_hour_local",
            "freshness_minutes",
            "freshness_state",
            "hours_not_processed_past_slo",
            "silver_status",
            "gold_status",
            "gold_built_at",
        ],
        "freshness_minutes",
        "Độ trễ dữ liệu so với SLO 120 phút (đề xuất) và trạng thái công bố Silver/Gold.",
        limit=50,
    )
    big(
        "Độ đầy đủ dữ liệu (%)",
        CV,
        "completeness_est_pct",
        ".1f",
        "Số result / số kỳ vọng; ước tính, thường thấp hơn thực tế",
        filters=[("data_state", "!=", "not_processed")],
    )
    big("Tổng số lần đo", P, "results", ",d", "Lần đo hợp lệ (probe công khai, đồng hồ đúng)")
    big("Lần đo mất toàn bộ gói", P, "results_all_lost", ",d", "Không nhận được phản hồi nào")
    series(
        "Độ đầy đủ dữ liệu theo ngày (%)",
        CV,
        ["completeness_est_pct"],
        [DICH],
        "Giờ chưa xử lý được tính là 0%.",
        ".1f",
        grain="P1D",
    )
    raw(
        "Tình trạng xử lý theo giờ",
        CV,
        [
            TIME_COL,
            DICH,
            "data_state",
            "expected_probes",
            "probes_observed",
            "results_total_raw",
            "expected_results",
            "results_excluded_clock",
            "results_excluded_not_public",
            "quarantine_records",
            "silver_status",
        ],
        TIME_COL,
        "measured = có dữ liệu; processed_no_results = đã xử lý nhưng không có kết quả; not_processed = chưa xử lý.",
        limit=1000,
    )
    table(
        "Chi tiết theo từng probe",
        P,
        ["probe_id", "country_code", "isp_name", DICH],
        ["results", "packet_loss_pct", "rtt_mean_ms", "results_all_lost"],
        "packet_loss_pct",
        "Sắp theo mất gói giảm dần: tìm probe kéo số liệu xấu đi. Lọc bằng filter Probe/Quốc gia/Nhà mạng.",
        formatting=loss_red,
    )
    return out


def ensure_chart(api: Api, name: str, ds_id: int, form: dict, qc: dict | None, desc: str) -> int:
    form = {**form, "datasource": f"{ds_id}__table"}
    body = {
        "slice_name": name,
        "viz_type": form["viz_type"],
        "datasource_id": ds_id,
        "datasource_type": "table",
        "params": json.dumps(form),
        "description": desc,
    }
    if qc:
        body["query_context"] = json.dumps(qc)
    existing = api.find("chart", "slice_name", name)
    if existing:
        api.call("PUT", f"/api/v1/chart/{existing['id']}", json=body)
        return existing["id"]
    return api.call("POST", "/api/v1/chart/", json=body)["id"]


def validate_chart(api: Api, qc: dict) -> tuple[bool, str]:
    try:
        res = api.call("POST", "/api/v1/chart/data", json=qc)["result"][0]
    except RuntimeError as exc:
        return False, str(exc)[:300]
    if res.get("error"):
        return False, res["error"][:300]
    return True, f"rows={res.get('rowcount')}"


# ---------------------------------------------------------------------------- dashboard
INTRO = {
    "overview": """## Chất lượng kết nối tới root server DNS
Mỗi probe RIPE Atlas ping tới **K-root** và **F-root** (IPv4 và IPv6) 4 phút/lần. Số liệu là **tổng trên khoảng thời
gian đang lọc** (giờ Việt Nam). **Mất gói** và **độ trễ** càng thấp càng tốt. Luôn nhìn kèm **số probe**: nơi ít probe thì
số liệu dễ dao động.""",
    "vn": """## Việt Nam
Probe đặt tại Việt Nam, gộp theo nhà mạng. **ISP** = nhà mạng cho người dùng (Viettel, VNPT, FPT, CMC…);
**Hosting/DC** = máy chủ, trung tâm dữ liệu. Nhiều nhà mạng chỉ có 1–2 probe: đừng kết luận chỉ từ một probe.""",
    "anomaly": """## Bất thường
Mỗi giờ, độ trễ và mất gói của từng quốc gia / nhà mạng được so với **mức bình thường của chính nó trong 7 ngày trước**.
Chỉ báo khi lệch rất mạnh (z ≥ 3,5) và đủ lớn (≥ 10 ms hoặc ≥ 5 điểm %). **Nhiều nơi bất thường cùng lúc** thường là sự cố
diện rộng; một nhóm chỉ có 1 probe có thể chỉ là sự cố của probe đó.""",
    "trace": """## Đường đi của gói tin
Traceroute (30 phút/lần) cho biết gói tin đi qua những **mạng (AS)** nào để tới root server. Đọc sơ đồ từ trái sang phải:
bước 1 là mạng của probe; dải càng dày, càng nhiều lần đo đi qua. **Tới được đích** thấp chưa chắc là lỗi: nhiều máy
chủ anycast không trả lời gói traceroute ở hop cuối.""",
    "ipv": """## IPv4 so với IPv6
Chỉ so trên **cặp đo công bằng**: cùng probe, cùng root server, hai lần đo cách nhau ≤ 2 phút.
Chênh lệch dương = IPv6 chậm hơn IPv4.""",
    "data": """## Chất lượng dữ liệu
Dữ liệu mới tới đâu, có thiếu giờ nào không, bao nhiêu lần đo bị loại. **Độ đầy đủ** là ước tính (số result / số kỳ
vọng), thường thấp hơn thực tế một chút. Số liệu trên dashboard được cache 5 phút.""",
}

NOTES = """## Đọc dashboard đúng cách
- **Probe set `dev-200-v2`:** 200 probe, gồm mọi probe Việt Nam đang hoạt động (42 probe, 20 ASN) và probe ở các châu
  lục khác. Chọn ở filter **Bộ probe**.
- **Nhà mạng** lấy theo ASN của probe (tên gọn từ PeeringDB, không có thì từ RIPEstat; Việt Nam viết tay).
  ISP = nhà mạng truy cập (Viettel, VNPT, FPT, CMC, MobiFone); Hosting/DC = VPS, trung tâm dữ liệu.
- Kết quả **chỉ phản ánh các probe và đích được quan sát** (K-root, F-root qua built-in ping). Không suy ra băng thông
  hay chất lượng toàn bộ Internet.
- Nhận định cấp quốc gia/toàn cầu phải xem kèm **số probe, số result và độ phủ**. Probe RIPE Atlas tập trung nhiều ở
  châu Âu và Bắc Mỹ.
- K-root và F-root là **anycast**: bản đồ là vị trí probe, không phải vị trí máy chủ đã trả lời.
- **Độ trễ p50/p95/p99** tính theo gói từ histogram, là giá trị xấp xỉ (sai số ≤ ~1,6%).
- Thời gian theo giờ **Việt Nam (Asia/Ho_Chi_Minh)**. Filter thời gian tương đối ("Last day") tính theo giờ server
  nên lệch 7 giờ: nên chọn khoảng tuyệt đối.
- Ngưỡng **xấu đi**, **bất thường** và SLO độ tươi là **cấu hình đề xuất**, chưa hiệu chỉnh trên lịch sử dài.
- **Bất thường** so mỗi giờ với mức nền 7 ngày trước của chính nhóm đó (robust z-score, cần ≥ 1 ngày lịch sử).
- **Traceroute** (built-in 5001/5004/6001/6004, 30 phút/lần): ASN của hop tra qua RIPEstat; hop timeout, IP private
  hay IXP không có ASN nên bị bỏ khỏi đường đi. Đường đi theo AS không cho biết thành phố.
- Định nghĩa từng chỉ số: `docs/metric-dictionary.md`. Đặc tả dashboard: `docs/dashboard-spec.md`.
"""

# Mọi thẻ số cùng kích thước (rộng 4/12, cao CARD_H) và cùng cỡ chữ (big()), để các con số cân đối với nhau.
CARD_H = 22

# Tab -> các hàng; mỗi hàng: ([(tên chart hoặc "md", độ rộng trên lưới 12 cột)], chiều cao).
TABS = [
    (
        "overview",
        "Tổng quan",
        [
            ([("md", 12)], 20),
            ([("Số probe đang đo", 4), ("Số quốc gia có probe", 4), ("Tỷ lệ có phản hồi (%)", 4)], CARD_H),
            ([("Tỷ lệ mất gói (%)", 4), ("Độ trễ trung bình (ms)", 4), ("Độ trễ p95 (ms)", 4)], CARD_H),
            ([("Bản đồ tỷ lệ mất gói theo quốc gia", 8), ("Quốc gia nhiều probe nhất", 4)], 64),
            ([("Độ trễ trung bình theo thời gian (ms)", 6), ("Tỷ lệ mất gói theo thời gian (%)", 6)], 54),
            ([("Độ trễ p95 theo thời gian (ms)", 6), ("Tỷ lệ có phản hồi theo thời gian (%)", 6)], 54),
            ([("Xếp hạng mạng (ASN) theo số lần đo", 12)], 60),
        ],
    ),
    (
        "vn",
        "Việt Nam",
        [
            ([("md", 12)], 18),
            ([("Số probe tại Việt Nam", 4), ("Số nhà mạng Việt Nam", 4), ("Tỷ lệ có phản hồi tại Việt Nam (%)", 4)], CARD_H),
            (
                [
                    ("Tỷ lệ mất gói tại Việt Nam (%)", 4),
                    ("Độ trễ trung bình tại Việt Nam (ms)", 4),
                    ("Độ trễ p95 tại Việt Nam (ms)", 4),
                ],
                CARD_H,
            ),
            ([("Độ trễ trung bình theo nhà mạng Việt Nam (ms)", 5), ("Bảng so sánh nhà mạng Việt Nam", 7)], 70),
            ([("Độ trễ theo ngày của các nhà mạng truy cập Việt Nam (ms)", 12)], 54),
            ([("Bất thường của nhà mạng Việt Nam", 12)], 56),
        ],
    ),
    (
        "anomaly",
        "Bất thường",
        [
            ([("md", 12)], 20),
            ([("Số bất thường theo giờ", 12)], 48),
            ([("Danh sách bất thường gần đây", 12)], 64),
            ([("Mất gói theo quốc gia và ngày (%)", 12)], 100),
            ([("Quốc gia / mạng xấu đi trong 3 giờ gần nhất", 12)], 56),
        ],
    ),
    (
        "trace",
        "Đường đi mạng",
        [
            ([("md", 12)], 20),
            ([("Đường đi qua các mạng (AS) từ Việt Nam tới root server", 12)], 100),
            ([("Đường đi phổ biến của từng nhà mạng Việt Nam", 12)], 64),
            ([("Traceroute theo quốc gia", 12)], 60),
        ],
    ),
    (
        "ipv",
        "IPv4 và IPv6",
        [
            ([("md", 12)], 16),
            ([("Độ trễ IPv4 và IPv6 trên cùng probe (ms)", 5), ("Chênh lệch độ trễ IPv6 − IPv4 theo ngày (ms)", 7)], 56),
            ([("So sánh IPv4 / IPv6 theo cặp đo", 12)], 30),
        ],
    ),
    (
        "data",
        "Chất lượng dữ liệu",
        [
            ([("md", 12)], 16),
            ([("Dữ liệu mới tới đâu", 12)], 34),
            ([("Độ đầy đủ dữ liệu (%)", 4), ("Tổng số lần đo", 4), ("Lần đo mất toàn bộ gói", 4)], CARD_H),
            ([("Độ đầy đủ dữ liệu theo ngày (%)", 12)], 50),
            ([("Tình trạng xử lý theo giờ", 12)], 60),
            ([("Chi tiết theo từng probe", 12)], 64),
        ],
    ),
    ("notes", "Hướng dẫn đọc", [([("md", 12)], 80)]),
]

# Màu cố định cho từng đích và chỉ số, giống nhau ở mọi chart.
LABEL_COLORS = {
    "K-root · IPv4": "#1F6FB2",
    "K-root · IPv6": "#7FB3E0",
    "F-root · IPv4": "#E07B1F",
    "F-root · IPv6": "#F2B880",
    "Độ trễ": "#E0A21F",
    "Mất gói": "#D64545",
    "Độ trễ IPv4 (ms)": "#1F6FB2",
    "Độ trễ IPv6 (ms)": "#7FB3E0",
}

DASHBOARD_CSS = """
.dashboard-markdown { font-size: 14px; line-height: 1.6; }
.dashboard-markdown h2 { font-size: 19px; margin: 0 0 6px; color: #0B4F6C; }
.dashboard-component-tabs .ant-tabs-tab-btn { font-size: 15px; font-weight: 600; }
.dashboard-component-chart-holder { border-radius: 8px; }
"""


def chart_tabs() -> dict[str, str]:
    """Tên chart -> id tab chứa nó."""
    return {name: f"TAB-{key}" for key, _, rows in TABS for items, _ in rows for name, _ in items if name != "md"}


def position(chart_ids: dict[str, int]) -> dict:
    pos = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["TABS-main"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": "Global Network Quality"}},
        "TABS-main": {"type": "TABS", "id": "TABS-main", "children": [], "parents": ["ROOT_ID"], "meta": {}},
    }
    for key, title, rows in TABS:
        tab_id = f"TAB-{key}"
        pos["TABS-main"]["children"].append(tab_id)
        pos[tab_id] = {
            "type": "TAB",
            "id": tab_id,
            "children": [],
            "parents": ["ROOT_ID", "TABS-main"],
            "meta": {"text": title, "defaultText": "Tab title", "placeholder": "Tab title"},
        }
        for i, (items, height) in enumerate(rows):
            row_id = f"ROW-{key}-{i}"
            pos[tab_id]["children"].append(row_id)
            parents = ["ROOT_ID", "TABS-main", tab_id]
            pos[row_id] = {
                "type": "ROW",
                "id": row_id,
                "children": [],
                "parents": parents,
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            for name, width in items:
                if name == "md":
                    cid = f"MARKDOWN-{key}"
                    meta = {"width": width, "height": height, "code": NOTES if key == "notes" else INTRO[key]}
                    pos[cid] = {"type": "MARKDOWN", "id": cid, "children": [], "parents": [*parents, row_id], "meta": meta}
                else:
                    cid = f"CHART-{chart_ids[name]}"
                    meta = {"chartId": chart_ids[name], "width": width, "height": height, "sliceName": name}
                    pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": [*parents, row_id], "meta": meta}
                pos[row_id]["children"].append(cid)
    return pos


def native_filters(ds: dict, chart_ds: dict[int, str], chart_tab: dict[int, str]) -> list[dict]:
    all_charts = sorted(chart_ds)

    def tabs(charts: list[int]) -> list[str]:
        return sorted({chart_tab[c] for c in charts})

    def scope(column: str, excluded_names: set[str] = frozenset()) -> tuple[list[int], list[int]]:
        inside = [c for c in all_charts if column in ds[chart_ds[c]]["columns"] and chart_ds[c] not in excluded_names]
        return inside, [c for c in all_charts if c not in inside]

    def select(fid, name, column, dataset, multi=True, default=None, required=False, excluded_ds=frozenset()):
        inside, excluded = scope(column, excluded_ds)
        f = {
            "id": fid,
            "name": name,
            "filterType": "filter_select",
            "type": "NATIVE_FILTER",
            "description": "",
            "targets": [{"datasetId": ds[dataset]["id"], "column": {"name": column}}],
            "controlValues": {
                "enableEmptyFilter": required,
                "defaultToFirstItem": False,
                "multiSelect": multi,
                "searchAllOptions": False,
                "inverseSelection": False,
            },
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": excluded},
            "chartsInScope": inside,
            "tabsInScope": tabs(inside),
            "defaultDataMask": {"filterState": {}, "extraFormData": {}},
        }
        if default is not None:
            f["defaultDataMask"] = {
                "filterState": {"value": [default]},
                "extraFormData": {"filters": [{"col": column, "op": "IN", "val": [default]}]},
            }
        return f

    # Danh sách mã phép đo chỉ có mã ping; traceroute dùng mã khác (5001...) nên áp vào sẽ ra bảng trống.
    traceroute = {"traceroute_path_hourly", "traceroute_as_link_hourly"}
    no_time = {"v_pipeline_status", "v_degraded_groups"}
    time_inside, time_excluded = scope(TIME_COL, no_time)
    return [
        select(
            "NATIVE_FILTER-cohort",
            "Bộ probe (chọn 1)",
            "probe_set_version",
            "quality_hourly_probe",
            multi=False,
            default=DEFAULT_COHORT,
            required=True,
        ),
        {
            "id": "NATIVE_FILTER-time",
            "name": "Khoảng thời gian (giờ VN)",
            "filterType": "filter_time",
            "type": "NATIVE_FILTER",
            "description": "Theo event_hour_local (Asia/Ho_Chi_Minh)",
            "targets": [{}],
            "controlValues": {},
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": time_excluded},
            "chartsInScope": time_inside,
            "tabsInScope": tabs(time_inside),
            "defaultDataMask": {"filterState": {"value": "No filter"}, "extraFormData": {"time_range": "No filter"}},
        },
        {
            "id": "NATIVE_FILTER-grain",
            "name": "Gộp theo (giờ / ngày / tuần)",
            "filterType": "filter_timegrain",
            "type": "NATIVE_FILTER",
            "description": "",
            "targets": [{"datasetId": ds["quality_hourly_probe"]["id"]}],
            "controlValues": {},
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": time_excluded},
            "chartsInScope": time_inside,
            "tabsInScope": tabs(time_inside),
            "defaultDataMask": {"filterState": {}, "extraFormData": {}},
        },
        select("NATIVE_FILTER-target", "Root server", "target", "quality_hourly_probe"),
        select("NATIVE_FILTER-af", "IPv4 / IPv6", "af", "quality_hourly_probe"),
        select("NATIVE_FILTER-msm", "Mã phép đo", "measurement_id", "quality_hourly_probe", excluded_ds=traceroute),
        select("NATIVE_FILTER-country", "Quốc gia (probe)", "country_code", "quality_hourly_probe"),
        select("NATIVE_FILTER-isp", "Nhà mạng", "isp_name", "quality_hourly_probe"),
        select("NATIVE_FILTER-asn", "ASN", "asn", "quality_hourly_probe"),
        select("NATIVE_FILTER-probe", "Probe", "probe_id", "quality_hourly_probe"),
    ]


def main() -> int:
    api = Api()
    db = api.find("database", "database_name", DB_NAME)
    if not db:
        raise SystemExit(f"Database {DB_NAME!r} not found; run superset-init first")
    ds = {name: ensure_dataset(api, db["id"], name, spec) for name, spec in DATASETS.items()}
    ds_by_id = {v["id"]: k for k, v in ds.items()}

    chart_ids, chart_ds, failures = {}, {}, []
    defs = charts(ds)
    placed = chart_tabs()
    names = [d[0] for d in defs]
    if set(names) != set(placed) or len(names) != len(set(names)):
        raise SystemExit(f"TABS và charts() không khớp: thiếu {set(names) - set(placed)}, thừa {set(placed) - set(names)}")
    for name, ds_id, form, qc, desc in defs:
        cid = ensure_chart(api, name, ds_id, form, qc, desc)
        chart_ids[name], chart_ds[cid] = cid, ds_by_id[ds_id]
        if qc:
            ok, info = validate_chart(api, qc)
            print(f"chart {cid:>3} {'OK  ' if ok else 'FAIL'} {name}: {info}")
            if not ok:
                failures.append(name)
        else:
            print(f"chart {cid:>3} (legacy plugin, kiểm tra bằng trình duyệt) {name}")

    meta = {
        "native_filter_configuration": native_filters(ds, chart_ds, {chart_ids[n]: placed[n] for n in names}),
        "cross_filters_enabled": True,
        "color_scheme": "supersetColors",
        "refresh_frequency": 0,
        "timed_refresh_immune_slices": [],
        "expanded_slices": {},
        "label_colors": LABEL_COLORS,
        "shared_label_colors": [],
        "color_scheme_domain": [],
        "default_filters": "{}",
        "chart_configuration": {},
        "global_chart_configuration": {"scope": {"rootPath": ["ROOT_ID"], "excluded": []}, "chartsInScope": sorted(chart_ds)},
    }
    body = {
        "dashboard_title": "Global Network Quality",
        "slug": SLUG,
        "published": True,
        "position_json": json.dumps(position(chart_ids)),
        "json_metadata": json.dumps(meta),
        "css": DASHBOARD_CSS,
    }
    existing = api.find("dashboard", "slug", SLUG)
    dash_id = (
        api.call("PUT", f"/api/v1/dashboard/{existing['id']}", json=body)["id"]
        if existing
        else api.call("POST", "/api/v1/dashboard/", json=body)["id"]
    )
    for cid in chart_ds:
        api.call("PUT", f"/api/v1/chart/{cid}", json={"dashboards": [dash_id]})
    # Chart của bản dashboard cũ (đã đổi tên hoặc bỏ) không còn trong layout: xóa để không còn chart mồ côi.
    for old in api.call("GET", f"/api/v1/dashboard/{dash_id}/charts")["result"]:
        if old["id"] not in chart_ds:
            api.call("DELETE", f"/api/v1/chart/{old['id']}")
            print(f"chart {old['id']:>3} removed (không còn trong dashboard): {old['slice_name']}")
    print(f"dashboard id={dash_id} url={BASE}/superset/dashboard/{SLUG}/ charts={len(chart_ids)}")

    export = api.s.get(f"{BASE}/api/v1/dashboard/export/?q={rison([dash_id])}")
    export.raise_for_status()
    out = PROJECT / "export" / "global_network_quality.zip"
    out.parent.mkdir(exist_ok=True)
    out.write_bytes(export.content)
    print(f"exported {out} ({len(export.content)} bytes)")
    if failures:
        print("FAILED charts:", failures)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
