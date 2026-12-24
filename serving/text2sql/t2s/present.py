"""Chọn cách hiển thị một bảng kết quả bất kỳ: thẻ số, đường theo thời gian, cột ngang hoặc chỉ bảng.

SQL do mô hình sinh nên tên và thứ tự cột không biết trước. Mã số (af, asn, measurement_id...) là số nhưng chỉ dùng để
phân nhóm: đem vẽ thành chiều cao cột thì biểu đồ vô nghĩa. Không phụ thuộc Streamlit/pandas để test được riêng.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

MAX_SERIES = 8  # số màu phân biệt được trên một biểu đồ
MAX_BARS = 30

# Cột số nhưng là mã/nhãn, không phải số đo.
CODE_COLUMN = re.compile(r"^(af|step|hour|gio|day|month|week|.*_id|(.*_)?asn)$")
# Số đo được ưu tiên vẽ trước cỡ mẫu (số probe, số lượt...).
QUALITY_COLUMN = re.compile(r"rtt|loss|pct|percent|rate|ratio|_ms$|^p\d\d|robust_z|^value$|delay")

LABELS = {
    "target": "Đích",
    "af": "IP",
    "ictrl_dt": "Ngày",
    "event_hour_local": "Giờ (VN)",
    "event_hour_utc": "Giờ (UTC)",
    "country_code": "Quốc gia",
    "isp_name": "Nhà mạng",
    "isp_type": "Loại mạng",
    "group_name": "Nhóm",
    "source_as_name": "Nhà mạng nguồn",
    "as_path_names": "Đường đi qua các mạng",
    "asn": "ASN",
    "probe_id": "Probe",
    "measurement_id": "Mã phép đo",
    "metric": "Chỉ số",
    "severity": "Mức độ",
    "value": "Giá trị",
    "baseline_median": "Mức nền",
    "robust_z": "Mức lệch (z)",
    "packet_loss_pct": "Mất gói (%)",
    "loss_pct": "Mất gói (%)",
    "rtt_mean_ms": "RTT trung bình (ms)",
    "rtt_p50_ms": "RTT p50 (ms)",
    "rtt_p95_ms": "RTT p95 (ms)",
    "rtt_p99_ms": "RTT p99 (ms)",
    "completeness_pct": "Độ đầy đủ (%)",
    "probes": "Số probe",
    "probes_observed": "Số probe",
    "probes_count": "Số probe",
    "probe_count": "Số probe",
    "results": "Số lượt đo",
    "results_total": "Số lượt đo",
    "total_results": "Số lượt đo",
    "results_total_raw": "Số lượt nhận được",
    "expected_results": "Số lượt kỳ vọng",
    "packets_sent": "Số gói gửi",
    "packets_lost": "Số gói mất",
    "replies": "Số phản hồi",
    "rtt_count": "Số phản hồi",
    "traces": "Số traceroute",
    "total_traces": "Số traceroute",
    "traces_dst_responded": "Số lượt tới đích",
    "dst_responded_traces": "Số lượt tới đích",
    "dst_responded_pct": "Tới đích (%)",
    "success_rate_pct": "Tới đích (%)",
    "reach_rate_pct": "Tới đích (%)",
    "dst_rtt_ms": "RTT tới đích (ms)",
}


@dataclass
class Plan:
    kind: str  # "metrics" | "line" | "bar" | "table"
    measures: list[str] = field(default_factory=list)
    time: str | None = None
    names: list[str] = field(default_factory=list)  # nhãn của từng dòng, cùng thứ tự với rows
    series: list[str] = field(default_factory=list)  # nhãn khác nhau, theo thứ tự xuất hiện


def label(column: str) -> str:
    return LABELS.get(column.lower(), column)


def is_code(column: str) -> bool:
    return bool(CODE_COLUMN.match(column.lower()))


def display(column: str, value: Any) -> str:
    """Giá trị phân nhóm dưới dạng người đọc hiểu: af 4 -> IPv4, k.root-servers.net -> K-root."""
    if value is None:
        return "(trống)"
    name = column.lower()
    if name == "af":
        return f"IPv{value}"
    if name == "target":
        return re.sub(r"^(\w)\.root-servers\.net$", lambda m: f"{m.group(1).upper()}-root", str(value))
    if name.endswith("asn"):
        return f"AS{value}"
    return str(value)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)


def plan(columns: list[str], rows: list[tuple]) -> Plan:
    if not rows or len(set(columns)) != len(columns):
        return Plan("table")
    values = {c: [r[i] for r in rows] for i, c in enumerate(columns)}
    known = {c: [v for v in vs if v is not None] for c, vs in values.items()}
    numeric = [c for c in columns if known[c] and all(_is_number(v) for v in known[c]) and not is_code(c)]
    measures = sorted(numeric, key=lambda c: not QUALITY_COLUMN.search(c.lower()))  # sorted giữ thứ tự gốc trong từng nhóm
    if len(rows) == 1:
        return Plan("metrics", measures) if measures and len(columns) <= 6 else Plan("table")
    if not measures:
        return Plan("table")

    times = [c for c in columns if known[c] and all(isinstance(v, date) for v in known[c]) and len(set(known[c])) > 1]
    # Có cả ngày lẫn giờ thì dùng giờ.
    time = next((c for c in times if isinstance(known[c][0], datetime)), times[0] if times else None)
    groups = [c for c in columns if c not in numeric and not all(isinstance(v, date) for v in known[c])]
    varying = [c for c in groups if len(set(values[c])) > 1]
    names = [" · ".join(display(c, values[c][i]) for c in varying) for i in range(len(rows))]
    series = list(dict.fromkeys(names))

    if time:
        points = set(zip(values[time], names, strict=True))
        if len(series) <= MAX_SERIES and len(points) == len(rows) and None not in values[time]:
            return Plan("line", measures, time, names, series)
        return Plan("table")
    if varying and len(rows) <= MAX_BARS and len(series) == len(rows):
        return Plan("bar", measures, None, names, series)
    return Plan("table")
