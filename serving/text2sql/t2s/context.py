"""Ngữ cảnh gửi cho LLM, dựng từ chính tài liệu của repo để không lệch với pipeline:
- guide.md: quy tắc nghiệp vụ viết tay (cohort, giờ VN, tính tỷ lệ từ tổng, chọn bảng);
- schema thật của `nessie.gold` (information_schema của Trino, lúc khởi động);
- biểu thức metric chuẩn từ config/metrics.json (cùng file Superset dùng);
- câu hỏi mẫu kèm SQL lấy từ docs/sql-examples.md (mục Gold).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from t2s.config import EXAMPLES, GUIDE, METRICS

# Nhóm metric trong config/metrics.json -> bảng áp dụng.
METRIC_TABLES = {
    "quality": "quality_hourly_target / _country / _asn / _probe",
    "histogram": "rtt_histogram_hourly",
    "paired": "ipv4_ipv6_paired_hourly",
    "coverage": "coverage_hourly",
}


def schema_text(tables: dict[str, list[tuple[str, str]]]) -> str:
    return "\n".join(f"- nessie.gold.{t}({', '.join(f'{c} {d}' for c, d in cols)})" for t, cols in sorted(tables.items()))


def metrics_text(path: Path = METRICS) -> str:
    doc = json.loads(path.read_text(encoding="utf-8"))
    lines = []
    for group, metrics in doc.items():
        if group.startswith("_"):
            continue
        lines.append(f"Bảng {METRIC_TABLES.get(group, group)}:")
        lines += [f"- {m['label']}: {m['expression']}" for m in metrics.values()]
    return "\n".join(lines)


def load_examples(path: Path = EXAMPLES) -> list[tuple[str, str]]:
    """(mô tả, SQL) cho mọi khối ```sql trong mục "## Gold" của docs/sql-examples.md; mô tả = đoạn văn ngay trên khối."""
    text = path.read_text(encoding="utf-8")
    match = re.search(r"^## Gold\s*$(.*?)(?=^## |\Z)", text, flags=re.M | re.S)
    section = match.group(1) if match else ""
    examples = []
    for m in re.finditer(r"((?:^(?!```)[^\n]+\n)+)\s*```sql\n(.*?)```", section, flags=re.M | re.S):
        lines = [ln.strip() for ln in m.group(1).strip().splitlines() if ln.strip() and not ln.strip().startswith("-")]
        description = lines[-1].rstrip(":") if lines else ""
        if description:
            examples.append((description, m.group(2).strip()))
    return examples


def system_prompt(tables: dict[str, list[tuple[str, str]]]) -> str:
    examples = "\n\n".join(f"Câu hỏi: {q}\nSQL:\n{sql}" for q, sql in load_examples())
    return (
        "Bạn là trợ lý phân tích dữ liệu, chuyển câu hỏi (tiếng Việt hoặc tiếng Anh) thành MỘT câu SQL Trino chạy trên "
        "các mart Gold của dự án RIPE Atlas Lakehouse.\n\n"
        f"{GUIDE.read_text(encoding='utf-8')}\n\n"
        f"## Schema (nessie.gold)\n{schema_text(tables)}\n\n"
        f"## Metric (biểu thức chuẩn, dùng sau GROUP BY)\n{metrics_text()}\n\n"
        f"## Ví dụ\n{examples}\n"
    )
