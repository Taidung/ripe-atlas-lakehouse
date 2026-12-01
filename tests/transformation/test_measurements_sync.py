"""Danh sách measurement được khai báo ở hai nơi không dùng chung code được (image ingestion và macro dbt):
ingestion/settings.py::MEASUREMENTS và macro measurements() trong transformation/dbt/macros/common.sql. Test giữ hai
nơi khớp nhau (id, address family, target)."""

from __future__ import annotations

import re
from pathlib import Path

from ingestion.settings import MEASUREMENTS

MACROS = Path(__file__).resolve().parents[2] / "transformation" / "dbt" / "macros" / "common.sql"


def test_dbt_measurement_macro_matches_ingestion_settings():
    text = MACROS.read_text(encoding="utf-8")
    body = text[text.index("{% macro measurements() %}") : text.index("{% endmacro %}", text.index("{% macro measurements() %}"))]
    dbt = {int(m): (int(af), target) for m, af, target in re.findall(r"(\d+): \((\d), '([^']+)'\)", body)}
    assert dbt == {m: (s.af, s.target) for m, s in MEASUREMENTS.items()}
