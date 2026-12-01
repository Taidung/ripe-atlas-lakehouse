"""Bộ kiểm tra SQL của text-to-SQL (serving/text2sql/t2s/sqlguard.py): chỉ một câu SELECT, chỉ bảng nessie.gold
được phép, tự ghi đủ tên bảng và thêm LIMIT."""

from __future__ import annotations

import pytest

from t2s.sqlguard import UnsafeSQL, check_sql, extract_sql

TABLES = {"quality_hourly_target", "quality_hourly_probe"}


def test_qualifies_tables_and_adds_limit():
    out = check_sql("SELECT count(*) FROM quality_hourly_target", TABLES, default_limit=50)
    assert "nessie.gold.quality_hourly_target" in out and out.endswith("LIMIT 50")


def test_keeps_existing_limit_and_allows_cte_and_union():
    sql = """WITH v AS (SELECT probe_id FROM nessie.gold.quality_hourly_probe WHERE country_code = 'VN')
             SELECT probe_id FROM v UNION ALL SELECT probe_id FROM gold.quality_hourly_probe LIMIT 5"""
    out = check_sql(sql, TABLES)
    assert out.count("LIMIT") == 1 and "nessie.gold.quality_hourly_probe" in out


@pytest.mark.parametrize(
    "sql, reason",
    [
        ("DELETE FROM nessie.gold.quality_hourly_target", "SELECT"),
        ("DROP TABLE nessie.gold.quality_hourly_target", "SELECT"),
        ("SELECT 1; SELECT 2", "một câu"),
        ("SELECT * FROM nessie.ops.partition_status", "nessie.gold"),
        ("SELECT * FROM lakehouse.gold.quality_hourly_target", "nessie.gold"),
        ("SELECT * FROM nessie.gold.secret_table", "không tồn tại"),
        ("SELECT * FROM nessie.information_schema.columns", "nessie.gold"),
        ("SELECT FROM WHERE", "parse"),
        ("", "rỗng"),
    ],
)
def test_rejects_unsafe_or_unknown(sql, reason):
    with pytest.raises(UnsafeSQL, match=reason):
        check_sql(sql, TABLES)


def test_extract_sql_strips_markdown_fence():
    assert extract_sql("```sql\nSELECT 1\n```") == "SELECT 1"
    assert extract_sql("  SELECT 2 ") == "SELECT 2"
