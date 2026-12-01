"""Kiểm tra SQL do LLM sinh ra TRƯỚC khi chạy: parse bằng sqlglot (dialect Trino), không so khớp chuỗi.

Cho phép: đúng một câu truy vấn (SELECT, có thể WITH / UNION), chỉ đọc bảng `nessie.gold.*` có trong danh sách cho
phép. Bảng viết thiếu catalog/schema được ghi đầy đủ thành `nessie.gold.<bảng>`. Thiếu LIMIT ở ngoài cùng thì thêm.
Lớp bảo vệ thứ hai nằm ở Trino: user `text2sql` chỉ có quyền đọc catalog `nessie` (serving/trino/rules.json).
"""

from __future__ import annotations

import sqlglot
from sqlglot import exp

CATALOG, SCHEMA = "nessie", "gold"
# Node ghi dữ liệu hoặc đổi cấu trúc: có ở bất kỳ đâu trong cây là từ chối.
FORBIDDEN = tuple(
    getattr(exp, name)
    for name in ("Insert", "Update", "Delete", "Merge", "Create", "Drop", "Alter", "TruncateTable", "Command", "Grant", "Use", "Set")
    if hasattr(exp, name)
)


class UnsafeSQL(ValueError):
    """SQL không được phép chạy; thông điệp (tiếng Việt) được gửi lại cho LLM để sửa."""


def check_sql(sql: str, allowed_tables: set[str], default_limit: int = 1000) -> str:
    """-> SQL đã chuẩn hoá (Trino) để chạy; ném UnsafeSQL nếu vi phạm."""
    text = (sql or "").strip().rstrip(";").strip()
    if not text:
        raise UnsafeSQL("SQL rỗng")
    try:
        statements = [s for s in sqlglot.parse(text, read="trino") if s is not None]
    except sqlglot.errors.ParseError as exc:
        raise UnsafeSQL(f"SQL không parse được theo cú pháp Trino: {str(exc)[:300]}") from exc
    if len(statements) != 1:
        raise UnsafeSQL(f"Chỉ được một câu lệnh, nhận {len(statements)}")
    tree = statements[0]
    if not isinstance(tree, exp.Query):
        raise UnsafeSQL(f"Chỉ cho phép truy vấn SELECT, nhận {type(tree).__name__}")
    bad = next(tree.find_all(*FORBIDDEN), None) if FORBIDDEN else None
    if bad is not None:
        raise UnsafeSQL(f"Không được dùng {type(bad).__name__} trong truy vấn")

    ctes = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
    for table in tree.find_all(exp.Table):
        name = table.name.lower()
        if not table.db and not table.catalog and name in ctes:
            continue  # tham chiếu tới CTE
        if table.catalog and table.catalog.lower() != CATALOG or table.db and table.db.lower() != SCHEMA:
            raise UnsafeSQL(f"Chỉ được đọc {CATALOG}.{SCHEMA}.*, không được đọc {table.sql('trino')}")
        if name not in allowed_tables:
            raise UnsafeSQL(f"Bảng {name} không tồn tại hoặc không được phép; bảng có: {', '.join(sorted(allowed_tables))}")
        table.set("db", exp.to_identifier(SCHEMA))
        table.set("catalog", exp.to_identifier(CATALOG))

    if not tree.args.get("limit"):
        tree = tree.limit(default_limit)
    return tree.sql(dialect="trino")


def extract_sql(text: str) -> str:
    """Bỏ code fence markdown (```sql ... ```) nếu model vẫn trả về kèm."""
    s = (text or "").strip()
    if s.startswith("```"):
        s = s.split("\n", 1)[1] if "\n" in s else ""
        s = s.rsplit("```", 1)[0]
    return s.strip()
