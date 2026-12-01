"""Chạy SQL trên Trino bằng user chỉ đọc (catalog `nessie`)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from t2s.config import Settings


@dataclass
class QueryResult:
    columns: list[str]
    rows: list[tuple[Any, ...]]
    elapsed_s: float


class Trino:
    def __init__(self, settings: Settings):
        import trino

        self.conn = trino.dbapi.connect(
            host=settings.trino_host,
            port=settings.trino_port,
            user=settings.trino_user,
            catalog="nessie",
            schema="gold",
            session_properties={"query_max_execution_time": settings.query_timeout},
        )

    def run(self, sql: str) -> QueryResult:
        import time

        started = time.monotonic()
        cur = self.conn.cursor()
        try:
            cur.execute(sql)
            rows = [tuple(r) for r in cur.fetchall()]
            columns = [d[0] for d in cur.description or []]
        finally:
            cur.close()
        return QueryResult(columns, rows, time.monotonic() - started)

    def gold_columns(self) -> dict[str, list[tuple[str, str]]]:
        """bảng Gold -> [(cột, kiểu)], bỏ cột kỹ thuật gold_run_id/gold_built_at."""
        res = self.run(
            "SELECT table_name, column_name, data_type FROM nessie.information_schema.columns "
            "WHERE table_schema = 'gold' AND column_name NOT IN ('gold_run_id', 'gold_built_at') "
            "ORDER BY table_name, ordinal_position"
        )
        tables: dict[str, list[tuple[str, str]]] = {}
        for table, column, dtype in res.rows:
            tables.setdefault(table, []).append((column, dtype))
        return tables
