"""Cấu hình đọc từ biến môi trường (docker-compose truyền vào; chạy local thì export trước)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# serving/text2sql/t2s/config.py -> gốc repo. Image giữ nguyên bố cục thư mục của repo dưới /app.
REPO_ROOT = Path(os.environ.get("T2S_ROOT", Path(__file__).resolve().parents[3]))
GUIDE = REPO_ROOT / "serving" / "text2sql" / "guide.md"
METRICS = REPO_ROOT / "config" / "metrics.json"
EXAMPLES = REPO_ROOT / "docs" / "sql-examples.md"
QUESTIONS = REPO_ROOT / "serving" / "text2sql" / "eval" / "questions.yaml"
RESULTS_DIR = REPO_ROOT / "serving" / "text2sql" / "eval" / "results"


@dataclass(frozen=True)
class Settings:
    gemini_api_key: str
    gemini_model: str
    trino_host: str
    trino_port: int
    trino_user: str
    max_attempts: int  # số lần sinh SQL tối đa cho một câu hỏi (lần đầu + sửa lỗi)
    row_limit: int  # LIMIT tự thêm khi SQL không có
    query_timeout: str  # query_max_execution_time của Trino

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            gemini_api_key=os.environ.get("GEMINI_API_KEY", "").strip(),
            gemini_model=os.environ.get("GEMINI_MODEL", "").strip() or "gemini-3.5-flash-lite",
            trino_host=os.environ.get("TRINO_HOST", "localhost"),
            trino_port=int(os.environ.get("TRINO_PORT", "8081")),
            trino_user=os.environ.get("TRINO_USER", "text2sql"),
            max_attempts=int(os.environ.get("T2S_MAX_ATTEMPTS", "3")),
            row_limit=int(os.environ.get("T2S_ROW_LIMIT", "1000")),
            query_timeout=os.environ.get("T2S_QUERY_TIMEOUT", "60s"),
        )
