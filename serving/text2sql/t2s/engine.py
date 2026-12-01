"""Câu hỏi -> SQL đã kiểm tra -> kết quả, có tự sửa lỗi.

Mỗi lần thử: Gemini sinh SQL -> sqlguard kiểm tra -> Trino chạy. SQL bị từ chối hoặc Trino báo lỗi thì thông điệp
lỗi được gửi lại cho Gemini cùng SQL cũ để viết lại, tối đa `max_attempts` lần. Kết quả 0 dòng không tính là lỗi.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from t2s.config import Settings
from t2s.context import system_prompt
from t2s.db import QueryResult, Trino
from t2s.llm import Gemini, LlmAnswer
from t2s.sqlguard import UnsafeSQL, check_sql, extract_sql


@dataclass
class Attempt:
    sql: str
    explanation: str
    error: str | None = None


@dataclass
class Answer:
    question: str
    attempts: list[Attempt] = field(default_factory=list)
    sql: str | None = None  # SQL đã chạy thành công (đã chuẩn hoá)
    result: QueryResult | None = None
    error: str | None = None
    elapsed_s: float = 0.0
    tokens: int = 0

    @property
    def explanation(self) -> str:
        return self.attempts[-1].explanation if self.attempts else ""


def retry_prompt(question: str, attempts: list[Attempt]) -> str:
    if not attempts:
        return f"Câu hỏi: {question}"
    history = "\n\n".join(f"Lần {i}:\n{a.sql}\nLỗi: {a.error}" for i, a in enumerate(attempts, 1))
    return f"Câu hỏi: {question}\n\nCác SQL trước đã lỗi, hãy sửa (giữ đúng ý câu hỏi):\n{history}"


class Engine:
    def __init__(self, settings: Settings | None = None, llm: Gemini | None = None, db: Trino | None = None):
        self.settings = settings or Settings.from_env()
        self.db = db or Trino(self.settings)
        self.llm = llm or Gemini(self.settings)
        self.tables = self.db.gold_columns()
        self.system = system_prompt(self.tables)

    def ask(self, question: str) -> Answer:
        started = time.monotonic()
        answer = Answer(question)
        for _ in range(self.settings.max_attempts):
            out: LlmAnswer = self.llm.ask(self.system, retry_prompt(question, answer.attempts))
            answer.tokens += (out.input_tokens or 0) + (out.output_tokens or 0)
            attempt = Attempt(extract_sql(out.sql), out.explanation)
            answer.attempts.append(attempt)
            if not attempt.sql:  # model nói không trả lời được bằng dữ liệu hiện có
                answer.error = "Không trả lời được bằng các bảng Gold hiện có"
                break
            try:
                sql = check_sql(attempt.sql, set(self.tables), self.settings.row_limit)
                answer.result = self.db.run(sql)
                answer.sql = sql
                answer.error = None
                break
            except UnsafeSQL as exc:
                attempt.error = f"SQL bị từ chối: {exc}"
            except Exception as exc:  # noqa: BLE001 - lỗi Trino (cú pháp, cột sai, timeout) gửi lại cho model
                attempt.error = f"Trino báo lỗi: {getattr(exc, 'message', None) or str(exc)}"[:800]
            answer.error = attempt.error
        answer.elapsed_s = time.monotonic() - started
        return answer
