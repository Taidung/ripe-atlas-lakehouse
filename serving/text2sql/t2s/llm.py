"""Gọi Gemini (google-genai), nhận JSON {sql, explanation}. Đổi model bằng GEMINI_MODEL.

temperature = 0 để cùng câu hỏi cho cùng SQL (dễ đánh giá lặp lại). HTTP 503 (model quá tải) được thử lại sau 5, 15,
30 giây; hết hạn mức (429), sai model (404) và lỗi khác được đổi thành LlmError có thông điệp dễ hiểu.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from t2s.config import Settings

ANSWER_SCHEMA = {
    "type": "object",
    "properties": {
        "sql": {"type": "string", "description": "Một câu SELECT Trino; rỗng nếu không trả lời được"},
        "explanation": {"type": "string", "description": "1-3 câu tiếng Việt: bảng, bộ lọc, cách tính, giả định"},
    },
    "required": ["sql", "explanation"],
}


class LlmError(RuntimeError):
    pass


@dataclass
class LlmAnswer:
    sql: str
    explanation: str
    model: str
    input_tokens: int | None = None
    output_tokens: int | None = None


class Gemini:
    def __init__(self, settings: Settings):
        if not settings.gemini_api_key:
            raise LlmError("Chưa có GEMINI_API_KEY: lấy key miễn phí tại https://aistudio.google.com/apikey rồi điền vào .env")
        from google import genai

        self.client = genai.Client(api_key=settings.gemini_api_key)
        self.model = settings.gemini_model

    def _generate(self, prompt: str, config, waits: tuple[float, ...] = (5, 15, 30)):
        """Gọi API; lỗi tạm thời thì chờ rồi thử lại: HTTP 500/503 (model quá tải, hay gặp ở gói free) và lỗi mạng
        (kết nối, SSL bị ngắt giữa chừng)."""
        import time

        from google.genai import errors

        for wait in (*waits, None):
            try:
                return self.client.models.generate_content(model=self.model, contents=prompt, config=config)
            except Exception as exc:
                # Lỗi mạng: OSError (ssl, socket) hoặc lỗi transport của thư viện HTTP (httpx/httpcore, tuỳ bản SDK).
                network = isinstance(exc, OSError) or type(exc).__module__.split(".")[0] in ("httpx", "httpx2", "httpcore")
                transient = network or isinstance(exc, errors.ServerError) and exc.code in (500, 503)
                if not transient or wait is None:
                    raise
                time.sleep(wait)

    def ask(self, system: str, prompt: str) -> LlmAnswer:
        from google.genai import errors, types

        config = types.GenerateContentConfig(
            system_instruction=system,
            temperature=0,
            response_mime_type="application/json",
            response_json_schema=ANSWER_SCHEMA,
        )
        try:
            resp = self._generate(prompt, config)
        except errors.ClientError as exc:
            if exc.code == 429:
                raise LlmError("Gemini báo hết hạn mức gói free (HTTP 429). Chờ một lúc rồi thử lại.") from exc
            if exc.code == 404:
                raise LlmError(f"Model {self.model!r} không tồn tại với key này; đổi GEMINI_MODEL (xem trang AI Studio).") from exc
            raise LlmError(f"Gemini từ chối yêu cầu (HTTP {exc.code}): {exc.message}") from exc
        except errors.APIError as exc:
            raise LlmError(f"Gemini lỗi (HTTP {exc.code}): {exc.message}") from exc
        try:
            data = json.loads(resp.text or "")
        except ValueError as exc:
            raise LlmError(f"Gemini không trả JSON hợp lệ: {(resp.text or '')[:200]}") from exc
        usage = resp.usage_metadata
        return LlmAnswer(
            sql=str(data.get("sql") or ""),
            explanation=str(data.get("explanation") or ""),
            model=self.model,
            input_tokens=getattr(usage, "prompt_token_count", None),
            output_tokens=getattr(usage, "candidates_token_count", None),
        )
