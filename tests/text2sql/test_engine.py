"""Vòng tự sửa lỗi của text-to-SQL (t2s/engine.py), với LLM và Trino giả: không cần Gemini hay stack."""

from __future__ import annotations

from t2s.config import Settings
from t2s.db import QueryResult
from t2s.engine import Engine
from t2s.llm import LlmAnswer


class FakeLlm:
    def __init__(self, sqls):
        self.sqls, self.prompts = list(sqls), []

    def ask(self, system, prompt):
        self.prompts.append(prompt)
        return LlmAnswer(self.sqls.pop(0), "giải thích", "fake", 10, 5)


class FakeDb:
    def __init__(self, fail_on=()):
        self.fail_on, self.ran = fail_on, []

    def gold_columns(self):
        return {"quality_hourly_target": [("af", "integer"), ("packets_lost", "bigint")]}

    def run(self, sql):
        self.ran.append(sql)
        if any(s in sql for s in self.fail_on):
            raise RuntimeError("COLUMN_NOT_FOUND: Column 'loss' cannot be resolved")
        return QueryResult(["af"], [(4,)], 0.01)


SETTINGS = Settings("key", "fake", "localhost", 8081, "text2sql", max_attempts=3, row_limit=100, query_timeout="60s")


def test_retries_with_error_feedback_until_sql_runs():
    llm = FakeLlm(["DELETE FROM quality_hourly_target", "SELECT loss FROM quality_hourly_target", "SELECT af FROM quality_hourly_target"])
    ans = Engine(SETTINGS, llm=llm, db=FakeDb(fail_on=("loss",))).ask("Loss theo af?")
    assert ans.result.rows == [(4,)] and len(ans.attempts) == 3 and ans.error is None
    assert "nessie.gold.quality_hourly_target" in ans.sql and ans.sql.endswith("LIMIT 100")
    assert "SQL bị từ chối" in llm.prompts[1] and "COLUMN_NOT_FOUND" in llm.prompts[2]  # lỗi được gửi lại cho model
    assert ans.tokens == 45


def test_gives_up_after_max_attempts_and_refusal_stops_early():
    ans = Engine(SETTINGS, llm=FakeLlm(["SELECT loss FROM quality_hourly_target"] * 3), db=FakeDb(fail_on=("loss",))).ask("?")
    assert ans.sql is None and len(ans.attempts) == 3 and "COLUMN_NOT_FOUND" in ans.error
    refused = Engine(SETTINGS, llm=FakeLlm([""]), db=FakeDb()).ask("Băng thông?")
    assert refused.sql is None and len(refused.attempts) == 1 and "Không trả lời được" in refused.error
