"""Bộ chấm execution accuracy (t2s/evaluate.py) và bộ câu hỏi đánh giá."""

from __future__ import annotations

from datetime import date

import yaml

from t2s.config import QUESTIONS
from t2s.context import load_examples
from t2s.db import QueryResult
from t2s.evaluate import compare


def qr(columns, rows):
    return QueryResult(columns, rows, 0.0)


def test_ignores_column_names_order_and_extra_columns():
    gold = qr(["isp", "rtt"], [("VNPT", 2.46679), ("Viettel", 21.1)])
    pred = qr(["probes", "rtt_mean", "isp_name"], [(3, 21.10001, "Viettel"), (5, 2.466790001, "VNPT")])
    assert compare(gold, pred, ordered=False)[0]


def test_ordered_questions_check_row_order():
    gold = qr(["isp"], [("VNPT",), ("Viettel",)])
    assert compare(gold, qr(["isp"], [("VNPT",), ("Viettel",)]), ordered=True)[0]
    assert not compare(gold, qr(["isp"], [("Viettel",), ("VNPT",)]), ordered=True)[0]


def test_detects_wrong_values_and_row_counts():
    gold = qr(["loss"], [(5.43,)])
    assert not compare(gold, qr(["loss"], [(0.0543,)]), ordered=False)[0]  # tỷ lệ thay vì phần trăm
    assert not compare(gold, qr(["loss"], [(5.43,), (1.0,)]), ordered=False)[0]
    assert compare(qr(["d"], [(date(2026, 11, 26),)]), qr(["x"], [(date(2026, 11, 26),)]), ordered=True)[0]


def test_question_set_is_well_formed_and_disjoint_from_prompt_examples():
    questions = yaml.safe_load(QUESTIONS.read_text(encoding="utf-8"))
    ids = [q["id"] for q in questions]
    assert len(ids) == len(set(ids)) >= 30
    assert {q.get("split", "dev") for q in questions} == {"dev", "holdout"}
    for q in questions:
        assert q["question"].strip() and (q.get("unanswerable") or "nessie.gold." in q["sql"])
    example_sql = {" ".join(sql.split()) for _, sql in load_examples()}
    assert not example_sql & {" ".join(q.get("sql", "").split()) for q in questions}


def test_lenient_top_k_accepts_longer_ranking_with_matching_head():
    from t2s.evaluate import compare_top

    gold = qr(["isp", "loss"], [("CMC Telecom", 27.3)])
    pred = qr(["isp", "probes", "loss"], [("CMC Telecom", 1, 27.3), ("VNPT", 4, 1.0)])
    assert not compare(gold, pred, ordered=True)[0] and compare_top(gold, pred)
    assert not compare_top(gold, qr(["isp", "loss"], [("VNPT", 1.0), ("CMC Telecom", 27.3)]))
