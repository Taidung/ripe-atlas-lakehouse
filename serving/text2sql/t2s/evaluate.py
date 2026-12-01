"""Đánh giá text-to-SQL bằng bộ câu hỏi có SQL đáp án (eval/questions.yaml), chấm theo KẾT QUẢ CHẠY.

  python -m t2s.evaluate                 # cả bộ, gọi Gemini
  python -m t2s.evaluate --ids q01,q12   # vài câu
  python -m t2s.evaluate --oracle        # dùng SQL đáp án làm "dự đoán": tự kiểm tra bộ chấm, không gọi Gemini

Một câu ĐÚNG khi:
- số dòng bằng nhau, và
- mỗi cột của kết quả đáp án khớp một cột khác nhau của kết quả dự đoán (so cả cột, bỏ qua tên cột và thứ tự cột; cột
  thừa được chấp nhận). Câu có `order: true` so cột theo đúng thứ tự dòng; còn lại so như tập hợp có lặp.
- Số được so sau khi làm tròn 4 chữ số có nghĩa (approx_percentile, cộng số thực có thể lệch ở chữ số cuối).
Câu `unanswerable: true` ĐÚNG khi hệ thống từ chối (không sinh SQL).
Thước đo phụ (nới lỏng): câu xếp hạng trả nhiều dòng hơn đáp án (vd top 10 khi hỏi "nào cao nhất") nhưng các dòng đầu
khớp đáp án; báo song song, không thay cho cách chấm chặt.
Kết quả ghi ra eval/results/<thời điểm>-<model>.md và .json.
"""

from __future__ import annotations

import argparse
import json
import time
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import yaml

from t2s.config import QUESTIONS, RESULTS_DIR, Settings
from t2s.db import QueryResult


# ---------------------------------------------------------------------------- so khớp kết quả
def norm(value: Any) -> Any:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int | float | Decimal):
        return f"{float(value):.4g}"
    if isinstance(value, datetime | date):
        return value.isoformat()
    return str(value)


def column_key(values: list[Any], ordered: bool) -> Any:
    normed = [norm(v) for v in values]
    return tuple(normed) if ordered else tuple(sorted(Counter(map(repr, normed)).items()))


def compare_top(gold: QueryResult, pred: QueryResult) -> bool:
    """Thước đo nới lỏng cho câu xếp hạng: dự đoán trả nhiều dòng hơn (vd top 10 khi hỏi "nào cao nhất") nhưng N dòng
    đầu khớp đáp án N dòng."""
    if len(pred.rows) <= len(gold.rows):
        return False
    return compare(gold, QueryResult(pred.columns, pred.rows[: len(gold.rows)], pred.elapsed_s), ordered=True)[0]


def compare(gold: QueryResult, pred: QueryResult, ordered: bool) -> tuple[bool, str]:
    if len(gold.rows) != len(pred.rows):
        return False, f"số dòng khác: đáp án {len(gold.rows)}, dự đoán {len(pred.rows)}"
    pred_cols = [column_key([r[i] for r in pred.rows], ordered) for i in range(len(pred.columns))]
    used: set[int] = set()
    for i, name in enumerate(gold.columns):
        key = column_key([r[i] for r in gold.rows], ordered)
        match = next((j for j, k in enumerate(pred_cols) if j not in used and k == key), None)
        if match is None:
            return False, f"không có cột nào khớp cột đáp án `{name}`" + (" (kể cả thứ tự dòng)" if ordered else "")
        used.add(match)
    return True, "khớp"


# ---------------------------------------------------------------------------- chạy
def run(args) -> int:
    from t2s.db import Trino
    from t2s.engine import Engine
    from t2s.sqlguard import check_sql

    settings = Settings.from_env()
    questions = yaml.safe_load(QUESTIONS.read_text(encoding="utf-8"))
    if args.ids:
        wanted = set(args.ids.split(","))
        questions = [q for q in questions if q["id"] in wanted]
    db = Trino(settings)
    tables = set(db.gold_columns())
    engine = None if args.oracle else Engine(settings, db=db)
    model = "oracle" if args.oracle else settings.gemini_model

    records = []
    for n, q in enumerate(questions, 1):
        rec: dict[str, Any] = {k: q.get(k) for k in ("id", "category", "level", "question")}
        rec["split"] = q.get("split", "dev")
        started = time.monotonic()
        top_ok = False
        try:
            if args.oracle:
                pred_sql = None if q.get("unanswerable") else check_sql(q["sql"], tables, settings.row_limit)
                pred = db.run(pred_sql) if pred_sql else None
                attempts, explanation, error, tokens = 1, "", None, 0
            else:
                ans = engine.ask(q["question"])
                pred_sql, pred = ans.sql, ans.result
                attempts, explanation, error, tokens = len(ans.attempts), ans.explanation, ans.error, ans.tokens
            if q.get("unanswerable"):
                ok, note = pred_sql is None, "từ chối đúng" if pred_sql is None else "lẽ ra phải từ chối"
            elif pred is None:
                ok, note = False, f"không chạy được: {error}"
            else:
                gold = db.run(check_sql(q["sql"], tables, settings.row_limit))
                ok, note = compare(gold, pred, bool(q.get("order")))
                top_ok = not ok and bool(q.get("order")) and compare_top(gold, pred)
                if top_ok:
                    note += f"; {len(gold.rows)} dòng đầu khớp đáp án"
        except Exception as exc:  # noqa: BLE001 - lỗi Gemini (hạn mức...) ghi nhận rồi chạy tiếp câu sau
            pred_sql, attempts, explanation, tokens = None, 0, "", 0
            ok, note = False, f"lỗi: {exc}"[:300]
        rec.update(
            correct=ok,
            correct_top=ok or top_ok,
            note=note,
            sql=pred_sql,
            attempts=attempts,
            explanation=explanation,
            tokens=tokens,
            seconds=round(time.monotonic() - started, 2),
        )
        records.append(rec)
        print(f"[{n}/{len(questions)}] {q['id']} {'ĐÚNG' if ok else 'SAI '} {note}", flush=True)
        if not args.oracle and n < len(questions):
            time.sleep(args.delay)  # giữ dưới hạn mức request/phút của gói free

    write_report(records, model, args.tag)
    return 0


def write_report(records: list[dict], model: str, tag: str | None = None) -> None:
    total = len(records)
    correct = sum(r["correct"] for r in records)
    correct_top = sum(r["correct_top"] for r in records)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    label = f"{model}-{tag}" if tag else model
    base = f"{RESULTS_DIR}/{stamp}-{label.replace('/', '_')}"  # không dùng with_suffix: tên model có dấu chấm

    def breakdown(key: str) -> list[str]:
        groups: dict[str, list[bool]] = {}
        for r in records:
            groups.setdefault(r[key] or "-", []).append(r["correct"])
        return [f"| {k} | {sum(v)}/{len(v)} | {100 * sum(v) / len(v):.0f}% |" for k, v in sorted(groups.items())]

    answered = [r for r in records if r["attempts"]]
    lines = [
        f"# Đánh giá text-to-SQL ({label}, {stamp})",
        "",
        f"- Độ chính xác theo kết quả chạy: **{correct}/{total} ({100 * correct / max(total, 1):.0f}%)**",
        f"- Nới lỏng cho câu xếp hạng (trả nhiều dòng hơn nhưng các dòng đầu khớp đáp án): {correct_top}/{total} "
        f"({100 * correct_top / max(total, 1):.0f}%)",
        f"- Câu cần sửa lỗi (> 1 lần sinh SQL): {sum(r['attempts'] > 1 for r in records)}",
        f"- Thời gian trung bình mỗi câu: {sum(r['seconds'] for r in records) / max(total, 1):.1f} s",
        f"- Token trung bình mỗi câu: {sum(r['tokens'] for r in answered) / max(len(answered), 1):.0f}",
        "",
        "| Tập | Đúng | Tỷ lệ |",
        "|---|---|---|",
        *breakdown("split"),
        "",
        "| Nhóm | Đúng | Tỷ lệ |",
        "|---|---|---|",
        *breakdown("category"),
        "",
        "| Độ khó | Đúng | Tỷ lệ |",
        "|---|---|---|",
        *breakdown("level"),
        "",
        "## Từng câu",
        "",
        "| Câu | Kết quả | Lần sinh | Ghi chú |",
        "|---|---|---|---|",
        *[f"| {r['id']} | {'đúng' if r['correct'] else 'sai'} | {r['attempts']} | {str(r['note']).replace('|', '/')} |" for r in records],
    ]
    Path(f"{base}.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    Path(f"{base}.json").write_text(json.dumps(records, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(f"Độ chính xác: {correct}/{total} (nới lỏng {correct_top}/{total}). Báo cáo: {base}.md")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m t2s.evaluate", description=__doc__.splitlines()[0])
    parser.add_argument("--ids", help="Chỉ chạy các câu này, phân tách bằng dấu phẩy")
    parser.add_argument("--oracle", action="store_true", help="Dùng SQL đáp án làm dự đoán (kiểm tra bộ chấm, không gọi Gemini)")
    parser.add_argument("--delay", type=float, default=6.0, help="Giây chờ giữa hai câu (hạn mức gói free)")
    parser.add_argument("--tag", help="Nhãn của lần chạy trong tên file kết quả, vd v2-guide")
    return run(parser.parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
