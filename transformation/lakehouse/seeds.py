"""Seed dbt dùng chung cho Gold, traceroute và crosscheck (ops.probe_set_member, ops.asn_info)."""

from __future__ import annotations

import csv
from collections import Counter

from lakehouse.common import DBT_DIR
from lakehouse.dbt_runner import dbt
from lakehouse.trino_db import Trino


def ensure_probe_set_seed(db: Trino) -> None:
    """Nạp seed probe_set_member và asn_info khi bảng chưa có hoặc khác file CSV, tránh nạp lại ở mỗi lần chạy theo
    giờ. So toàn bộ nội dung (multiset): đổi một probe mà tổng số dòng giữ nguyên vẫn bị phát hiện (~400 dòng)."""
    with (DBT_DIR / "seeds" / "probe_set_member.csv").open(encoding="utf-8") as f:
        expected = Counter((r["probe_set_version"], int(r["af"]), int(r["probe_id"])) for r in csv.DictReader(f))
    current = (
        Counter(tuple(r) for r in db.query("SELECT probe_set_version, af, probe_id FROM ops.probe_set_member"))
        if db.table_exists("ops.probe_set_member")
        else Counter()
    )
    if current != expected:
        run = dbt("seed", "probe_set_member", {})
        if not run.success:
            raise RuntimeError("dbt seed probe_set_member thất bại")
    # Tên nhà mạng theo ASN (~200 dòng, có thể sửa tay): nạp lại khi nội dung bảng khác file CSV. `dbt seed` nạp ô trống
    # thành NULL nên mọi ô trống đổi sang None trước khi so, nếu không bảng không bao giờ "khớp" và seed bị nạp lại mỗi giờ.
    # ASN trùng bị chặn ngay ở file, ở MỌI lần chạy: test dbt chỉ chạy khi nạp seed, mà bảng đã nạp bản trùng thì lần sau
    # "khớp" file và bước nạp (cùng test) bị bỏ qua. So theo multiset (Counter) để bảng có dòng trùng cũng bị nạp lại.
    with (DBT_DIR / "seeds" / "asn_info.csv").open(encoding="utf-8") as f:
        rows = [(int(r["asn"]), *(r[c] or None for c in ("as_holder", "isp_name", "isp_type"))) for r in csv.DictReader(f)]
    dup = sorted(a for a, n in Counter(r[0] for r in rows).items() if n > 1)
    if dup:
        raise RuntimeError(f"asn_info.csv có ASN trùng: {dup}; sửa file rồi chạy lại")
    wanted = Counter(rows)
    loaded = (
        Counter(tuple(r) for r in db.query("SELECT asn, as_holder, isp_name, isp_type FROM ops.asn_info"))
        if db.table_exists("ops.asn_info")
        else Counter()
    )
    if loaded != wanted:
        # build = seed + test (asn duy nhất, không NULL): ASN trùng sẽ nhân đôi fact khi join trong gold_cohort.
        run = dbt("build", "asn_info", {})
        if not run.success:
            raise RuntimeError(
                f"dbt build asn_info thất bại (seed hoặc test): {[n.name for n in run.nodes if n.status in ('error', 'fail')]}"
            )
