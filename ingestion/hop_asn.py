"""Tra ASN cho IP các hop traceroute (dữ liệu tham chiếu, không thuộc luồng manifest).

Kết quả traceroute của RIPE Atlas chỉ có địa chỉ IP từng hop, không có ASN. Lệnh ingestion có traceroute gom IP hop
công khai (is_global) đã thấy, tra những IP chưa có trong cache qua RIPEstat rồi ghi lại cache trên staging:

  s3://staging/ripe_atlas/ref_ip_asn/ip_asn.csv.gz      ip, asn, prefix, looked_up_at   (network-info)
  s3://staging/ripe_atlas/ref_asn_name/asn_name.csv.gz  asn, holder, looked_up_at       (as-overview)

Trino đọc hai file qua bảng ngoài CSV của catalog `staging` (transformation/sql/ops.sql); Silver dựng
silver.dim_ip_asn từ đó. IP không có ASN (không được quảng bá) vẫn được ghi với asn rỗng để không tra lại mãi.
Mỗi lệnh tra tối đa HOP_ASN_MAX_LOOKUPS IP mới (mặc định 3000), phần còn lại để lần chạy sau. Ghi đè cả file: các
lệnh ingestion chạy tuần tự (pool `atlas_api` 1 slot), nên không có hai lệnh cùng ghi.
"""

from __future__ import annotations

import csv
import io
import ipaddress
import json
import os
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

from ingestion.logs import log_event
from ingestion.staging_store import StagingStore

RIPESTAT = "https://stat.ripe.net/data"
SOURCE_APP = "ripe-atlas-lakehouse"
IP_ASN = "ref_ip_asn/ip_asn.csv.gz"
ASN_NAME = "ref_asn_name/asn_name.csv.gz"
IP_ASN_COLUMNS = ["ip", "asn", "prefix", "looked_up_at"]
ASN_NAME_COLUMNS = ["asn", "holder", "looked_up_at"]


def is_public(ip: str) -> bool:
    try:
        return ipaddress.ip_address(ip).is_global
    except ValueError:
        return False


def hop_ips(raw_json: str) -> set[str]:
    """IP công khai của mọi reply trong mọi hop của một result traceroute (rỗng nếu không parse được)."""
    try:
        doc = json.loads(raw_json)
        hops = doc.get("result") or []
        return {
            r["from"]
            for hop in hops
            if isinstance(hop, dict)
            for r in (hop.get("result") or [])
            if isinstance(r, dict) and isinstance(r.get("from"), str) and is_public(r["from"])
        }
    except (ValueError, AttributeError, TypeError):
        return set()


# ---------------------------------------------------------------------------- cache CSV
def read_cache(store: StagingStore, name: str, key: str) -> dict[str, dict[str, str]]:
    path = f"{store.root}/{name}"
    if not store.fs.exists(path):
        return {}
    return {row[key]: row for row in csv.DictReader(io.StringIO(store.read_gzip_text(path)))}


def write_cache(store: StagingStore, name: str, columns: list[str], rows: Iterable[dict[str, str]]) -> None:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, lineterminator="\n", quoting=csv.QUOTE_ALL)
    writer.writeheader()
    writer.writerows(sorted(rows, key=lambda r: r[columns[0]]))
    store.write_gzip_text(f"{store.root}/{name}", buf.getvalue())


# ---------------------------------------------------------------------------- RIPEstat
def ripestat(session: requests.Session, call: str, resource: str, attempts: int = 4) -> dict:
    url = f"{RIPESTAT}/{call}/data.json"
    for attempt in range(attempts):
        try:
            resp = session.get(url, params={"resource": resource, "sourceapp": SOURCE_APP}, timeout=30)
            if resp.status_code == 200:
                return resp.json().get("data") or {}
            if resp.status_code not in (429, 500, 502, 503, 504):
                raise RuntimeError(f"RIPEstat {call} {resource}: HTTP {resp.status_code}")
        except (requests.ConnectionError, requests.Timeout):
            if attempt == attempts - 1:
                raise
        time.sleep(min(2**attempt, 30))
    raise RuntimeError(f"RIPEstat {call} {resource}: hết số lần thử")


def resolve_hop_asns(store: StagingStore, ips: set[str], max_lookups: int | None = None, concurrency: int = 4) -> dict[str, int]:
    max_lookups = max_lookups if max_lookups is not None else int(os.environ.get("HOP_ASN_MAX_LOOKUPS", "3000"))
    cache = read_cache(store, IP_ASN, "ip")
    names = read_cache(store, ASN_NAME, "asn")
    missing = sorted(ip for ip in ips if ip not in cache and is_public(ip))
    todo = missing[:max_lookups]
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    session = requests.Session()
    session.headers["User-Agent"] = f"{SOURCE_APP} ingestion"

    def network_info(ip: str) -> dict[str, str]:
        data = ripestat(session, "network-info", ip)
        asns = data.get("asns") or []
        return {"ip": ip, "asn": str(asns[0]) if asns else "", "prefix": data.get("prefix") or "", "looked_up_at": now}

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        looked_up = list(pool.map(network_info, todo))
    cache.update({r["ip"]: r for r in looked_up})

    new_asns = sorted({r["asn"] for r in cache.values() if r["asn"]} - set(names))

    def holder(asn: str) -> dict[str, str]:
        return {"asn": asn, "holder": ripestat(session, "as-overview", f"AS{asn}").get("holder") or "", "looked_up_at": now}

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        names.update({r["asn"]: r for r in pool.map(holder, new_asns)})

    if looked_up:
        write_cache(store, IP_ASN, IP_ASN_COLUMNS, cache.values())
    if new_asns:
        write_cache(store, ASN_NAME, ASN_NAME_COLUMNS, names.values())
    stats = {
        "hop_ips_seen": len(ips),
        "looked_up": len(looked_up),
        "deferred": len(missing) - len(todo),
        "without_asn": sum(1 for r in looked_up if not r["asn"]),
        "new_asn_names": len(new_asns),
        "cache_ips": len(cache),
        "cache_asns": len(names),
    }
    log_event("ingest", "hop_asn_resolved", **stats)
    return stats
