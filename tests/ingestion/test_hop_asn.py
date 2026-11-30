"""Tra ASN cho IP hop traceroute (ingestion/hop_asn.py): gom IP công khai, chỉ tra IP chưa có trong cache, giới hạn
số lần tra mỗi lệnh, ghi cache CSV mà Trino đọc được."""

from __future__ import annotations

import csv
import io
import json

from ingestion import hop_asn
from ingestion.settings import MEASUREMENTS
from ingestion.staging_store import StagingStore

TRACE = {
    "msm_id": 5001,
    "prb_id": 7400,
    "type": "traceroute",
    "result": [
        {"hop": 1, "result": [{"from": "192.168.1.1", "rtt": 0.6}, {"from": "192.168.1.1", "rtt": 0.8}]},
        {"hop": 2, "result": [{"from": "125.212.255.221", "rtt": 0.7}, {"x": "*"}]},
        {"hop": 3, "result": [{"x": "*"}, {"x": "*"}]},
        {"hop": 4, "result": [{"from": "2001:7fd::1", "rtt": 20.1}]},
        {"hop": 255, "error": "connect failed"},
    ],
}


def test_hop_ips_keeps_only_public_addresses():
    assert hop_asn.hop_ips(json.dumps(TRACE)) == {"125.212.255.221", "2001:7fd::1"}
    assert hop_asn.hop_ips("not json") == set()
    assert hop_asn.hop_ips(json.dumps({"result": "oops"})) == set()


def test_traceroute_measurements_use_their_own_staging_table():
    assert MEASUREMENTS[1001].results_table == "ping_result_raw"
    assert {MEASUREMENTS[m].results_table for m in (5001, 5004, 6001, 6004)} == {"traceroute_result_raw"}
    assert {MEASUREMENTS[m].target for m in (5001, 1001)} == {"k.root-servers.net"}


def fake_ripestat(calls):
    def ripestat(session, call, resource, attempts=4):
        calls.append((call, resource))
        if call == "network-info":
            return {"asns": ["7552"], "prefix": "125.212.0.0/16"} if resource.startswith("125.") else {"asns": [], "prefix": None}
        return {"holder": "VIETEL-AS-AP - Viettel Group"}

    return ripestat


def read_csv(store: StagingStore, name: str) -> list[dict[str, str]]:
    return list(csv.DictReader(io.StringIO(store.read_gzip_text(f"{store.root}/{name}"))))


def test_resolve_looks_up_only_missing_ips_and_caps_lookups(tmp_path, monkeypatch):
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(hop_asn, "ripestat", fake_ripestat(calls))
    store = StagingStore.local(str(tmp_path))

    stats = hop_asn.resolve_hop_asns(store, {"125.212.255.221", "2001:7fd::1", "10.0.0.1"}, max_lookups=1, concurrency=1)
    assert stats["looked_up"] == 1 and stats["deferred"] == 1  # IP private không tính, một IP để lần sau
    first = read_csv(store, hop_asn.IP_ASN)
    assert [r["ip"] for r in first] == ["125.212.255.221"] and first[0]["asn"] == "7552"
    assert read_csv(store, hop_asn.ASN_NAME)[0]["holder"] == "VIETEL-AS-AP - Viettel Group"

    calls.clear()
    stats = hop_asn.resolve_hop_asns(store, {"125.212.255.221", "2001:7fd::1"}, max_lookups=10, concurrency=1)
    assert calls == [("network-info", "2001:7fd::1")]  # IP đã có trong cache không tra lại; ASN đã có tên không tra lại
    rows = {r["ip"]: r for r in read_csv(store, hop_asn.IP_ASN)}
    assert rows["2001:7fd::1"]["asn"] == ""  # không ASN vẫn ghi để không tra lại mãi
    assert stats["cache_ips"] == 2 and stats["without_asn"] == 1
