"""Chọn biểu đồ cho kết quả text-to-SQL: không bao giờ vẽ cột mã số (af, asn...) như số đo."""

from datetime import date, datetime

from t2s.present import display, plan


def test_af_is_a_label_not_a_measure():
    p = plan(
        ["target", "af", "packet_loss_pct", "rtt_mean_ms"],
        [("f.root-servers.net", 4, 3.3, 22.9), ("f.root-servers.net", 6, 3.2, 22.1), ("k.root-servers.net", 4, 3.5, 47.5)],
    )
    assert p.kind == "bar"
    assert p.measures == ["packet_loss_pct", "rtt_mean_ms"]
    assert p.names == ["F-root · IPv4", "F-root · IPv6", "K-root · IPv4"]


def test_quality_measure_comes_before_sample_size():
    p = plan(["country_code", "probes", "packet_loss_pct"], [("UG", 3, 30.1), ("VN", 24, 15.0)])
    assert p.measures == ["packet_loss_pct", "probes"]


def test_time_series_split_by_group():
    d1, d2 = date(2026, 12, 1), date(2026, 12, 2)
    p = plan(["ictrl_dt", "isp_name", "rtt_mean_ms"], [(d1, "VNPT", 2.2), (d1, "Viettel", 17.9), (d2, "VNPT", 2.1), (d2, "Viettel", 17.8)])
    assert (p.kind, p.time, p.series) == ("line", "ictrl_dt", ["VNPT", "Viettel"])


def test_hour_preferred_over_day_and_constant_group_ignored():
    rows = [(date(2026, 12, 1), datetime(2026, 12, 1, h), 4, 40.0 + h) for h in range(3)]
    p = plan(["ictrl_dt", "event_hour_local", "af", "rtt_p95_ms"], rows)
    assert (p.kind, p.time, p.series) == ("line", "event_hour_local", [""])


def test_repeated_points_or_too_many_series_fall_back_to_table():
    t = datetime(2026, 12, 1)
    assert plan(["event_hour_local", "v_ms"], [(t, 1.0), (t, 2.0), (datetime(2026, 12, 2), 3.0)]).kind == "table"
    many = [(date(2026, 12, d), f"n{i}", 1.0) for d in (1, 2) for i in range(9)]
    assert plan(["ictrl_dt", "isp_name", "rtt_ms"], many).kind == "table"


def test_single_row_empty_and_text_only():
    assert plan(["probes_count"], [(2,)]).kind == "metrics"
    assert plan(["probes_count"], []).kind == "table"
    assert plan(["isp_name"], [("VNPT",), ("FPT",)]).kind == "table"


def test_null_values_do_not_break():
    p = plan(["country_code", "rtt_mean_ms"], [("CR", None), (None, 3.0)])
    assert (p.kind, p.names) == ("bar", ["CR", "(trống)"])


def test_display():
    assert [display("af", 6), display("asn", 7552), display("target", "example.com")] == ["IPv6", "AS7552", "example.com"]
