"""Khoảng giờ của lần chạy hourly và bù khoảng trống (orchestration/airflow/dags/ripe_atlas/windows.py)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from ripe_atlas.windows import hourly_range

RUN = datetime(2026, 12, 5, 10, 5, tzinfo=timezone.utc)  # lịch "5 * * * *"
H = timedelta(hours=1)


def test_normal_run_covers_last_hour_plus_overlap():
    start, end = hourly_range(RUN, RUN - H, overlap_hours=3)
    assert end == datetime(2026, 12, 5, 10, tzinfo=timezone.utc) and start == end - 4 * H


def test_first_run_without_previous_success():
    start, end = hourly_range(RUN, None, overlap_hours=3)
    assert end - start == 4 * H


def test_gap_after_machine_was_off_is_backfilled_from_last_success():
    # Lần thành công cuối lúc 21:05 hôm trước (máy tắt cả đêm và sáng): bù từ 21:00 - 3 giờ overlap = 18:00.
    start, end = hourly_range(RUN, RUN - 13 * H, overlap_hours=3)
    assert start == datetime(2026, 12, 4, 18, tzinfo=timezone.utc) and end - start == 16 * H


def test_gap_is_capped():
    start, end = hourly_range(RUN, RUN - 10 * 24 * H, overlap_hours=3, max_hours=48)
    assert end - start == 48 * H
