"""Khoảng giờ [start, end) của lần chạy hourly, kể cả bù khoảng trống khi lịch bị gián đoạn (máy tắt, Airflow dừng).

Không import Airflow: test được độc lập (tests/orchestration).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

# Bù tối đa N giờ trong một lần chạy hourly; khoảng trống dài hơn dùng DAG ripe_atlas_backfill.
CATCHUP_MAX_HOURS = 48


def floor_hour(value: datetime) -> datetime:
    return value.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)


def hourly_range(anchor: datetime, prev_success: datetime | None, overlap_hours: int, max_hours: int = CATCHUP_MAX_HOURS):
    """-> (start, end) UTC, tròn giờ.

    - end = giờ tròn của mốc lần chạy (data_interval_end).
    - Bình thường: start = end - (overlap + 1) giờ (giờ vừa xong + overlap giờ tải chồng lấn cho dữ liệu đến muộn).
    - Lần chạy thành công trước đó kết thúc sớm hơn (máy tắt, scheduler dừng): start lùi về mốc đó trừ overlap giờ, để bù
      mọi giờ bị lỡ, nhưng không quá `max_hours` giờ trước end.
    Chạy lại giờ đã có là an toàn: ingestion bỏ bản ghi trùng (sha), Bronze chỉ chèn record_uid chưa có.
    """
    end = floor_hour(anchor)
    start = end - timedelta(hours=overlap_hours + 1)
    if prev_success is not None:
        start = min(start, floor_hour(prev_success) - timedelta(hours=overlap_hours))
    return max(start, end - timedelta(hours=max_hours)), end
