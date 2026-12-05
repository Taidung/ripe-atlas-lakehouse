"""window_bounds (ripe_atlas/operators.py) với context giống Airflow 3.4: giá trị prev_* là lazy_object_proxy.Proxy.

Máy test không cài Airflow: thay airflow.exceptions / airflow.sdk bằng module giả trước khi import operators.
"""

from __future__ import annotations

import importlib
import sys
import types
from datetime import datetime, timedelta, timezone

import lazy_object_proxy
import pytest

RUN = datetime(2026, 12, 5, 10, 5, tzinfo=timezone.utc)
H = timedelta(hours=1)


@pytest.fixture
def operators(monkeypatch):
    exceptions = types.ModuleType("airflow.exceptions")
    exceptions.AirflowException = type("AirflowException", (Exception,), {})
    exceptions.AirflowFailException = type("AirflowFailException", (Exception,), {})
    sdk = types.ModuleType("airflow.sdk")
    sdk.BaseOperator = type("BaseOperator", (), {"__init__": lambda self, **kwargs: None})
    airflow = types.ModuleType("airflow")
    airflow.exceptions, airflow.sdk = exceptions, sdk
    for name, module in {"airflow": airflow, "airflow.exceptions": exceptions, "airflow.sdk": sdk}.items():
        monkeypatch.setitem(sys.modules, name, module)
    monkeypatch.delitem(sys.modules, "ripe_atlas.operators", raising=False)
    monkeypatch.setenv("OVERLAP_HOURS", "3")
    return importlib.import_module("ripe_atlas.operators")


def context(prev_success):
    return {"data_interval_end": RUN, "prev_data_interval_end_success": lazy_object_proxy.Proxy(lambda: prev_success)}


def test_first_run_on_fresh_airflow_gets_proxy_wrapping_none(operators):
    # DB Airflow mới: chưa có lần thành công -> Proxy bọc None (proxy `is not None` vẫn True).
    assert operators.window_bounds(context(None)) == ("2026-12-05T06:00:00Z", "2026-12-05T10:00:00Z")


def test_proxy_wrapping_previous_success_backfills_gap(operators):
    assert operators.window_bounds(context(RUN - 13 * H)) == ("2026-12-04T18:00:00Z", "2026-12-05T10:00:00Z")


def test_missing_key_uses_normal_window(operators):
    assert operators.window_bounds({"data_interval_end": RUN}) == ("2026-12-05T06:00:00Z", "2026-12-05T10:00:00Z")
