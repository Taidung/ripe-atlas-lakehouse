# Compatibility matrix

Phiên bản đang dùng, cập nhật 2026-12-05. Image ngoài được pin theo digest (trừ nhóm monitoring pin theo tag); thư viện
Python pin chính xác trong `pyproject.toml` / `uv.lock`.

Quy ước trạng thái:
- **Đã kiểm chứng**: có lệnh và kết quả chạy thật (`docs/test-report.md`).
- **Đang chạy**: chạy trong Compose, chưa có phép thử riêng ngoài việc pipeline hoạt động.

## Service trong Compose

| Thành phần | Phiên bản | Image | Trạng thái |
|---|---|---|---|
| SeaweedFS (`weed server`: master, volume, filer, S3) | 4.53 | `chrislusf/seaweedfs@sha256:ccad23e1…` | Đã kiểm chứng: 4 identity S3 phân quyền, bucket `staging`, `warehouse` |
| Nessie (version store JDBC2) | 0.108.8 | `ghcr.io/projectnessie/nessie:0.108.8@sha256:aee5e959…` | Đã kiểm chứng: Trino ghi (`lakehouse`) và đọc (`nessie`) cùng snapshot; nhánh `dqtest` |
| Postgres (Nessie, Superset, Airflow; mỗi service một container) | 16-alpine | `postgres:16-alpine@sha256:aa6cb33c…` | Đang chạy |
| Trino | 484 | `trinodb/trino:484@sha256:2704eb53…`, `mem_limit` 4 GB, heap 65% | Đã kiểm chứng: Iceberg connector `catalog.type=nessie` (ghi + đọc, `MERGE`, `FOR VERSION AS OF`), Hive connector metastore file đọc `.jsonl.gz` staging, `register_partition`, phân quyền file, `approx_percentile(x, w, p)` |
| Superset | 6.1.0 | `apache/superset:6.1.0@sha256:16b50bbe…` + `psycopg2-binary==2.9.10`, `trino[sqlalchemy]==0.333.0` | Đã kiểm chứng: 31 chart, `verify_filters.py` |
| Airflow | 3.4.0-python3.11 | `apache/airflow:3.4.0-python3.11@sha256:be92e15d…`, providers docker 4.6.1, standard 1.21.0 | Đã kiểm chứng: DAG hourly, backfill chạy trọn chuỗi với `TransformOperator` |
| Prometheus / Pushgateway / Grafana / node-exporter | 3.16.0 / 1.11.4 / 13.3.1 / 1.10.2 | tag tương ứng | Đã kiểm chứng: mọi target `up`; 8 rule cảnh báo đã thử |
| Khởi tạo bucket | aws-cli 2.27.41 | `amazon/aws-cli:2.27.41@sha256:bc6b7bba…` | Đang chạy |

## Image tự build

Cả ba build từ `python:3.11-slim@sha256:07d48240…` + uv 0.11.26, mỗi image chỉ cài nhóm dependency của nó.

| Image | Nhóm (`pyproject.toml`) | Thư viện chính | Trạng thái |
|---|---|---|---|
| `ripe-atlas-ingestion:0.2` | mặc định | dlt 1.32.0, requests 2.34.2, s3fs 2026.9.0, prometheus-client 0.26.0 | Đã kiểm chứng: unit test trong container, ingest thật |
| `ripe-atlas-transform:0.1` | `transform` | dbt-core 1.12.7, dbt-trino 1.12.0, trino 0.340.0 | Đã kiểm chứng: `dbt parse`, chạy thật mọi lệnh `python -m lakehouse` |
| `ripe-atlas-text2sql:0.1` | `text2sql` | google-genai 3.6.1, sqlglot 30.32.0, streamlit 1.67.0, trino 0.340.0 | Đã kiểm chứng: bộ đánh giá 37 câu với `gemini-3.5-flash-lite` |

Công cụ phát triển: pytest 8.3.5, ruff 0.17.5.

## Lưu ý tương thích đã gặp

- **Trino trong container bị kill khi heap mặc định vượt `mem_limit`:** đặt `-XX:MaxRAMPercentage=65` trong
  `serving/trino/jvm.config`.
- **Trino `/metrics`** cần header `X-Trino-User`.
- **Airflow 3:** `[api] base_url` phải là cổng **trong** container; 4 tiến trình chạy dưới supervisor `wait -n` để container
  thoát (và được dựng lại) khi một tiến trình chết.
- **SeaweedFS gộp một service:** một volume `/data`; không đặt `WEED_LEVELDB2_DIR` (`storage/README.md`).
- **dlt filesystem destination:** dữ liệu nguồn giữ thành chuỗi `raw_json` nên normalize của dlt không làm mất cấu trúc
  lồng nhau; `sha256(raw_json)` đọc lại khớp `raw_sha256`. `extra_placeholders` của dlt 1.32 dùng được cho layout
  `msm_id=`, `window_date=`, `window_hour=`.
- **cAdvisor** không đọc được container trên Docker Desktop 29 + containerd snapshotter: dùng node-exporter và `docker stats`.
- **Gemini gói free (2026-12-01):** alias `gemini-flash-latest` không tồn tại; các model Flash lớn hay báo 503 quá tải,
  Flash Lite ổn định (`serving/text2sql/README.md`).
