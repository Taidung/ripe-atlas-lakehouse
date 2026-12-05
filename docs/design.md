# Thiết kế tổng thể, giả định và tiêu chí nghiệm thu

Cập nhật 2026-12-05. Tầng biến đổi là **dbt trên Trino**, kiểm tra chất lượng bằng dbt test, catalog nghiệp vụ bằng dbt
docs (lý do: ADR-0003). Trạng thái và tiêu chí nghiệm thu: `docs/status.md`.

## 1. Phạm vi

- Nguồn: 4 built-in ping measurements **1001** (v4, K-root), **1004** (v4, F-root), **2001** (v6, K-root) và **2004** (v6, F-root). Metadata đã đối chiếu ở `docs/api-survey.md` §1.
- Từ 2026-11-30 thêm 4 built-in **traceroute** cùng target: **5001**, **5004** (v4), **6001**, **6004** (v6), 30 phút/lần.
  ASN của hop tra qua RIPEstat (`ingestion/hop_asn.py`); xem `docs/metric-dictionary.md` mục 6.
- Hằng số `measurement_id → (af, target)` được khai báo **một lần** trong config. Mỗi tầng kiểm tra lại với `dim_measurement`; nếu lệch thì dbt test báo critical.
- **Ngoài phạm vi:** băng thông, chất lượng dịch vụ Internet nói chung. Instance anycast chỉ được gán khi có bằng chứng từ dữ liệu; ping result **không** chứa định danh instance, nên ta **không** gán vị trí hay instance.

## 2. Giả định

| # | Giả định | Ghi chú |
|---|---|---|
| A1 | Pipeline chạy hàng giờ, cửa sổ logic `[start, end)` | Đơn vị tiến độ: (measurement, cửa sổ 1 giờ) |
| A2 | `event_time` lưu UTC; `ictrl_dt` và ngày báo cáo theo `Asia/Ho_Chi_Minh` | Dùng `zoneinfo("Asia/Ho_Chi_Minh")` |
| A3 | Gold mới trong ≤ 2 giờ tính từ `event_time` | Độ trễ nguồn đo được (`stored_timestamp - timestamp`) ≈ 0,5–2 phút, nên khả thi |
| A4 | Tải lại chồng lấn 3 giờ, có cấu hình | `OVERLAP_HOURS=3` |
| A5 | Metadata probe/measurement lấy khi khởi tạo và hằng ngày; probe mới xuất hiện trong results được bổ sung qua `GET /probes/?id__in=` | |
| A6 | Điều phối bằng **Airflow** | Xem ADR-0002 |
| A7 | Một tập probe nhỏ, cố định (`dev-200-v2`) thay vì toàn bộ public probes | Xem §4 |
| A8 | Public status lấy theo snapshot lúc thu thập. Backfill trước snapshot đầu tiên đánh dấu `public_status_certainty = 'assumed_current'` | API không có lịch sử `is_public` |

## 3. Kiến trúc

```mermaid
flowchart LR
  API[RIPE Atlas REST API] -->|dlt, jsonl.gz + manifest| STG[(SeaweedFS s3://staging)]
  STG -->|dbt trên Trino: catalog staging| BR[(Iceberg bronze.*)]
  BR -->|dbt: silver models| SV[(Iceberg silver.* star schema)]
  SV -->|dbt: gold models, đọc snapshot đã công bố| GD[(Iceberg gold.*)]
  DT{{dbt test}} -.chặn công bố.-> BR & SV & GD
  SV & GD --> PUB[ops.partition_status]
  subgraph Catalog
    NS[Nessie: table pointers & versions] --- PG[(Postgres)]
  end
  BR & SV & GD -. metadata .- NS
  TR[Trino: catalog lakehouse ghi / nessie đọc] --> BR & SV & GD
  SS[Superset] --> TR
  DOCS[dbt docs: catalog + lineage] -.- BR & SV & GD
  PROM[Prometheus] --> GF[Grafana]
  JOBS[Jobs] -->|Pushgateway| PROM
  AF[Airflow] -->|orchestrate| JOBS
```

- **Nessie và dbt docs:** Nessie là *catalog kỹ thuật*. Nó giữ con trỏ tới metadata file mới nhất của mỗi bảng Iceberg, với commit và branch; nhờ đó catalog ghi `lakehouse` và catalog đọc `nessie` của Trino thấy cùng một snapshot. dbt docs là *catalog nghiệp vụ*: mô tả, test và lineage sinh từ dự án dbt (`docs/governance.md`). Nó không tham gia đường ghi dữ liệu.
- **Bucket:** `staging` chứa dữ liệu thô dlt, manifest và artifact vận hành; `warehouse` chứa dữ liệu và metadata Iceberg. Tên bucket cấu hình qua `STAGING_BUCKET`, `WAREHOUSE_BUCKET`.
- **Phân quyền S3** (`storage/seaweedfs/s3.json`):

  | Identity | Quyền |
  |---|---|
  | `atlas-ingest` | Ghi `staging` |
  | `atlas-processing` | Đọc `staging`, ghi `warehouse` (Trino catalog `lakehouse`/`staging`, runner transform) |
  | `atlas-reader` | Chỉ đọc `warehouse` (Trino catalog `nessie`) |
  | `storage-admin` | Tạo bucket |

## 4. Tài nguyên và phạm vi chạy

**Máy phát triển:** 12 CPU logic, RAM 15,8 GB, Docker Desktop (WSL2), dữ liệu Docker trên ổ D:.

**Khối lượng:** toàn bộ public probe ≈ 16 triệu result ping/ngày (đo 5 phút, ngoại suy), quá sức máy phát triển. Vì vậy
pipeline chạy với **một probe set cố định `dev-200-v2`**: 200 probe, gồm mọi probe Việt Nam đang hoạt động (42 probe),
≈ 12 nghìn result ping/giờ cộng ≈ 1,4 nghìn traceroute/giờ. Phương án lấy mẫu phân tầng toàn cầu đã bỏ (ADR-0001).

**RAM theo profile** (giới hạn đặt trong Compose):

| Profile | Service | Ghi chú |
|---|---|---|
| core | SeaweedFS, Nessie + Postgres, Trino | Trino giới hạn 4 GB, là service nặng nhất |
| `orchestration` | Airflow + Postgres | 4 tiến trình trong một container |
| `analytics` | Superset + Postgres | Superset giới hạn 1,5 GB |
| `text2sql` | Streamlit + Gemini client | Giới hạn 768 MB |
| `monitoring` | Prometheus, Pushgateway, Grafana, node-exporter | ≈ 0,5 GB |

Nút thắt là RAM của Windows, không phải giới hạn của Docker: không bật đồng thời mọi profile. Khi thu dữ liệu chỉ cần
core + `orchestration` (+ `monitoring`); bật `analytics` hoặc `text2sql` khi cần xem.
