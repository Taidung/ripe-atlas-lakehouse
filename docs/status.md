# Trạng thái đồ án

Cập nhật 2026-12-24. Lịch sử từng phiên làm việc nằm trong git log; tài liệu này chỉ ghi trạng thái hiện tại.

## Đã có

| Thành phần | Nội dung | Tài liệu |
|---|---|---|
| Nguồn | 8 built-in measurement tới K-root, F-root: ping 1001/1004/2001/2004 (4 phút/lần), traceroute 5001/5004/6001/6004 (30 phút/lần). Probe set `dev-200-v2`: 200 probe, gồm mọi probe Việt Nam đang hoạt động (42 probe) | `docs/api-survey.md`, ADR-0001 |
| Ingestion | dlt ghi `.jsonl.gz` nguyên văn lên staging, manifest là checkpoint, tải chồng lấn 3 giờ, retry/backoff theo `Retry-After`; tra ASN hop traceroute qua RIPEstat | `ingestion/README.md`, `docs/data-contracts.md` |
| Bronze → Silver → Gold | dbt trên Trino (Iceberg + Nessie). Bronze: kiểm tra lô, quarantine; Silver: star schema, SCD2; Gold: 7 mart chất lượng, mart bất thường, 2 mart đường đi AS. Ghi mỗi ngày bằng một `MERGE` (`replace_day`) | `transformation/README.md`, ADR-0003, `docs/silver-model.md`, `docs/metric-dictionary.md` |
| Chất lượng dữ liệu | dbt test critical chặn công bố (`ops.partition_status`); Gold đọc đúng snapshot Silver đã công bố; `crosscheck` đối chiếu độc lập | `docs/data-contracts.md`, `docs/governance.md` |
| Điều phối | Airflow 3.4: hourly (2 nhánh ping và traceroute), daily metadata, reconcile, backfill, maintenance | `orchestration/README.md`, ADR-0002 |
| Giám sát | Prometheus + Pushgateway + Grafana: 20 panel, 9 rule cảnh báo (gồm bất thường chất lượng mạng) | `observability/README.md`, `docs/runbook.md` |
| Phục vụ | Superset 40 chart trong 7 tab (Tổng quan, Việt Nam, Bất thường, Đường đi mạng, IPv4 và IPv6, Chất lượng dữ liệu, Hướng dẫn đọc); text-to-SQL tiếng Việt bằng Gemini kèm bộ đánh giá 37 câu | `docs/dashboard-spec.md`, `serving/text2sql/README.md` |
| Kiểm thử | 109 unit test, dbt test, crosscheck, test chặn công bố trên nhánh Nessie tạm, CI `ci.yml` | `docs/test-report.md` |

## Đối chiếu tiêu chí nghiệm thu

| Tiêu chí | Trạng thái |
|---|---|
| Chạy được từ checkout sạch theo README | Mọi lệnh trong README đã chạy trên máy phát triển. `integration.yml` dựng từ checkout sạch trên runner GitHub: thu nhận, Bronze/Silver/Gold, chạy lại và chặn công bố đạt; **bước dựng Superset còn lỗi trên CI** |
| Ingest đủ measurement theo phạm vi probe đã cấu hình | Đạt: 8 measurement, probe set `dev-200-v2` |
| Silver/Gold đúng grain, KPI đúng, chạy lại/backfill không nhân bản | Đạt: crosscheck PASS, nạp lại cho 0 dòng mới, `--repair-unknown` |
| Trino truy vấn được cùng dữ liệu đã ghi | Đạt: Trino ghi (catalog `lakehouse`) và đọc (`nessie`) cùng snapshot Nessie |
| Superset có dashboard hoạt động, filter và metric được đối chiếu | Đạt: 40 chart (39/39 truy vấn qua API, bản đồ kiểm bằng trình duyệt); `verify_filters.py` 10/10 |
| Kiểm tra chất lượng chặn công bố khi lỗi critical | Đạt: `tests/integration/dq_block_on_branch.sh` trên nhánh Nessie tạm |
| Catalog hiển thị metadata và lineage | Đạt: dbt docs (generate + serve) |
| Grafana có metric thật, cảnh báo đã thử | Đạt một phần: 6/9 rule đã thử bằng tình huống giả và sự cố thật; chưa thử rule bất thường mạng, API trả 429 và quarantine |
| CI có workflow chạy được và có bằng chứng | `ci.yml` xanh trên GitHub; `integration.yml` chạy hằng đêm, các bước pipeline đạt, bước dựng Superset còn lỗi |
| Báo cáo chỉ dùng số đo thật | Đạt: `docs/test-report.md` |

## Còn lại

1. **Dữ liệu liên tục:** đã có đủ 28 ngày (13/11–10/12/2026), nạp qua Airflow gồm cả nhánh traceroute. Còn cần để stack
   chạy theo lịch nhiều tuần để đo tỷ lệ đạt độ tươi 2 giờ.
2. **`integration.yml`:** sửa bước dựng Superset đang lỗi trên CI, rồi thêm bước traceroute.
3. **Đánh giá lại:** chạy lại đánh giá text-to-SQL trên dữ liệu 28 ngày; hiệu chỉnh ngưỡng bất thường; thử ba rule cảnh báo
   chưa thử.
4. **Chưa triển khai:** Nessie GC (dọn snapshot và file cũ, làm tay theo `docs/runbook.md`); ghi nhiều bảng nguyên tử
   bằng nhánh Nessie; định vị địa lý router trên đường đi traceroute.
