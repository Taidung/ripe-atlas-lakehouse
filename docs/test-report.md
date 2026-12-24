# Báo cáo kiểm thử

Mọi số liệu dưới đây là **số đo thật** trên máy phát triển, với dữ liệu RIPE Atlas thật.

**Môi trường:** Windows 11, 12 CPU logic, RAM 15,8 GB; Docker Desktop (WSL2), dữ liệu Docker trên ổ D:.
**Dữ liệu:** probe set `dev-200-v2` (200 probe, 42 ở Việt Nam), measurement ping 1001/1004/2001/2004 và traceroute
5001/5004/6001/6004.

## 1. Ma trận kiểm thử

| Loại | Phạm vi | Lệnh | Kết quả |
|---|---|---|---|
| Unit (offline) | Ingestion (cửa sổ giờ, parse, hash, phân loại delta, retry/backoff, manifest, dlt ghi thật vào thư mục tạm, cleanup, tra ASN hop); runner biến đổi; đồng bộ danh sách measurement; text-to-SQL (kiểm tra SQL, bộ chấm, vòng tự sửa với LLM giả, chọn biểu đồ cho kết quả) | `pytest` | **109 passed, 1 skipped** (test cần dbt, chạy trong container transform) |
| Contract (live) | Metadata measurement, biên `start`/`stop` inclusive, `rcvd`/`dup`/`-1`, phân trang probes | `pytest -m live tests/contract` | 6/6 pass |
| dbt test | Bronze: số dòng/`load_id` khớp manifest, tỷ lệ quarantine. Silver: khóa, miền giá trị, SCD2, đối soát với Bronze. Gold: nhất quán giữa các mart. Traceroute: khóa hop, miền giá trị | chạy trong mỗi lệnh `python -m lakehouse` | Mọi kiểm tra critical đạt trên 28 ngày (mục 8) |
| Đối chiếu Gold/Silver | Tính lại KPI độc lập từ Silver đã công bố, sai số percentile từ histogram | `python -m lakehouse crosscheck --date …` | PASS; sai số percentile lớn nhất 0,72% (ngưỡng 2%), ngày 26/11, đo lại 12/12 trên dữ liệu 28 ngày |
| Chặn công bố | Lỗi critical cố ý trên nhánh Nessie `dqtest` | `tests/integration/dq_block_on_branch.sh` | PASS: Silver exit 2 + `blocked`, snapshot công bố giữ nguyên, Gold dựng từ bản cũ, `main` không đổi |
| Superset | Truy vấn của mọi chart qua API; tổ hợp filter, rollup giờ → ngày, timezone | `provision.py`, `verify_filters.py` | 39/39 chart chạy truy vấn (dashboard 7 tab, 40 chart; bản đồ dùng plugin cũ, kiểm bằng trình duyệt); 10/10 kiểm tra filter |
| Text-to-SQL | 37 câu có SQL đáp án, chấm theo kết quả chạy | `python -m t2s.evaluate` | Mục 6 |
| Lint | ruff check + format | `ruff check .`, `ruff format --check .` | Sạch |

## 2. Idempotency, dữ liệu đến muộn, backfill, phục hồi

| Tình huống | Cách thử | Kết quả đo |
|---|---|---|
| Chạy lại Bronze cùng phạm vi | Chạy lại job | `nothing_pending` |
| Xử lý lại manifest đã nạp | `--reprocess`, 2 giờ ngày 26/11 | 20.549 dòng đọc, **0 dòng mới**, 0 quarantine |
| Tải chồng lấn 3 giờ | `incremental` sau `results` | Giờ đã có: `unchanged = fetched`, `staged = 0` |
| Silver chạy lại cùng input | 2 lần liên tiếp | Checksum nội dung giống hệt |
| Ghi lại một ngày | `replace_day`: một `MERGE` mỗi bảng | Mỗi bảng tăng đúng 1 snapshot; dòng cũ không còn trong bản mới bị xoá; không trùng khóa (87.799 / 87.799 `result_id`) |
| Metadata probe đến muộn | Ingest result trước khi có metadata | `probe_sk = -1` → 0 sau `silver --repair-unknown`, số dòng không đổi |
| Ghi được một phần staging (dlt xong, không có manifest) | `test_failed_load_leaves_no_manifest` | Không ai đọc object; lần sau stage lại; `cleanup` tìm và xoá object mồ côi |
| Hai run cùng xử lý một phạm vi | 2 ingestion song song, cùng cửa sổ | Mỗi run stage đủ; Bronze chỉ thêm một lần nhờ `record_uid` duy nhất |
| Hạ tầng quá tải (DNS Docker lỗi khi cạn RAM) | Sự cố thật | Job thất bại **trước** commit, bản công bố trước giữ nguyên. Airflow: một tiến trình chết thì container thoát và Docker dựng lại (thử bằng `kill -9`) |
| Probe set đã bỏ còn manifest trong ngày | Seed thiếu probe set đã nạp | Gold chặn cả ngày (`blocked`), không xoá bản Gold đã công bố |
| Backfill | `python -m ingestion backfill` và DAG `ripe_atlas_backfill` | Cùng code với lịch chạy; `run_type = backfill` trong manifest và metric; pool `lakehouse_writer` cấm ghi song song |
| Tra ASN hop vượt hạn mức một lần chạy | 3.378 IP, hạn mức 3.000 | 378 IP để lần chạy sau; lỗi tra cứu không làm lệnh ingestion thất bại |

## 3. Hiệu năng

| Phép đo | Giá trị |
|---|---|
| Silver 3 ngày (~387 nghìn result, 1,17 triệu reply mỗi ngày) | 104 giây |
| Gold 3 ngày (7 mart) | 59 giây; mart bất thường thêm ~3–7 giây mỗi ngày |
| Silver 1 ngày nhỏ | ≈ 35 giây |
| Ingest traceroute 3 giờ (4 measurement, 4.074 result) | ~30 giây, cộng ~4 phút tra ASN cho 3.000 IP mới (lần đầu) |
| Lệnh `traceroute` 1 ngày (40 nghìn hop) | ~15 giây |
| Text-to-SQL | 2,5–3,8 giây mỗi câu, ~6.000 token |
| Image | `ripe-atlas-transform` 762 MB, `ripe-atlas-ingestion` 448 MB, `ripe-atlas-text2sql` 916 MB |
| RAM | Trino giới hạn 4 GB (heap 65%; với 3 GB heap đầy khi backfill Silver 11 ngày); Superset 1,5 GB; text2sql 768 MB. Nút thắt là RAM của Windows: không bật đồng thời mọi profile |

## 4. Cảnh báo (Grafana 13.3.1)

| Tình huống | Kết quả |
|---|---|
| Job lỗi liên tiếp (thử: lần thành công cuối 3 giờ trước, lỗi mới nhất bây giờ) | Alerting, critical |
| Lỗi DQ critical (thử: 3 kiểm tra critical thất bại) | Alerting |
| Gold trễ > 2 giờ (thử: event mới nhất 4 giờ trước, `for 5m`) | Alerting; measurement thật vẫn Normal |
| Thiếu dữ liệu (thử: độ đầy đủ 10%) | Alerting |
| Service down (dừng `node-exporter`) | Alerting |
| **Thật:** Trino đã dừng | Alerting (đúng) |
| Sau khi xoá metric thử và bật lại node-exporter | Các cảnh báo thử trở về Normal |
| **False positive phát hiện được:** đĩa Docker | `size − avail` báo 84,9 GB vì ext4 giữ 5% của đĩa ảo 1 TB; sửa thành `size − free` |
| Bất thường chất lượng mạng (`ripe-network-anomaly`) | Metric đã được đẩy lên Pushgateway; **chưa thử** qua Grafana |
| API trả 429 nhiều (`ripe-api-rate-limited`), có bản ghi bị quarantine (`ripe-quarantine`) | Rule đã nạp, trạng thái Normal; **chưa thử** tình huống làm rule bật |

## 5. Phát hiện bất thường và traceroute (2026-11-30)

- **Bất thường:** đo thử 26–27/11 (mức nền mới 1–2 ngày): khoảng 1% điểm bị đánh dấu, phần lớn là nhóm 1–3 probe. Bắt
  được CMC Telecom mất 20–33% packet nhiều giờ liền ngày 26/11.
- **Traceroute:** 3 giờ (30/11, 06–09h giờ VN): 4.074 traceroute, 40.221 hop, mọi test đạt. VNPT, CMC tới K-root/F-root
  1–2 ms (instance trong nước); Viettel tới K-root khoảng 22 ms; FPT và nhiều VPS tới F-root qua Cloudflare 20–55 ms,
  hop cuối không trả lời.

## 6. Text-to-SQL (2026-12-01, `gemini-3.5-flash-lite`)

| Lần chạy | dev (30 câu) | holdout (7 câu) |
|---|---|---|
| v1 | 26/30 | — |
| v2 (sửa guide sau phân tích lỗi) | 26/30 và 28/30 (hai lần chạy) | 7/7 |

Mọi SQL sinh ra đều chạy được; các câu sai đều sai về ý nghĩa. Phân tích lỗi: `serving/text2sql/README.md`.

## 7. Vấn đề phát hiện khi kiểm thử và đã sửa

1. Audit `ingest_manifest` bị ghi đè khi `--reprocess` → append-only.
2. Kiểm tra "suy giảm" sai lệch do thành phần probe thay đổi → so cùng probe.
3. Literal `100.0` là DECIMAL nên tỷ lệ bị làm tròn → ép `DOUBLE`.
4. Truy vấn chẩn đoán làm Trino treo → giới hạn truy vấn; Trino bị kill vì heap vượt giới hạn container → heap 65% `mem_limit`.
5. Pushgateway không ghi được file persistence (volume thuộc root) → container init `chown`.
6. Gold đọc Silver bản mới nhất nên dễ gặp trạng thái commit nửa chừng → đọc theo snapshot đã công bố.
7. Airflow 3 `base_url` trỏ sai cổng → cổng trong container. Scheduler chết mà container vẫn "Up" → supervisor `wait -n`.
8. Ghi lại một ngày bằng xoá rồi chèn (2 commit) → một `MERGE`; bảng tạm dùng chung → schema tạm theo lượt chạy.
9. Test số dòng Bronze không chạy vì thiếu tag → thêm tag cho test đọc source runner.
10. ASN trùng trong `asn_info.csv` nhân đôi Gold → chặn ở mọi lần chạy và test `unique`.
11. Traceroute không tới đích có hop 255 làm số hop trung bình thành 255 → không tính hop 255.

## 8. Chạy trên dữ liệu 28 ngày, qua Airflow và trên GitHub

**Dữ liệu 13/11–10/12/2026 (giờ VN), truy vấn ngày 12/12:** 6.889.684 result ping và 918.491 traceroute, đủ 24 giờ mỗi
ngày. Bronze và Silver có cùng số result ping. Mỗi bảng theo dõi trong `ops.partition_status` có 112 partition đã công bố
(28 ngày × 4 measurement).

| Tầng (`ops.dq_result`) | Mức | Số loại kiểm tra | Số lần chạy | Kết quả |
|---|---|---|---|---|
| Silver | critical | 42 | 1.640 | Đạt toàn bộ |
| Silver | warn | 7 | 315 | 46 lần cảnh báo, 45 lần là độ trễ nạp do backfill |
| Gold | critical | 10 | 510 | Đạt toàn bộ |
| Traceroute | critical | 11 | 495 | Đạt toàn bộ |

**DAG `ripe_atlas_backfill`, cửa sổ 3 giờ (06/12):** cả nhánh ping và nhánh traceroute thành công sau 24 phút 13 giây, phần
lớn là chờ pool. Bronze thêm 0 dòng vì DAG theo giờ đã nạp trước. 3.895 traceroute khớp ở cả ba tầng. Sau đó DAG này nạp
đủ 28 ngày qua bốn lần chạy.

**`integration.yml` trên GitHub Actions (run 47591901367, commit `fdc6a05`, 06/12):**

| Bước | Kết quả | Thời gian |
|---|---|---|
| Khởi động core, analytics, monitoring | Đạt | 2 phút 15 giây |
| Pipeline 1 giờ dữ liệu đến Gold | Đạt | 3 phút 41 giây |
| Chạy lại cùng input, 0 dòng mới | Đạt | 12 giây |
| Chặn công bố khi lỗi critical | Đạt | 51 giây |
| Dựng dashboard Superset | **Lỗi**, chưa rõ nguyên nhân gốc; lặp lại ở cả 5 lần chạy gần nhất | 5 giây |
| Metric trên Pushgateway / Prometheus | Bỏ qua do bước trước lỗi | – |

## 9. Chưa kiểm thử hoặc còn thiếu

- Bước dựng Superset trong `integration.yml` còn lỗi, nên bước kiểm tra metric chưa chạy trên GitHub.
- Ba rule cảnh báo chưa thử cho bật: bất thường mạng, API trả 429, có bản ghi bị quarantine.
- Ngưỡng bất thường chưa hiệu chỉnh: 96,1% điểm bị đánh dấu trong 28 ngày thuộc nhóm 1–3 probe.
- Text-to-SQL chưa đánh giá lại trên dữ liệu 28 ngày (kết quả ở mục 6 là của ngày 01/12).
- Độ tươi 2 giờ mới được kiểm tra bằng rule cảnh báo, chưa đo thành tỷ lệ đáp ứng qua nhiều tuần.
- Nessie GC và ghi nhiều bảng nguyên tử bằng nhánh Nessie chưa triển khai.
