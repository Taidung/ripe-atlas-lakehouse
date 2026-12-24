# Dashboard "Global Network Quality": đặc tả

- Superset 6.1.0, slug `global-network-quality`.
- Dashboard được dựng bằng code: `serving/superset/provision.py` (idempotent), metric lấy từ `config/metrics.json`, dataset ảo từ `serving/superset/datasets/*.sql`.
- Bản xuất để import: `serving/superset/export/global_network_quality.zip`.

## Dataset

| Dataset | Nguồn | Dùng cho |
|---|---|---|
| `quality_hourly_probe` | `gold.quality_hourly_probe` | Thẻ số, time series, bản đồ, bảng quốc gia, chi tiết theo probe. Có đủ cột cho mọi filter; đếm distinct probe/quốc gia/ASN đúng ở mọi phạm vi |
| `rtt_histogram_hourly` (ảo) | `datasets/rtt_histogram_hourly.sql`: `gold.rtt_histogram_hourly` thêm `isp_name` | p50/p95/p99 bằng `approx_percentile(bucket_rep_ms, reply_count, p)` |
| `quality_hourly_country` | `gold.quality_hourly_country` | Heatmap mất gói quốc gia × ngày |
| `quality_hourly_asn` | `gold.quality_hourly_asn` | Bảng ASN |
| `ipv4_ipv6_paired_hourly` | `gold.ipv4_ipv6_paired_hourly` | So sánh IPv4/IPv6 |
| `coverage_hourly` | `gold.coverage_hourly` | Độ phủ, tình trạng xử lý |
| `traceroute_path_hourly` (ảo) | `datasets/traceroute_path_hourly.sql`: `gold.traceroute_path_hourly` thêm `isp_name`, `asn` của nhà mạng nguồn | Đường đi AS, tỷ lệ tới đích, RTT tới đích; metric `traces`, `dst_responded_pct`, `dst_rtt_ms`, `hop_count_mean`, `probes_traced` |
| `traceroute_as_link_hourly` | `gold.traceroute_as_link_hourly` | Sankey đường đi AS; metric `link_traces` |
| `network_anomaly_hourly` (ảo) | `datasets/network_anomaly_hourly.sql`: `gold.network_anomaly_hourly` thêm `isp_name`, `asn` cho dòng cấp nhà mạng | Bất thường RTT/loss so với mức nền; metric `anomalies_up`, `anomalies_critical`, `max_robust_z` |
| `v_pipeline_status` (ảo) | `datasets/v_pipeline_status.sql` | Hàng trạng thái; cache 60 giây |
| `v_degraded_groups` (ảo) | `datasets/v_degraded_groups.sql` | Quốc gia/ASN suy giảm |

- Cột thời gian chính: `event_hour_local`, là giờ Asia/Ho_Chi_Minh kiểu `timestamp` không múi giờ.
- Biểu thức metric: `config/metrics.json`. Định nghĩa: `docs/metric-dictionary.md`.

## Bố cục

Dashboard có 40 chart chia thành 7 tab. Mỗi tab mở đầu bằng một đoạn markdown hướng dẫn đọc. Bố cục khai báo trong `TABS` của `provision.py`: mỗi tab là các hàng trên lưới 12 cột, thẻ số luôn 3 thẻ một hàng và cùng chiều cao, cùng cỡ chữ.

| Tab | Câu hỏi | Chart (dataset) |
|---|---|---|
| Tổng quan | Chất lượng chung thay đổi thế nào theo thời gian, quốc gia, ASN? | 6 thẻ số: số probe, số quốc gia, tỷ lệ có phản hồi, mất gói, RTT TB (probe), p95 (histogram). Bản đồ mất gói theo quốc gia (`world_map`, probe) cạnh bảng "Quốc gia nhiều probe nhất". 4 chuỗi theo giờ: RTT TB, mất gói, p95, tỷ lệ phản hồi, mỗi đường một root server × IPv4/IPv6. Xếp hạng ASN theo số lần đo (asn) |
| Việt Nam | Nhà mạng VN nào tốt hơn, nhà mạng nào có biến động? | 6 thẻ số như tab Tổng quan nhưng lọc `country_code = VN` (thay số quốc gia bằng số nhà mạng). RTT TB theo nhà mạng (cột ngang) cạnh bảng so sánh nhà mạng. RTT theo ngày của các nhà mạng loại ISP. Bảng bất thường của nhà mạng VN (anomaly, `scope = asn`, `direction = up`) |
| Bất thường | Biến động ở đâu, lúc nào, mức độ? | Số bất thường theo giờ (cột chồng theo chỉ số). Danh sách bất thường gần đây kèm mức nền, z, mức độ. Heatmap mất gói quốc gia × ngày (country). Quốc gia/mạng xấu đi trong 3 giờ gần nhất (`v_degraded_groups`, ẩn `insufficient_sample`) |
| Đường đi mạng | Gói tin đi qua những mạng nào, traceroute có tới đích? | Sankey đường đi AS từ VN (as_link, `country_code = VN`). Đường đi phổ biến của từng nhà mạng VN kèm tỷ lệ tới đích, RTT (path). Traceroute theo quốc gia (path) |
| IPv4 và IPv6 | Trên cùng probe, IPv6 khác IPv4 bao nhiêu? | RTT IPv4/IPv6 trên cặp đo. Chênh lệch IPv6 − IPv4 theo ngày. Bảng so sánh kèm số cặp và số lần đo không có cặp (paired, \|Δt\| ≤ 120 s) |
| Chất lượng dữ liệu | Số liệu có đủ và mới không? | Dữ liệu mới tới đâu (`v_pipeline_status`, so với SLO 120 phút). 3 thẻ: độ đầy đủ (coverage, bỏ giờ `not_processed`), tổng số lần đo, lần đo mất toàn bộ gói. Độ đầy đủ theo ngày. Tình trạng xử lý theo giờ (`measured`, `processed_no_results`, `not_processed`). Chi tiết theo từng probe, sắp theo mất gói |
| Hướng dẫn đọc | Đọc chỉ số thế nào cho đúng? | Markdown: tập probe, nhà mạng, anycast, cỡ mẫu, p95 xấp xỉ, giờ VN, ngưỡng đề xuất, bất thường, traceroute |

Quy ước hiển thị:

- Tên chart, cột, filter bằng tiếng Việt; `target` và `af` gộp thành nhãn như "K-root · IPv4".
- Màu cố định theo nhãn trên mọi chart (`LABEL_COLORS`): K-root xanh dương, F-root cam, IPv6 là tông nhạt của cùng màu.
- Bảng chỉ giữ cột người đọc cần; ô `packet_loss_pct` ≥ 5% tô đỏ. Bản đồ và heatmap dùng thang vàng → đỏ.
- Tỷ lệ có mẫu số 0 hiển thị trống (`NULL`), không phải 0. Ô heatmap trống = không có result, khác 100% = mất toàn bộ gói.

**Phạm vi filter** được `provision.py` tính tự động: một filter chỉ áp vào chart có dataset chứa cột tương ứng. Chart không có cột đó thì giữ nguyên số liệu; số bên biểu tượng phễu của từng chart cho biết đang có mấy filter được áp dụng. Riêng các chart cấp quốc gia, độ phủ và Sankey đường đi không lọc được theo nhà mạng, vì bảng Gold của chúng không có chiều này.

## Native filter

| Filter | Kiểu | Mặc định | Ghi chú |
|---|---|---|---|
| Probe set (cohort) | Chọn 1, bắt buộc | `PROBE_SET_VERSION` trong `.env` (mặc định `dev-200-v2`), tức probe set pipeline đang thu; đổi biến này thì chạy lại `provision.py` | Bắt buộc chọn đúng một, vì probe thuộc hai set sẽ có mặt ở cả hai cohort |
| Khoảng thời gian (giờ VN) | Time range | No filter | Theo `event_hour_local` |
| Gộp theo (giờ / ngày / tuần) | Time grain | (của chart: 1 giờ) | Tỷ lệ luôn tính lại từ tử và mẫu số nên đổi grain vẫn đúng |
| Target, Address family, Measurement | Chọn nhiều | | Vì measurement xác định (target, af), lọc measurement và target/af mâu thuẫn nhau sẽ cho kết quả rỗng, không cho số sai. Filter Mã phép đo không áp vào traceroute, vì danh sách chỉ có mã ping |
| Quốc gia, Nhà mạng, ASN, Probe | Chọn nhiều | | Nhà mạng = `isp_name` (tên theo ASN, seed `asn_info`), áp cả vào p95, bất thường và bảng đường đi. Khi lọc theo nhà mạng, bảng bất thường chỉ còn dòng cấp nhà mạng |

## Kiểm thử đã chạy

- `provision.py` (2026-12-10): 39/39 chart dùng API mới chạy truy vấn thành công trên Trino. Bản đồ dùng plugin cũ (`world_map`) nên kiểm tra bằng trình duyệt.
- Trình duyệt: dashboard render đủ chart và markdown, không chart nào lỗi. Console chỉ có lỗi đăng ký service worker của Superset (không ảnh hưởng chart).
- Trình duyệt (2026-12-24): 40 chart trên 7 tab với bốn tổ hợp filter (mặc định; thời gian + gộp tuần; đích + IPv4 + quốc gia; nhà mạng + ASN + mã phép đo), không truy vấn nào lỗi và mọi chart có cột tương ứng đều nhận filter.
- `verify_filters.py` (dữ liệu ngày 19/11 giờ VN): 10/10 kiểm tra.
  - Lọc measurement / af / target+af: mart probe = mart target.
  - Lọc quốc gia VN / US / ZZ: mart probe = mart country.
  - Grain ngày = tổng toàn phạm vi. Trung bình tỷ lệ theo giờ (cách sai) lệch: IPv6 5,61% so với 8,82% đúng.
  - Khoảng giờ VN 09:00–10:00 khớp coverage cùng giờ: 214.628 result.
  - p95 theo VN + af=4 tính trên đúng `rtt_count` reply.
- **Cache:** kết quả chart cache 5 phút (dataset trạng thái: 60 giây). Sau khi Gold công bố, dashboard có thể chậm tối đa 5 phút; bấm "Force refresh" để bỏ qua cache.

## Giới hạn đã biết

- Tooltip của bản đồ (`world_map`) chỉ hiện metric chính và metric phụ. Số probe của quốc gia nằm ở bảng "Quốc gia nhiều probe nhất" đặt cạnh bản đồ.
- Filter thời gian tương đối (ví dụ "Last day") tính theo đồng hồ server. Cột `event_hour_local` là giờ VN, nên khi dùng mốc tương đối sẽ lệch 7 giờ. Nên dùng khoảng thời gian tuyệt đối.
- Số probe trong bảng ASN và bảng suy giảm là max theo giờ hoặc số probe chung, không phải distinct trên toàn khoảng thời gian. Muốn đếm distinct, dùng bảng quốc gia hoặc bảng chi tiết theo từng probe.
