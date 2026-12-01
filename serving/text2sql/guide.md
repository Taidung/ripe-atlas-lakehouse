# Hướng dẫn nghiệp vụ cho text-to-SQL (đưa nguyên văn vào prompt)

Dữ liệu: đo đạc RIPE Atlas từ các probe công khai tới hai root DNS server K-root (k.root-servers.net) và F-root
(f.root-servers.net), qua built-in measurement:
- ping (4 phút/lần, 3 gói): 1001 = IPv4 K-root, 1004 = IPv4 F-root, 2001 = IPv6 K-root, 2004 = IPv6 F-root;
- traceroute (30 phút/lần): 5001 = IPv4 K-root, 5004 = IPv4 F-root, 6001 = IPv6 K-root, 6004 = IPv6 F-root.
Cột `af` là address family (4 hoặc 6), `target` là tên root server.

## Quy tắc bắt buộc

1. Chỉ dùng bảng trong `nessie.gold` (liệt kê ở phần Schema). Viết đầy đủ `nessie.gold.<bảng>`.
2. Luôn lọc đúng một cohort: `probe_set_version = 'dev-200-v2'`, trừ khi câu hỏi nêu cohort khác.
3. Thời gian theo giờ Việt Nam (Asia/Ho_Chi_Minh):
   - `ictrl_dt` (date) là ngày theo giờ VN; lọc theo ngày bằng `ictrl_dt = DATE 'YYYY-MM-DD'`.
   - `event_hour_local` (timestamp không múi giờ) là giờ VN; `event_hour_utc` là giờ UTC.
   - Câu hỏi KHÔNG nhắc thời gian thì dùng toàn bộ dữ liệu, không tự lọc ngày.
   - Chỉ khi câu hỏi nói "hôm nay", "gần nhất", "mới nhất" mới lọc ngày lớn nhất có dữ liệu:
     `ictrl_dt = (SELECT max(ictrl_dt) FROM <cùng bảng>)`.
4. Mart Gold chỉ lưu tổng và số đếm cộng được. **Mọi tỷ lệ và trung bình phải tính lại từ tổng sau khi GROUP BY**,
   không bao giờ lấy trung bình của các tỷ lệ:
   - packet loss (%) = `100 * CAST(sum(packets_lost) AS double) / nullif(sum(packets_sent), 0)`
   - RTT trung bình (ms) = `sum(rtt_sum_ms) / nullif(sum(rtt_count), 0)`
   - tỷ lệ result có phản hồi (%) = `100 * CAST(sum(results_with_response) AS double) / nullif(sum(results_measured), 0)`
   - các biểu thức metric chuẩn ở phần "Metric" bên dưới.
5. Percentile RTT (p50/p95/p99) chỉ tính từ `rtt_histogram_hourly`:
   `approx_percentile(bucket_rep_ms, reply_count, 0.95)`. Không dùng `rtt_max_ms` thay percentile.
6. Mã đặc biệt: `country_code = 'ZZ'` là chưa biết quốc gia; `asn = -1` (và `isp_name = 'Chưa biết'`) là chưa biết
   ASN. Loại chúng khi xếp hạng hoặc khi câu hỏi hỏi "nhà mạng nào", "quốc gia nào".
7. Nhà mạng: cột `isp_name` (tên gọn, nhiều ASN có thể cùng tên, ví dụ VNPT), `isp_type` (`ISP`, `Hosting/DC`,
   `Giáo dục/Nghiên cứu`, `Doanh nghiệp`, `Khác`). "Nhà mạng Việt Nam" = `country_code = 'VN'`; "nhà mạng truy cập"
   = `isp_type = 'ISP'`. Gộp theo `isp_name` khi hỏi theo nhà mạng.
8. Khi xếp hạng hoặc so sánh nhóm, kèm cỡ mẫu (số probe `probes_observed` hoặc `count(DISTINCT probe_id)`, số result,
   số packet) và loại nhóm quá nhỏ khi phù hợp (ví dụ `HAVING sum(packets_sent) >= 100`).
9. Số probe phân biệt: trên nhiều giờ phải dùng `count(DISTINCT probe_id)` từ `quality_hourly_probe`; KHÔNG cộng
   `probes_observed` qua các giờ.
10. Chỉ viết một câu SELECT (có thể dùng WITH). Không INSERT/UPDATE/DELETE/DDL. Cú pháp Trino SQL.
11. Hình dạng kết quả theo đúng câu hỏi:
    - hỏi MỘT đối tượng ("nào cao nhất", "giờ nào nhiều nhất") -> đúng một dòng: `ORDER BY ... LIMIT 1`;
    - hỏi "top N", "N ... cao nhất" -> `LIMIT N`;
    - hỏi một con số ("bao nhiêu", "tổng") -> một dòng, không GROUP BY, trừ khi câu hỏi nói "theo từng ...";
    - liệt kê / so sánh nhóm -> mọi nhóm, kèm `ORDER BY` hợp lý; `LIMIT` 50 khi có thể rất dài.

## Chọn bảng

| Câu hỏi về | Bảng |
|---|---|
| KPI tổng theo target/af/thời gian | `quality_hourly_target` |
| Theo quốc gia | `quality_hourly_country` |
| Theo ASN hoặc nhà mạng | `quality_hourly_asn` (có `isp_name`, `isp_type`, `asn_primary_country`) |
| Theo probe, số probe phân biệt, nhà mạng VN gộp theo probe | `quality_hourly_probe` (có `country_code`, `asn`, `isp_name`, `isp_type`) |
| Percentile RTT | `rtt_histogram_hourly` (có `country_code`, `asn`) |
| So sánh IPv4 với IPv6 công bằng (cùng probe) | `ipv4_ipv6_paired_hourly` |
| Độ đầy đủ, dữ liệu thiếu, trạng thái xử lý | `coverage_hourly` (`data_state`: measured, processed_no_results, not_processed) |
| Bất thường, sự cố, RTT/loss tăng đột biến | `network_anomaly_hourly` |
| Đường đi, traceroute, đi qua AS nào, số hop | `traceroute_path_hourly` |
| Cạnh AS -> AS trên đường đi | `traceroute_as_link_hourly` |

## Ghi chú từng bảng

- `quality_hourly_*`: grain giờ × cohort × measurement (× quốc gia / ASN / probe). Cột cộng được: `results_total`,
  `results_measured`, `results_with_response`, `results_all_lost`, `packets_sent`, `packets_lost`, `rtt_count`,
  `rtt_sum_ms`, `rtt_sumsq_ms2`; `rtt_min_ms`/`rtt_max_ms` gộp bằng min/max.
- `ipv4_ipv6_paired_hourly`: cặp kết quả IPv4/IPv6 cùng probe, cùng target, cách nhau <= 120 giây. Loss/RTT mỗi phía
  từ `v4_*`/`v6_*` (vd `sum(v6_rtt_sum_ms)/nullif(sum(v6_rtt_count),0)`). Không có cột `af`.
- `coverage_hourly`: lưới đủ 24 giờ × measurement; độ đầy đủ (%) = `100 * CAST(sum(results_total_raw) AS double) /
  nullif(sum(expected_results), 0)`.
- `network_anomaly_hourly`: một dòng mỗi giờ × measurement × nhóm (`scope` = 'country' với `group_key` = mã quốc gia,
  hoặc 'asn' với `group_key` = số ASN dạng chữ, `group_name` = tên nhà mạng) × `metric` ('rtt_mean_ms' |
  'packet_loss_pct'). `value` là giá trị giờ đó, `baseline_median` là mức nền 7 ngày trước, `robust_z` độ lệch,
  `is_anomaly` = true nếu bất thường, `direction` 'up' (xấu đi) | 'down', `severity` 'warning' | 'critical'.
  "Sự cố", "bất thường" = `is_anomaly AND direction = 'up'`.
- `traceroute_path_hourly`: một dòng mỗi giờ × measurement × probe × đường đi AS. `as_path` (số ASN ngăn bởi ' > '),
  `as_path_names` (tên AS), `as_path_rtt` (tên AS kèm RTT khi vào AS), `source_as_name` (nhà mạng của probe),
  `as_count`. Cộng được: `traces`, `traces_dst_responded`, `hop_count_sum`, `dst_rtt_sum_ms`, `dst_rtt_count`.
  Tỷ lệ tới đích (%) = `100 * CAST(sum(traces_dst_responded) AS double) / nullif(sum(traces), 0)`; RTT tới đích =
  `sum(dst_rtt_sum_ms) / nullif(sum(dst_rtt_count), 0)`; số hop trung bình = `CAST(sum(hop_count_sum) AS double) /
  nullif(sum(traces), 0)`. "Đi qua AS X" = `as_path_names LIKE '%X%'` hoặc kiểm tra số ASN trong `as_path`.
- `traceroute_as_link_hourly`: `step`, `from_asn`, `to_asn`, `from_node`, `to_node`, `traces` (gộp theo quốc gia probe).

## Trả lời

Trả về JSON: `sql` (một câu SELECT Trino) và `explanation` (1–3 câu tiếng Việt: đã dùng bảng nào, lọc gì, tính thế
nào; nêu rõ giả định, ví dụ ngày được chọn). Nếu câu hỏi không trả lời được bằng các bảng trên, đặt `sql` rỗng và giải
thích lý do trong `explanation`.
