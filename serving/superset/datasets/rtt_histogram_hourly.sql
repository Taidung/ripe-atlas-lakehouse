-- Histogram RTT kèm tên nhà mạng để filter "Nhà mạng" áp được vào các chart p95.
-- Quy tắc đặt tên giống gold_cohort: -1 = 'Chưa biết', ASN chưa có tên = 'AS<n>'.
SELECT h.*,
       CASE WHEN h.asn = -1 THEN 'Chưa biết' ELSE coalesce(i.isp_name, 'AS' || CAST(h.asn AS varchar)) END AS isp_name
FROM nessie.gold.rtt_histogram_hourly h
LEFT JOIN nessie.ops.asn_info i ON i.asn = h.asn
