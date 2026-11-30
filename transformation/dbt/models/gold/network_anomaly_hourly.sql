{{ config(
    materialized='incremental',
    incremental_strategy='replace_day',
    unique_key=['probe_set_version', 'measurement_id', 'event_hour_utc', 'scope', 'group_key', 'metric'],
    tags=['gold_anomaly'],
    properties={'partitioning': "ARRAY['ictrl_dt']", 'format_version': '2'},
) }}
{#- Phát hiện bất thường theo giờ cho từng quốc gia và từng ASN (nhà mạng), mỗi measurement, hai metric: RTT trung bình
    (rtt_mean_ms) và packet loss (packet_loss_pct). Đọc mart Gold ĐÃ CÔNG BỐ (quality_hourly_country/asn): runner chỉ
    chạy model này sau khi ngày var('day') đã ghi xong, nên giờ của ngày đó và N ngày trước đều là bản đã qua kiểm tra.

    Mức nền của một giờ = trung vị các giờ trong var('anomaly_lookback_days') ngày trước đó (cùng nhóm, cùng
    measurement, cùng metric, chỉ giờ đủ mẫu):
      - same_hour   : chỉ các giờ cùng giờ-trong-ngày, khi có >= anomaly_min_same_hour điểm (khử chu kỳ ngày đêm);
      - trailing    : mọi giờ trong cửa sổ, khi có >= anomaly_min_trailing điểm (lúc mới có ít ngày dữ liệu);
      - NULL        : chưa đủ lịch sử, không kết luận.
    robust_z = (giá trị - trung vị) / max(1,4826 × MAD, sàn); sàn tránh chia cho ~0 khi chuỗi gần như hằng
    (loss thường 0%): RTT max(1 ms, 5% mức nền), loss 0,5 điểm phần trăm.
    is_anomaly: đủ mẫu, |robust_z| >= anomaly_z VÀ lệch tuyệt đối đủ lớn (RTT max(N ms, 20% mức nền), loss N điểm %),
    để nhóm có RTT rất ổn định không báo động vì lệch vài ms; loss còn cần số packet mất chênh với mức nền >=
    anomaly_loss_min_excess_packets (nhóm ít probe mất 1-2 packet không tính). Định nghĩa: docs/metric-dictionary.md. -#}
{%- set lookback = var('anomaly_lookback_days') | int -%}
WITH hourly AS (
    SELECT ictrl_dt, event_hour_utc, event_hour_local, probe_set_version, measurement_id, af, target,
           CAST('country' AS varchar) AS scope, country_code AS group_key, country_code AS group_name, country_code,
           CAST(NULL AS varchar) AS isp_type, probes_observed, packets_sent, packets_lost, rtt_count, rtt_sum_ms
    FROM {{ ref('quality_hourly_country') }}
    WHERE country_code <> 'ZZ'
      AND ictrl_dt BETWEEN {{ day_literal() }} - INTERVAL '{{ lookback + 1 }}' DAY AND {{ day_literal() }}
    UNION ALL
    SELECT ictrl_dt, event_hour_utc, event_hour_local, probe_set_version, measurement_id, af, target,
           CAST('asn' AS varchar), CAST(asn AS varchar), isp_name, asn_primary_country,
           isp_type, probes_observed, packets_sent, packets_lost, rtt_count, rtt_sum_ms
    FROM {{ ref('quality_hourly_asn') }}
    WHERE asn <> -1
      AND ictrl_dt BETWEEN {{ day_literal() }} - INTERVAL '{{ lookback + 1 }}' DAY AND {{ day_literal() }}
),
points AS (
    -- Một điểm = (nhóm, measurement, giờ, metric). enough: đủ mẫu để giá trị giờ đó đáng tin.
    SELECT h.*, CAST('rtt_mean_ms' AS varchar) AS metric, CAST(rtt_sum_ms AS double) / rtt_count AS value, rtt_count >= 10 AS enough
    FROM hourly h WHERE rtt_count > 0
    UNION ALL
    SELECT h.*, 'packet_loss_pct', 100e0 * packets_lost / packets_sent, packets_sent >= 30
    FROM hourly h WHERE packets_sent > 0
),
cur AS (
    SELECT * FROM points WHERE ictrl_dt = {{ day_literal() }}
),
history AS (
    -- Điểm lịch sử của từng điểm hiện tại: cùng khóa, trong cửa sổ N ngày trước, chỉ điểm đủ mẫu.
    SELECT c.probe_set_version, c.measurement_id, c.event_hour_utc, c.scope, c.group_key, c.metric,
           p.value, hour(p.event_hour_utc) = hour(c.event_hour_utc) AS same_hour
    FROM cur c
    JOIN points p
      ON p.probe_set_version = c.probe_set_version AND p.measurement_id = c.measurement_id AND p.scope = c.scope
     AND p.group_key = c.group_key AND p.metric = c.metric AND p.enough
     AND p.event_hour_utc < c.event_hour_utc AND p.event_hour_utc >= c.event_hour_utc - INTERVAL '{{ lookback }}' DAY
),
med AS (
    SELECT probe_set_version, measurement_id, event_hour_utc, scope, group_key, metric,
           count(*) FILTER (WHERE same_hour)                         AS n_same,
           approx_percentile(value, 0.5) FILTER (WHERE same_hour)    AS med_same,
           count(*)                                                  AS n_all,
           approx_percentile(value, 0.5)                             AS med_all
    FROM history
    GROUP BY 1, 2, 3, 4, 5, 6
),
baseline AS (
    SELECT probe_set_version, measurement_id, event_hour_utc, scope, group_key, metric,
           CASE WHEN n_same >= {{ var('anomaly_min_same_hour') }} THEN 'same_hour'
                WHEN n_all >= {{ var('anomaly_min_trailing') }} THEN 'trailing' END   AS baseline_kind,
           CASE WHEN n_same >= {{ var('anomaly_min_same_hour') }} THEN med_same
                WHEN n_all >= {{ var('anomaly_min_trailing') }} THEN med_all END     AS baseline_median,
           CASE WHEN n_same >= {{ var('anomaly_min_same_hour') }} THEN n_same
                WHEN n_all >= {{ var('anomaly_min_trailing') }} THEN n_all END       AS baseline_points
    FROM med
),
mad AS (
    -- MAD (median absolute deviation) trên đúng tập điểm đã dùng cho trung vị.
    SELECT h.probe_set_version, h.measurement_id, h.event_hour_utc, h.scope, h.group_key, h.metric,
           approx_percentile(abs(h.value - b.baseline_median), 0.5) AS baseline_mad
    FROM history h
    JOIN baseline b
      ON b.probe_set_version = h.probe_set_version AND b.measurement_id = h.measurement_id
     AND b.event_hour_utc = h.event_hour_utc AND b.scope = h.scope AND b.group_key = h.group_key AND b.metric = h.metric
    WHERE b.baseline_kind = 'trailing' OR h.same_hour
    GROUP BY 1, 2, 3, 4, 5, 6
),
scored AS (
    SELECT c.*, b.baseline_kind, b.baseline_median, b.baseline_points, m.baseline_mad,
           c.value - b.baseline_median AS delta,
           (c.value - b.baseline_median) / greatest(
               1.4826e0 * coalesce(m.baseline_mad, 0e0),
               CASE c.metric WHEN 'rtt_mean_ms' THEN greatest(1e0, 0.05e0 * b.baseline_median) ELSE 0.5e0 END
           ) AS robust_z
    FROM cur c
    LEFT JOIN baseline b
      ON b.probe_set_version = c.probe_set_version AND b.measurement_id = c.measurement_id
     AND b.event_hour_utc = c.event_hour_utc AND b.scope = c.scope AND b.group_key = c.group_key AND b.metric = c.metric
    LEFT JOIN mad m
      ON m.probe_set_version = c.probe_set_version AND m.measurement_id = c.measurement_id
     AND m.event_hour_utc = c.event_hour_utc AND m.scope = c.scope AND m.group_key = c.group_key AND m.metric = c.metric
),
flagged AS (
    SELECT s.*,
           coalesce(s.enough AND s.baseline_kind IS NOT NULL AND abs(s.robust_z) >= {{ var('anomaly_z') }}
               AND CASE s.metric
                       WHEN 'rtt_mean_ms' THEN abs(s.delta) >= greatest({{ var('anomaly_rtt_min_delta_ms') }}e0, 0.2e0 * s.baseline_median)
                       -- loss: thêm điều kiện số packet mất vượt mức nền: nhóm 1 probe (~45 packet/giờ) mất 1 packet đã là 2,2%.
                       ELSE abs(s.delta) >= {{ var('anomaly_loss_min_delta_pct') }}e0
                        AND abs(s.packets_lost - s.baseline_median / 100e0 * s.packets_sent) >= {{ var('anomaly_loss_min_excess_packets') }}e0
                   END, false) AS is_anomaly
    FROM scored s
)
SELECT ictrl_dt, event_hour_utc, event_hour_local, probe_set_version, measurement_id, af, target,
       scope, group_key, group_name, country_code, isp_type, metric,
       value, enough AS sample_ok, probes_observed,
       baseline_kind, baseline_median, baseline_mad, baseline_points, delta, robust_z,
       is_anomaly,
       CASE WHEN is_anomaly THEN CASE WHEN delta > 0 THEN 'up' ELSE 'down' END END AS direction,
       -- critical: tăng mạnh (RTT tăng >= max(50 ms, gấp đôi mức nền) hoặc loss tăng >= 10 điểm %), kiểu đứt cáp/định tuyến vòng.
       CASE WHEN NOT is_anomaly THEN NULL
            WHEN delta > 0 AND CASE metric WHEN 'rtt_mean_ms' THEN delta >= greatest(50e0, baseline_median) ELSE delta >= 10e0 END
                THEN 'critical'
            ELSE 'warning' END                                                         AS severity,
       {{ gold_meta() }}
FROM flagged
