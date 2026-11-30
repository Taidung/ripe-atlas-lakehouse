{{ config(materialized='table', schema='work', tags=['traceroute_build']) }}
{#- Một dòng = một hop của một result traceroute trong ngày var('day') (giờ VN), tính lại toàn bộ từ Bronze. Được kiểm
    tra rồi mới ghi vào silver.fact_traceroute_hop.
    - Bản nguồn: một result mỗi (measurement, probe, event_ts), chọn như fact_ping_result (fetched_at, stored_ts, sha).
    - hop_ip: IP trả lời nhiều nhất trong các gói của hop (Paris traceroute giữ cùng luồng nên thường chỉ có một);
      hòa thì lấy IP nhỏ nhất theo thứ tự chuỗi. distinct_ips > 1 = cân bằng tải ở hop đó.
    - RTT hop: min/avg/max trên các gói có rtt. Hop chỉ toàn '*' (timeout) có replies = 0, hop_ip NULL.
    - ip_scope: public (có ASN trong dim_ip_asn) | unannounced (đã tra, không prefix nào quảng bá, thường là IXP hoặc
      hạ tầng nội bộ) | private (RFC 1918, CGNAT...) | unresolved (công khai nhưng chưa tra kịp) | no_reply. -#}
WITH bronze AS (
    SELECT * FROM {{ ref('traceroute_result_raw') }} WHERE ictrl_dt = {{ day_literal() }}
),
versions AS (
    SELECT b.*,
        row_number() OVER (
            PARTITION BY measurement_id, probe_id, event_ts
            ORDER BY fetched_at DESC, stored_ts DESC NULLS LAST, raw_sha256 DESC
        ) AS rn
    FROM bronze b
),
results AS (
    SELECT
        record_uid, measurement_id, af, probe_id, event_ts, event_time, ictrl_dt,
        json_extract_scalar(raw_json, '$.dst_addr')                                   AS dst_addr,
        json_extract_scalar(raw_json, '$.from')                                       AS probe_public_addr,
        json_extract_scalar(raw_json, '$.proto')                                      AS proto,
        try_cast(json_extract_scalar(raw_json, '$.paris_id') AS integer)              AS paris_id,
        try_cast(json_extract_scalar(raw_json, '$.destination_ip_responded') AS boolean) AS destination_ip_responded,
        try_cast(json_extract(raw_json, '$.result') AS array(json))                   AS hops
    FROM versions
    WHERE rn = 1
),
hops AS (
    SELECT r.record_uid, r.measurement_id, r.af, r.probe_id, r.event_ts, r.event_time, r.ictrl_dt, r.dst_addr,
           r.probe_public_addr, r.proto, r.paris_id, r.destination_ip_responded,
           try_cast(json_extract_scalar(h, '$.hop') AS integer)                       AS hop,
           json_extract_scalar(h, '$.error')                                          AS hop_error,
           try_cast(json_extract(h, '$.result') AS array(json))                       AS packets_json
    FROM results r
    CROSS JOIN UNNEST(r.hops) AS t(h)
),
packets AS (
    SELECT h.measurement_id, h.probe_id, h.event_ts, h.hop,
           json_extract_scalar(p, '$.from')                                           AS reply_from,
           try_cast(json_extract_scalar(p, '$.rtt') AS double)                        AS rtt,
           json_extract_scalar(p, '$.x') = '*'                                        AS is_timeout
    FROM hops h
    CROSS JOIN UNNEST(h.packets_json) AS t(p)
),
packet_agg AS (
    SELECT measurement_id, probe_id, event_ts, hop,
           count(*)                                                                   AS packets,
           count(rtt)                                                                 AS replies,
           count_if(coalesce(is_timeout, false))                                      AS timeouts,
           count(DISTINCT reply_from)                                                 AS distinct_ips,
           min(rtt) FILTER (WHERE rtt >= 0)                                           AS rtt_min_ms,
           avg(rtt) FILTER (WHERE rtt >= 0)                                           AS rtt_avg_ms,
           max(rtt) FILTER (WHERE rtt >= 0)                                           AS rtt_max_ms
    FROM packets
    GROUP BY 1, 2, 3, 4
),
ip_rank AS (
    SELECT measurement_id, probe_id, event_ts, hop, reply_from,
           row_number() OVER (PARTITION BY measurement_id, probe_id, event_ts, hop ORDER BY count(*) DESC, reply_from) AS rk
    FROM packets
    WHERE reply_from IS NOT NULL
    GROUP BY 1, 2, 3, 4, 5
),
joined AS (
    SELECT h.*, a.packets, a.replies, a.timeouts, a.distinct_ips, a.rtt_min_ms, a.rtt_avg_ms, a.rtt_max_ms,
           i.reply_from AS hop_ip,
           -- Traceroute không tới đích có thêm hop 255 (toàn timeout): không tính vào số hop thật.
           max(CASE WHEN h.hop < 255 THEN h.hop END) OVER (PARTITION BY h.measurement_id, h.probe_id, h.event_ts) AS hop_count
    FROM hops h
    LEFT JOIN packet_agg a
      ON a.measurement_id = h.measurement_id AND a.probe_id = h.probe_id AND a.event_ts = h.event_ts AND a.hop = h.hop
    LEFT JOIN ip_rank i
      ON i.measurement_id = h.measurement_id AND i.probe_id = h.probe_id AND i.event_ts = h.event_ts AND i.hop = h.hop
     AND i.rk = 1
)
SELECT
    {{ sha256_hex("concat_ws('|', 'traceroute_result', CAST(j.measurement_id AS varchar), CAST(j.probe_id AS varchar), CAST(j.event_ts AS varchar))") }} AS result_id,
    j.record_uid,
    j.measurement_id,
    CAST({{ msm_af('j.measurement_id') }} AS integer)                          AS af,
    {{ msm_target('j.measurement_id') }}                                       AS target,
    j.probe_id,
    j.event_ts,
    j.event_time,
    date_trunc('hour', j.event_time)                                           AS event_hour_utc,
    j.ictrl_dt,
    j.hop,
    j.hop_count,
    j.hop = j.hop_count                                                        AS is_last_hop,
    j.hop_error,
    coalesce(j.packets, 0)                                                     AS packets,
    coalesce(j.replies, 0)                                                     AS replies,
    coalesce(j.timeouts, 0)                                                    AS timeouts,
    coalesce(j.distinct_ips, 0)                                                AS distinct_ips,
    j.hop_ip,
    CASE WHEN j.hop_ip IS NULL THEN 'no_reply'
         WHEN d.asn IS NOT NULL THEN 'public'
         WHEN d.ip IS NOT NULL THEN 'unannounced'
         WHEN {{ is_private_ip('j.hop_ip') }} THEN 'private'
         ELSE 'unresolved' END                                                 AS ip_scope,
    d.asn                                                                      AS hop_asn,
    d.prefix                                                                   AS hop_prefix,
    j.rtt_min_ms,
    j.rtt_avg_ms,
    j.rtt_max_ms,
    j.hop_ip = j.dst_addr                                                      AS is_destination,
    j.dst_addr,
    j.destination_ip_responded,
    j.proto,
    j.paris_id,
    '{{ var("run_id") }}'                                                      AS silver_run_id,
    {{ run_ts() }}                                                             AS silver_loaded_at
FROM joined j
LEFT JOIN {{ ref('dim_ip_asn') }} d ON d.ip = j.hop_ip
WHERE j.hop IS NOT NULL
