{{ config(materialized='table', schema='work', tags=['traceroute_build']) }}
{#- Đường đi theo AS của từng traceroute, gộp theo giờ × cohort × measurement × probe × đường đi.
    - Đường đi AS (as_path): ASN của probe (asn_v4/asn_v6 theo af, từ silver.dim_probe hiện hành) rồi ASN các hop theo
      thứ tự, bỏ hop không có ASN (timeout, IP private, chưa tra) và gộp các hop liền nhau cùng ASN.
    - as_entry_rtt_ms: RTT nhỏ nhất ở hop ĐẦU TIÊN của mỗi AS trên đường đi (NULL cho AS của probe nếu không thấy hop
      nào của nó), lấy từ traceroute đầu tiên của nhóm trong giờ: nhìn chuỗi này thấy RTT tăng mạnh khi vào AS nào.
    - Cohort: probe thuộc probe set đã được nạp traceroute trong ngày (bronze.ingest_manifest), như ping. -#}
WITH hops AS (
    SELECT * FROM {{ ref('fact_traceroute_hop_candidate') }}
),
cohort AS (
    SELECT m.probe_set_version, m.af, m.probe_id
    FROM {{ ref('probe_set_member') }} m
    WHERE m.probe_set_version IN (
        SELECT DISTINCT probe_set_version FROM {{ source('bronze_log', 'ingest_manifest') }}
        WHERE entity = 'traceroute_result_raw' AND ictrl_dt = {{ day_literal() }} AND bronze_status = 'loaded'
    )
),
probe AS (
    SELECT probe_id, country_code, asn_v4, asn_v6
    FROM {{ ref('dim_probe') }}
    WHERE is_current AND NOT is_unknown_member
),
names AS (
    SELECT map_agg(asn, as_name) AS m FROM {{ ref('dim_asn_name') }}
),
results AS (
    -- Một dòng mỗi result: thông tin chung, RTT tới đích (hop là địa chỉ đích, nếu đích trả lời).
    SELECT measurement_id, af, target, probe_id, event_ts, event_hour_utc, ictrl_dt,
           max(hop_count)                                                       AS hop_count,
           bool_or(coalesce(destination_ip_responded, false))                   AS dst_responded,
           min(rtt_min_ms) FILTER (WHERE is_destination)                        AS dst_rtt_ms,
           count_if(ip_scope = 'no_reply')                                      AS hops_no_reply,
           count_if(ip_scope = 'unresolved')                                    AS hops_unresolved
    FROM hops
    GROUP BY 1, 2, 3, 4, 5, 6, 7
),
asn_hops AS (
    SELECT h.measurement_id, h.probe_id, h.event_ts, h.hop, h.hop_asn, h.rtt_min_ms,
           lag(h.hop_asn) OVER (PARTITION BY h.measurement_id, h.probe_id, h.event_ts ORDER BY h.hop) AS prev_asn
    FROM hops h
    WHERE h.hop_asn IS NOT NULL
),
entries AS (
    SELECT measurement_id, probe_id, event_ts,
           array_agg(hop_asn ORDER BY hop)                                      AS hop_asns,
           array_agg(rtt_min_ms ORDER BY hop)                                   AS hop_rtts
    FROM asn_hops
    WHERE prev_asn IS NULL OR prev_asn <> hop_asn
    GROUP BY 1, 2, 3
),
paths AS (
    SELECT r.*, c.probe_set_version, coalesce(p.country_code, 'ZZ') AS country_code,
           CASE r.af WHEN 4 THEN p.asn_v4 ELSE p.asn_v6 END                     AS source_asn,
           coalesce(e.hop_asns, CAST(ARRAY[] AS array(bigint)))                 AS hop_asns,
           coalesce(e.hop_rtts, CAST(ARRAY[] AS array(double)))                 AS hop_rtts
    FROM results r
    JOIN cohort c ON c.af = r.af AND c.probe_id = r.probe_id
    LEFT JOIN probe p ON p.probe_id = r.probe_id
    LEFT JOIN entries e ON e.measurement_id = r.measurement_id AND e.probe_id = r.probe_id AND e.event_ts = r.event_ts
),
seq AS (
    -- Thêm ASN của probe vào đầu nếu hop đầu tiên có ASN không thuộc AS của probe.
    SELECT p.*,
           CASE WHEN source_asn IS NULL OR (cardinality(hop_asns) > 0 AND hop_asns[1] = source_asn) THEN hop_asns
                ELSE concat(ARRAY[source_asn], hop_asns) END                    AS as_seq,
           CASE WHEN source_asn IS NULL OR (cardinality(hop_asns) > 0 AND hop_asns[1] = source_asn) THEN hop_rtts
                ELSE concat(ARRAY[CAST(NULL AS double)], hop_rtts) END          AS rtt_seq
    FROM paths p
),
labelled AS (
    SELECT s.*,
           array_join(transform(as_seq, a -> CAST(a AS varchar)), ' > ')         AS as_path,
           array_join(transform(as_seq, a -> coalesce(element_at(n.m, a), 'AS' || CAST(a AS varchar))), ' > ') AS as_path_names,
           array_join(
               transform(zip(as_seq, rtt_seq), x -> coalesce(element_at(n.m, x[1]), 'AS' || CAST(x[1] AS varchar))
                   || CASE WHEN x[2] IS NULL THEN '' ELSE ' (' || format('%.1f', x[2]) || ' ms)' END), ' > ') AS as_path_rtt
    FROM seq s
    CROSS JOIN names n
)
SELECT
    ictrl_dt,
    event_hour_utc,
    {{ local_hour('event_hour_utc') }}                                         AS event_hour_local,
    probe_set_version,
    measurement_id, af, target,
    probe_id,
    country_code,
    source_asn,
    arbitrary(as_path_names)                                                   AS as_path_names,
    as_path,
    min_by(as_path_rtt, event_ts)                                              AS as_path_rtt,
    arbitrary(cardinality(as_seq))                                             AS as_count,
    arbitrary(coalesce(element_at(n.m, source_asn), 'AS' || CAST(source_asn AS varchar))) AS source_as_name,
    -- Chỉ lưu tổng và số đếm (cộng được qua giờ/probe); trung bình tính lại sau khi gộp (docs/metric-dictionary.md mục 6).
    count(*)                                                                   AS traces,
    count_if(dst_responded)                                                    AS traces_dst_responded,
    sum(hop_count)                                                             AS hop_count_sum,
    sum(dst_rtt_ms)                                                            AS dst_rtt_sum_ms,
    count(dst_rtt_ms)                                                          AS dst_rtt_count,
    sum(hops_no_reply)                                                         AS hops_no_reply,
    sum(hops_unresolved)                                                       AS hops_unresolved,
    '{{ var("run_id") }}'                                                      AS gold_run_id,
    {{ run_ts() }}                                                             AS gold_built_at
FROM labelled
CROSS JOIN names n
GROUP BY ictrl_dt, event_hour_utc, probe_set_version, measurement_id, af, target, probe_id, country_code, source_asn, as_path
