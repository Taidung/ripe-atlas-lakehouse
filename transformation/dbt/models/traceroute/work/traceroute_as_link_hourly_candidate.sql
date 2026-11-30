{{ config(materialized='table', schema='work', tags=['traceroute_build']) }}
{#- Cạnh AS -> AS liền nhau trên đường đi (từ traceroute_path_hourly_candidate), gộp theo giờ × cohort × measurement ×
    quốc gia probe × bước. Dùng cho biểu đồ Sankey: node = "<bước>. <tên AS>" nên cùng một AS ở hai bước khác nhau là
    hai node (Sankey không cho vòng lặp). Chỉ giữ 8 bước đầu. traces = số traceroute đi qua cạnh đó. -#}
WITH paths AS (
    SELECT * FROM {{ ref('traceroute_path_hourly_candidate') }} WHERE as_count >= 2
),
names AS (
    SELECT map_agg(asn, as_name) AS m FROM {{ ref('dim_asn_name') }}
),
edges AS (
    SELECT p.ictrl_dt, p.event_hour_utc, p.event_hour_local, p.probe_set_version, p.measurement_id, p.af, p.target,
           p.country_code, p.traces,
           CAST(i AS integer)                                                   AS step,
           CAST(split(p.as_path, ' > ')[i] AS bigint)                           AS from_asn,
           CAST(split(p.as_path, ' > ')[i + 1] AS bigint)                       AS to_asn
    FROM paths p
    CROSS JOIN UNNEST(sequence(1, least(p.as_count - 1, 8))) AS t(i)
)
SELECT
    e.ictrl_dt, e.event_hour_utc, e.event_hour_local, e.probe_set_version, e.measurement_id, e.af, e.target,
    e.country_code, e.step, e.from_asn, e.to_asn,
    CAST(e.step AS varchar) || '. ' || coalesce(element_at(n.m, e.from_asn), 'AS' || CAST(e.from_asn AS varchar))     AS from_node,
    CAST(e.step + 1 AS varchar) || '. ' || coalesce(element_at(n.m, e.to_asn), 'AS' || CAST(e.to_asn AS varchar))     AS to_node,
    sum(e.traces)                                                               AS traces,
    '{{ var("run_id") }}'                                                       AS gold_run_id,
    {{ run_ts() }}                                                              AS gold_built_at
FROM edges e
CROSS JOIN names n
GROUP BY e.ictrl_dt, e.event_hour_utc, e.event_hour_local, e.probe_set_version, e.measurement_id, e.af, e.target,
         e.country_code, e.step, e.from_asn, e.to_asn, n.m
