{{ config(materialized='table', schema='silver', tags=['traceroute_dims']) }}
{#- IP hop traceroute -> ASN, dựng lại toàn bộ ở mỗi lần chạy traceroute từ cache staging (ingestion/hop_asn.py, RIPEstat
    network-info). Chỉ có IP công khai đã tra; IP chưa tra kịp (vượt hạn mức một lần chạy) thì chưa có dòng. -#}
SELECT
    ip,
    try_cast(nullif(asn, '') AS bigint)                                   AS asn,
    nullif(prefix, '')                                                    AS prefix,
    {{ to_ts6("try(from_iso8601_timestamp(looked_up_at))") }}             AS looked_up_at
FROM {{ source('staging_files', 'ref_ip_asn') }}
WHERE ip IS NOT NULL AND ip <> ''
