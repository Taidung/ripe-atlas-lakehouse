{{ config(
    materialized='incremental',
    incremental_strategy='replace_day',
    unique_key=['probe_set_version', 'measurement_id', 'event_hour_utc', 'country_code', 'step', 'from_asn', 'to_asn'],
    schema='gold',
    on_schema_change='append_new_columns',
    tags=['traceroute_publish'],
    properties={'partitioning': "ARRAY['ictrl_dt']", 'format_version': '2'},
) }}
-- Bản công bố: thay cả ngày (var day) bằng bảng nháp đã qua kiểm tra, một MERGE (macros/publish.sql).
SELECT * FROM {{ ref('traceroute_as_link_hourly_candidate') }}
