{{ config(
    materialized='incremental',
    incremental_strategy='replace_day',
    unique_key=['measurement_id', 'probe_id', 'event_ts', 'hop'],
    schema='silver',
    on_schema_change='append_new_columns',
    tags=['traceroute_publish'],
    properties={'partitioning': "ARRAY['ictrl_dt']", 'format_version': '2'},
) }}
-- Bản công bố: thay cả ngày (var day) bằng bảng nháp đã qua kiểm tra, một MERGE (macros/publish.sql).
SELECT * FROM {{ ref('fact_traceroute_hop_candidate') }}
