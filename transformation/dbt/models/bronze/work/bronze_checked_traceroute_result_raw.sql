{{ config(materialized='table', schema='work', tags=['bronze_traceroute_result_raw']) }}
{#- Như bronze_checked_ping_result_raw, cho result traceroute (measurement 5001/5004/6001/6004). -#}
{{ bronze_results_checked('traceroute_result_raw', 'traceroute') }}
