{{ config(materialized='table', schema='work', tags=['bronze_ping_result_raw']) }}
{#- Mọi dòng staged của các manifest đang chờ, kèm lý do quarantine (NULL = hợp lệ) và cột bảng Bronze.
    Bảng tạm: test kiểm tra lô chạy trên bảng này TRƯỚC khi ghi bronze.ping_result_raw / bronze.quarantine. -#}
{{ bronze_results_checked('ping_result_raw', 'ping') }}
