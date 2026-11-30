{{ config(materialized='table', schema='silver', tags=['traceroute_dims']) }}
{#- Tên ASN cho đường đi traceroute: ưu tiên seed asn_info (tên gọn viết tay/PeeringDB của ASN probe), còn lại tên
    đăng ký từ RIPEstat (as-overview) bỏ mã handle ("LEVEL3 - Level 3 Parent, LLC" -> "Level 3 Parent, LLC",
    "K-ROOT-SERVER Reseaux IP ..." -> "Reseaux IP ..."). -#}
WITH holders AS (
    SELECT try_cast(asn AS bigint) AS asn, nullif(holder, '') AS holder
    FROM {{ source('staging_files', 'ref_asn_name') }}
),
all_asn AS (
    SELECT asn FROM holders WHERE asn IS NOT NULL
    UNION
    SELECT asn FROM {{ ref('asn_info') }}
)
SELECT
    a.asn,
    coalesce(
        i.isp_name,
        -- như holder_name() của scripts/build_asn_info_seed.py: "<HANDLE> - <mô tả>" hoặc "<HANDLE> <mô tả>" -> mô tả
        CASE WHEN strpos(h.holder, ' - ') > 0 THEN trim(substr(h.holder, strpos(h.holder, ' - ') + 3))
             WHEN regexp_like(h.holder, '^(\S*-\S*|[^a-z\s]+) \S') THEN regexp_replace(h.holder, '^\S+\s+', '')
             ELSE h.holder END,
        'AS' || CAST(a.asn AS varchar)
    )                                                                     AS as_name,
    coalesce(h.holder, i.as_holder)                                       AS as_holder,
    i.isp_type,
    CASE WHEN i.asn IS NOT NULL THEN 'asn_info' WHEN h.holder IS NOT NULL THEN 'ripestat' ELSE 'none' END AS name_source
FROM all_asn a
LEFT JOIN holders h ON h.asn = a.asn
LEFT JOIN {{ ref('asn_info') }} i ON i.asn = a.asn
