-- Bất thường kèm isp_name/asn của nhóm nhà mạng, để filter "Nhà mạng" và "ASN" áp được.
-- Dòng cấp quốc gia để NULL: khi lọc theo nhà mạng thì chỉ còn bất thường của nhà mạng đó.
SELECT a.*,
       CASE WHEN a.scope = 'asn' THEN a.group_name END                   AS isp_name,
       CASE WHEN a.scope = 'asn' THEN try_cast(a.group_key AS bigint) END AS asn
FROM nessie.gold.network_anomaly_hourly a
