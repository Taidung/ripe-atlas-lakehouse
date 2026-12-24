-- Đường đi traceroute; nhà mạng nguồn đặt tên cột như các mart ping để dùng chung filter "Nhà mạng" và "ASN".
SELECT t.*,
       coalesce(t.source_as_name, 'Chưa biết') AS isp_name,
       coalesce(t.source_asn, -1)              AS asn
FROM nessie.gold.traceroute_path_hourly t
