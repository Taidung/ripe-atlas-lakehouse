# Runbook vận hành

Các lệnh dưới đây chạy từ thư mục gốc repo. Trên Git Bash (Windows), đặt `MSYS_NO_PATHCONV=1` trước các lệnh có đường dẫn `/opt/...`.

## Địa chỉ

| Thành phần | URL | Đăng nhập |
|---|---|---|
| Airflow | http://localhost:8090 | user `admin`; mật khẩu tự sinh trong file `/opt/airflow/logs/.auth/simple_auth_manager_passwords.json` (volume `airflow_logs`) |
| Grafana | http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` trong `.env` |
| Prometheus | http://localhost:9090 | — |
| Pushgateway | http://localhost:9091 | — |
| Superset | http://localhost:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Trino | localhost:8081, catalog `nessie` | user tùy ý |
| Nessie | http://localhost:19120 | — |

## Lịch chạy (Airflow)

| DAG | Lịch (UTC) | Việc |
|---|---|---|
| `ripe_atlas_hourly` | `5 * * * *` | Ingest giờ vừa kết thúc + 3 giờ chồng lấn, cộng khoảng bị lỡ nếu lần chạy trước đã cũ (ping + traceroute) → nhánh ping: Bronze → Silver → Gold (gồm mart bất thường); nhánh traceroute: Bronze → `traceroute` (Silver hop + Gold đường đi AS) |
| `ripe_atlas_daily_metadata` | `20 0 * * *` | Snapshot metadata → Bronze → `silver --repair-unknown` → Gold cho hôm qua và hôm nay (giờ VN) |
| `ripe_atlas_reconcile` | `30 2 * * *` | Tải lại cả ngày hôm qua (dữ liệu trễ quá 3 giờ) |
| `ripe_atlas_maintenance` | `30 3 * * *` | Compaction ngày đã đóng; xóa object mồ côi > 48 giờ; xóa log task > 14 ngày |
| `ripe_atlas_backfill` | thủ công | `airflow dags trigger ripe_atlas_backfill -c '{"start":"…Z","end":"…Z","probe_set":"dev-200-v2"}'` |

**Lưu ý khi vận hành DAG:**
- DAG mới **mặc định bị tạm dừng**. Bật bằng lệnh `docker compose exec airflow airflow dags unpause <dag_id>`.
- **Máy tắt hoặc Airflow dừng không làm mất dữ liệu:** kết quả đo vẫn nằm trên RIPE Atlas. Lần chạy `ripe_atlas_hourly`
  đầu tiên sau khi bật lại tự bù từ lần chạy thành công gần nhất (trừ 3 giờ chồng lấn) tới hiện tại, tối đa 48 giờ
  (`orchestration/airflow/dags/ripe_atlas/windows.py`), nên lượt đó chạy lâu hơn bình thường. Khoảng trống dài hơn
  48 giờ: trigger `ripe_atlas_backfill` cho phần còn thiếu.
- **RAM:** `C:\Users\<user>\.wslconfig` giới hạn WSL2 (Docker và Ubuntu dùng chung) ở 8 GB + swap 4 GB và cho WSL trả
  cache về Windows (`autoMemoryReclaim=dropCache`). Không có giới hạn này, WSL giữ RAM làm cache và Windows phải phình
  `pagefile.sys` khi chạy cùng lúc nhiều profile. Đổi file thì chạy `wsl --shutdown` rồi mở lại Docker Desktop.
- Mọi task ghi lakehouse đi qua pool `lakehouse_writer` (1 slot), nên backfill và lịch chạy không ghi đồng thời.
- Container `airflow` chạy 4 tiến trình (api-server, scheduler, dag-processor, triggerer). Một tiến trình thoát thì
  container thoát theo và Docker dựng lại (`restart: unless-stopped`), log có dòng `airflow: một tiến trình đã thoát`.
  Restart count tăng liên tục (`docker inspect ripe-atlas-lakehouse-airflow-1 --format '{{.RestartCount}}'`) thường là
  do máy cạn RAM làm DNS của Docker lỗi (`could not translate host name "airflow-db"`): tắt bớt profile không dùng.
- Task Silver/Gold thất bại với mã thoát 2 nghĩa là **lỗi chất lượng critical**; task này không retry.
- Mỗi lệnh transform (`python -m lakehouse ...`) và mỗi lệnh ingestion (`metadata`, `results`, `backfill`, `incremental`) nhận `--run-type`
  (`scheduled`, `reconcile`, `backfill`, `repair`, `manual`). Không truyền thì: `incremental` = `scheduled`,
  `backfill` = `backfill`, còn lại (kể cả `metadata` chạy tay) = `manual`. DAG luôn truyền rõ (`TransformOperator`
  bắt buộc có `run_type`):
  - hourly: ingest, bronze_results, silver, gold, bronze_traceroute, traceroute = `scheduled`;
  - daily_metadata: ingest_metadata, bronze_metadata = `scheduled`; `silver_repair_unknown`, `gold_recent_days` = `repair`;
  - reconcile = `reconcile`; backfill = `backfill`; maintenance = `scheduled`.
  Mỗi (stage, `scheduled`) chỉ thuộc một task. Nếu hai task dùng chung, lần thành công của task này che lần thất bại
  của task kia trong cảnh báo "job lỗi liên tiếp".
  Metric được đẩy vào group Pushgateway riêng theo `run_type`, và group đó giữ giá trị tới lần chạy cùng loại kế tiếp.
  Vì vậy **mọi cảnh báo dựa trên số liệu job chỉ xét `run_type="scheduled"`**: job lỗi liên tiếp, DQ critical,
  quarantine, độ đầy đủ, API 429. Một lần backfill hay chạy tay (kể cả lần cố ý bị chặn) không làm cảnh báo bắn mãi,
  cũng không che lỗi của lịch chạy chính.
  Lỗi của reconcile, backfill, chạy tay không sinh cảnh báo: xem trên Airflow, hoặc chọn biến `Loại lần chạy`
  trên dashboard "RIPE Atlas Pipeline" (mặc định `scheduled`).
  `tests/integration/dq_block_on_branch.sh` chạy job với `PUSHGATEWAY_URL` rỗng nên không đẩy metric.
- `bronze_ingest.py --entity metadata` chỉ xét manifest của 3 ngày gần nhất (`--lookback-days`). Manifest cũ hơn
  chưa nạp thì chạy lại với `--lookback-days N` hoặc `--start/--end`.
- Sau khi nâng cấp lên bản có `run_type` trong grouping key, xoá các group cũ không có `run_type` một lần:
  `for s in bronze_results bronze_metadata silver gold maintenance; do for g in "" /outcome/success /outcome/failure; do curl -X DELETE "http://localhost:9091/metrics/job/ripe_pipeline/stage/$s$g"; done; done`
  (đã chạy trên stack local ngày 2026-11-19; group `staging_cleanup` cố ý không có `run_type`, giữ nguyên).

### Task Airflow lỗi `PermissionError: [Errno 13] Permission denied` khi gọi Docker

Log có `DockerException: Error while fetching server API version ... Permission denied`: user `airflow` (uid 50000)
không thuộc nhóm sở hữu `/var/run/docker.sock`, nên operator không chạy được container ingestion hay transform.
GID của socket khác nhau theo máy và có thể đổi sau khi Docker Desktop khởi động lại (đã gặp 0, rồi 1001 ngày 20/11).

1. Xem GID hiện tại:
   ```bash
   docker run --rm -v /var/run/docker.sock:/var/run/docker.sock alpine stat -c %g /var/run/docker.sock
   ```
2. Đặt `DOCKER_GID=<số đó>` trong `.env` (mặc định 1001), rồi tạo lại container: `docker compose --profile orchestration up -d airflow`.
3. Kiểm tra: `docker compose exec airflow id` phải liệt kê GID đó trong `groups`.
4. Task đang `up_for_retry` sẽ tự chạy lại; task đã `failed` thì Clear trong giao diện Airflow.

### Task ingestion/transform trong Airflow lỗi `exited with code 2`

Với ingestion, mã 2 là lỗi tham số dòng lệnh. Airflow chạy **code đóng sẵn trong image** `ripe-atlas-ingestion:0.2`
và `ripe-atlas-transform:0.1`, không đọc thư mục `ingestion/`, `transformation/` trong repo. Sửa code mà chưa build lại image
thì DAG có thể gọi tham số mà image cũ chưa biết (đã gặp ngày 20/11 với `--run-type`). Với transform silver/gold, mã 2
nghĩa là lỗi chất lượng critical: xem mục [DQ critical](#ripe-dq-critical).

```bash
docker compose --profile jobs build ingestion transform
```

Sau đó Clear task lỗi trong Airflow. **Mỗi lần sửa `ingestion/` hoặc `config/probe_sets/`, build lại image này.**

## Cảnh báo

<a id="ripe-job-failing"></a>
### Job pipeline lỗi liên tiếp (critical)

1. Mở Airflow → DAG `ripe_atlas_hourly` → task đỏ → Log.
2. Lọc log JSON theo `run_id`:
   ```bash
   docker compose exec airflow bash -c "grep -rh '\"event\": \"window_failed\"' /opt/airflow/logs | tail"
   ```
3. Phân loại nguyên nhân:
   - **HTTP 4xx** (ví dụ 404 measurement): lỗi cấu hình, không retry được. Metric `ripe_api_requests{status_class="4xx"}`;
     body quá lớn là `too_large`, body không parse được là `invalid_body`.
   - **429/5xx/mạng** đã hết số lần retry: chờ, rồi chạy lại.
   - **Transform mã 2:** xem mục [DQ critical](#ripe-dq-critical).
4. Sau khi sửa: **Clear** task trong Airflow, hoặc chạy backfill cho các giờ bị lỡ.

   Vì manifest là checkpoint nên chỉ phần còn thiếu được làm lại, không sinh bản ghi trùng.

<a id="ripe-gold-stale"></a>
### Gold trễ quá 2 giờ (critical)

- **SLO đề xuất:** event mới nhất trong Gold không quá 7.200 giây (2 giờ) so với hiện tại.
- **Kiểm tra theo thứ tự:**
  1. DAG hourly có chạy không: DAG có đang bị pause, scheduler có healthy (`/api/v2/monitor/health`).
  2. Task nào chậm hoặc lỗi.
  3. Bảng `ops.partition_status` có partition bị `blocked` không.
- **Bù dữ liệu:** trigger `ripe_atlas_backfill` cho khoảng giờ bị trễ.

<a id="ripe-measurement-missing-data"></a>
### Thiếu dữ liệu theo measurement (warning)

1. Xem chart "Tình trạng xử lý theo giờ" trên Superset, hoặc chạy:
   ```sql
   SELECT event_hour_local, measurement_id, data_state, results_total_raw, expected_results
   FROM nessie.gold.coverage_hourly ORDER BY event_hour_utc DESC LIMIT 40;
   ```
2. Đọc `data_state`:
   - `processed_no_results`: API trả rỗng (hiếm với built-in measurement). Thử lại sau và so với trang measurement trên RIPE Atlas.
   - Độ đầy đủ thấp nhưng `measured`: probe ngừng hoạt động hàng loạt, hoặc thiếu nhóm probe (xem `manifest.requests`).

<a id="ripe-dq-critical"></a>
### Kiểm tra chất lượng critical thất bại (critical)

- Partition **đã bị chặn công bố**. Bản công bố trước đó vẫn được giữ nguyên: `snapshot_id` trong
  `ops.partition_status` vẫn trỏ tới snapshot cũ, Gold tiếp tục dựng từ bản đó (cột `reason` của Gold ghi chú lại).
  Xem bản đang được dùng:
  ```sql
  SELECT table_name, ictrl_dt, measurement_id, status, snapshot_id, reason
  FROM nessie.ops.partition_status WHERE status IN ('blocked', 'blocked_upstream') ORDER BY ictrl_dt DESC;
  ```
- Xem chi tiết:
  ```sql
  SELECT checked_at, table_name, partition_scope, check_name, observed_value, details
  FROM nessie.ops.dq_result WHERE NOT success AND severity = 'critical' ORDER BY checked_at DESC;
  ```
- Xem test và bảng liên quan trên dbt docs (`docs/governance.md`); SQL của test nằm ở `transformation/dbt/models/*/*.yml`,
  `transformation/dbt/tests/`, `transformation/dbt/macros/tests.sql`.
- Có thể tái hiện an toàn trên một nhánh Nessie, xem `tests/integration/dq_block_on_branch.sh`.
- Sửa nguồn (logic hoặc dữ liệu), rồi chạy lại `docker compose --profile jobs run --rm transform silver --dates <ngày>`.

<a id="ripe-disk-almost-full"></a>
### Đĩa dữ liệu Docker sắp đầy (warning)

- Giới hạn thật là ổ **D:** của host (Docker data ở `D:\DockerImage`).
  ```powershell
  Get-PSDrive D
  ```
  ```bash
  docker system df
  ```
- Giải phóng theo thứ tự an toàn:
  1. `docker builder prune` (chỉ xóa build cache).
  2. Nếu dùng nhiều nhánh Nessie thì chạy Nessie GC (xem dưới).
  3. Rút ngắn retention staging (thao tác thủ công, có xác nhận).

<a id="ripe-service-down"></a>
### Service không phản hồi (critical)

```bash
docker compose ps
docker compose logs --tail 100 <service>
```

RAM theo container (cAdvisor không dùng được trên Docker Desktop + containerd):

```bash
docker stats --no-stream
```

Trino bị chiếm tài nguyên quá lâu: giới hạn truy vấn đã có trong `serving/trino/config.properties`. Nếu vẫn treo thì khởi động lại; Trino không giữ state:

```bash
docker compose --profile analytics restart trino
```

<a id="ripe-api-rate-limited"></a>
### RIPE Atlas API trả 429 nhiều (warning)

- Client đã tôn trọng `Retry-After`.
- Giảm `ATLAS_CONCURRENCY` (mặc định 2) hoặc `PROBE_CHUNK_SIZE` trong `.env`, rồi tạo lại container Airflow.

<a id="ripe-quarantine"></a>
### Có bản ghi bị quarantine (warning)

```sql
SELECT reason, count(*) FROM nessie.bronze.quarantine WHERE reprocess_status = 'pending' GROUP BY 1;
```

Sửa logic, rồi chạy lại:

```bash
docker compose --profile jobs run --rm transform bronze --entity ping_result_raw --start … --end … --reprocess
```

<a id="ripe-network-anomaly"></a>
### Bất thường chất lượng mạng (warning / critical)

Cảnh báo về **mạng được đo**, không phải lỗi pipeline: một quốc gia hoặc nhà mạng có RTT/loss tăng mạnh so với mức nền
7 ngày trước (`gold.network_anomaly_hourly`, định nghĩa ở docs/metric-dictionary.md mục 4b). Mức độ lấy từ nhãn
`severity` của series.

1. Xem chart "Bất thường gần đây" trên Superset, hoặc:
   ```sql
   SELECT event_hour_local, scope, group_name, country_code, measurement_id, metric, value, baseline_median,
          robust_z, probes_observed
   FROM nessie.gold.network_anomaly_hourly
   WHERE is_anomaly AND direction = 'up' ORDER BY event_hour_utc DESC, robust_z DESC LIMIT 50;
   ```
2. Phân loại:
   - **Nhiều nhóm cùng vùng, cùng giờ** (vd mọi nhà mạng VN tăng RTT): sự cố diện rộng, thường là đứt cáp biển hoặc
     định tuyến quốc tế. Đối chiếu tin tức, trang trạng thái nhà mạng, và đường đi trong `gold.traceroute_path_hourly`.
   - **Một nhóm 1 probe:** có thể là sự cố của chính probe (mạng nhà, IPv6 chập chờn). Xem `probes_observed` và chart
     "Drill-down theo probe".
   - **Chỉ một target (K-root hoặc F-root):** anycast đổi instance trả lời; không phải sự cố đường truyền chung.
3. Không có hành động sửa trong pipeline. Ngưỡng báo quá nhiều hoặc quá ít: chỉnh vars `anomaly_*` trong
   `transformation/dbt/dbt_project.yml`, build lại image transform, rồi chạy lại Gold cho các ngày cần tính lại.

<a id="traceroute-hop-asn"></a>
### Traceroute: hop chưa có ASN

ASN của IP các hop được tra qua RIPEstat ở cuối mỗi lệnh ingestion có traceroute, cache tại
`s3://staging/ripe_atlas/ref_ip_asn/ip_asn.csv.gz` và `ref_asn_name/asn_name.csv.gz`. Mỗi lệnh tra tối đa
`HOP_ASN_MAX_LOOKUPS` IP mới (mặc định 3000; lần đầu có khoảng 3.400 IP, mất khoảng 4 phút). Lỗi tra cứu không làm
lệnh ingestion thất bại (log `hop_asn_failed`): IP còn thiếu được tra ở lần chạy sau.

- Tỷ lệ hop công khai chưa có ASN: metric `ripe_traceroute_hop_unresolved_ratio`, hoặc
  `SELECT ip_scope, count(*) FROM nessie.silver.fact_traceroute_hop GROUP BY 1` (`unresolved` = chưa tra kịp).
- Hop đã tra mới có ASN ở lần chạy `traceroute` kế tiếp (`silver.dim_ip_asn` dựng lại mỗi lần). Muốn cập nhật ngay
  cho các ngày cũ: `docker compose --profile jobs run --rm transform traceroute --dates <ngày>`.
- `unannounced` = IP công khai nhưng không prefix nào quảng bá (thường là IXP); không phải lỗi.

## Log

- **Mọi service:** Docker driver `json-file`, xoay vòng 10 MB × 5 file (tối đa ~50 MB mỗi service; cấu hình `x-logging` trong `docker-compose.yaml`).
- **Job ingestion và transform:** mỗi sự kiện là một dòng JSON có `ts`, `stage`, `event`, `run_id`, `measurement_id`, cửa sổ, số đếm, `error`.
- **Log task Airflow:** volume `airflow_logs` (`/opt/airflow/logs`); DAG maintenance xóa file > 14 ngày.
- **Chưa có log backend tập trung** (Loki/ELK); Prometheus **không** lưu log.

Tra cứu:

```bash
docker compose exec airflow bash -c "grep -rh '\"stage\": \"silver\"' /opt/airflow/logs"   # log của container transform nằm trong log task
docker compose exec airflow bash -c "grep -rh '\"run_id\": \"<run_id>\"' /opt/airflow/logs"
```

## Retention, dọn dẹp, reset

| Dữ liệu | Retention | Cơ chế |
|---|---|---|
| Staging (object, manifest, index) | Giữ để replay | Chỉ tự động xóa **object mồ côi** > 48 giờ (`python -m ingestion cleanup --apply`) |
| Iceberg (Bronze/Silver/Gold/ops) | Giữ | Compaction hằng ngày (`python -m lakehouse maintenance`: `ALTER TABLE ... EXECUTE optimize`) |
| Prometheus | 15 ngày hoặc 2 GB | Cờ `--storage.tsdb.retention.*` |
| Log container | 50 MB/service | json-file rotation |
| Log task Airflow | 14 ngày | DAG maintenance |

<a id="nessie-gc"></a>
**Snapshot và file Iceberg cũ:**
- **Không** dùng `expire_snapshots` hay `remove_orphan_files` của Iceberg với catalog Nessie, vì file có thể vẫn được nhánh hoặc tag khác tham chiếu.
- Dùng Nessie GC: công cụ `nessie-gc`, phiên bản khớp Nessie 0.108.8. **Chưa triển khai** trong đồ án.

**Reset môi trường:**
- `docker compose --profile all down` dừng service, **giữ dữ liệu**.
- `docker compose --profile all down -v` **xóa toàn bộ volume**: staging, warehouse, lịch sử Nessie, metadata Superset/Airflow/Grafana và dữ liệu Prometheus. Không khôi phục được.
- Chỉ xóa một phần, ví dụ dữ liệu giám sát:
  ```bash
  docker compose --profile monitoring down
  docker volume rm ripe-atlas-lakehouse_prometheus_data
  ```

**Đổi probe set hoặc schema Gold:**
- Từ 2026-11-22 chỉ còn probe set `dev-200-v2`; thành viên của `dev-200-v1` và `strat-k2-c100-v1` đã bị xoá khỏi seed
  `probe_set_member`. Bronze/Silver của hai set cũ (nếu máy còn) vẫn đọc được, nhưng **Gold không dựng lại được** cho
  chúng. Ngày nào có manifest của probe set không còn trong seed thì `gold` **chặn cả ngày** (`blocked`, mã thoát 2,
  `reason` ghi tên probe set) và giữ nguyên Gold đã công bố, thay vì ghi bảng nháp rỗng đè lên. Ngày trộn set cũ và
  `dev-200-v2` (ví dụ 22/11 trên máy chưa reset) cũng bị chặn: muốn bỏ hẳn dữ liệu cũ thì reset bằng `down -v` rồi nạp lại.
- Mart Gold có `on_schema_change: append_new_columns`: thêm cột mới (ví dụ `isp_name`, `isp_type`) được tự `ALTER TABLE
  ADD COLUMN` ở lần chạy `gold` kế tiếp. Các ngày chưa tính lại có `NULL` ở cột mới; tính lại bằng
  `docker compose --profile jobs run --rm transform gold --dates <ngày>`. Bỏ cột hoặc đổi kiểu cột thì vẫn phải xoá bảng
  Gold (`DROP TABLE lakehouse.gold.<mart>` bằng user `transform`) rồi chạy lại `gold` cho mọi ngày.
- Seed `asn_info` (tên nhà mạng) được nạp lại bằng `dbt build` khi nội dung khác file CSV; test `unique`/`not_null` của
  `asn` chạy kèm, ASN trùng làm job `gold` thất bại thay vì nhân đôi số liệu.

## Quyền truy cập

| Thành phần | Quyền |
|---|---|
| Ingestion | identity S3 `atlas-ingest`: chỉ đọc/ghi bucket `staging` |
| Trino catalog `lakehouse`, `staging` | `atlas-processing`: đọc `staging`, ghi `warehouse`; chỉ user `transform` dùng được (`serving/trino/rules.json`) |
| Trino catalog `nessie` | `atlas-reader`: chỉ đọc `warehouse` (đã kiểm chứng: ghi bị từ chối) |
| Container transform | `atlas-processing` để liệt kê/đọc manifest trên staging |
| Airflow | Chỉ giữ khóa ingestion và `atlas-processing` để chuyển tiếp cho container |
| docker.sock mount vào Airflow | Quyền tương đương root trên Docker host; chỉ chấp nhận cho môi trường local (ADR-0002) |
