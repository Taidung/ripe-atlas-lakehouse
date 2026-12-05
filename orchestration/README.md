# orchestration/: Airflow (profile `orchestration`)

Airflow 3 standalone. Thư mục `airflow/dags` được mount vào `/opt/airflow/dags`.
Mỗi task chạy một container mới từ image `ripe-atlas-ingestion` hoặc `ripe-atlas-transform` qua Docker SDK (socket Docker được mount vào).

| File | Vai trò |
|---|---|
| `airflow/dags/ripe_atlas_dags.py` | Khai báo DAG: ingestion theo giờ → Bronze → Silver → Gold; bảo trì Iceberg |
| `airflow/dags/ripe_atlas/windows.py` | Khoảng giờ của lần chạy hourly, tự bù khoảng trống khi lịch bị gián đoạn (tối đa 48 giờ); test ở `tests/orchestration` |
| `airflow/dags/ripe_atlas/operators.py` | `IngestionOperator` và `TransformOperator` (`python -m lakehouse <lệnh>`), cùng lớp nền `DockerJobOperator` |
| `airflow/dags/.airflowignore` | Không để Airflow parse package `ripe_atlas/` như một DAG |

Pool `lakehouse_writer` (1 slot): mọi task ghi lakehouse chạy tuần tự, kể cả khi backfill trùng lịch chạy.
Pool `atlas_api` (1 slot): mọi task gọi RIPE Atlas API chạy tuần tự.
Cách vận hành, rerun và backfill: `docs/runbook.md`.
