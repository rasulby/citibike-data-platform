"""Monthly, retry-safe Citi Bike pipeline for the supported 2020 dataset."""

from __future__ import annotations

import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task


@dag(
    dag_id="citibike_monthly_pipeline",
    description="NYC Citi Bike monthly ingestion, warehouse loading, transformation, and tests",
    start_date=datetime(2020, 1, 1), end_date=datetime(2021, 1, 1), schedule="@monthly",
    catchup=True, max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["citibike", "production-pipeline"],
)
def citibike_monthly_pipeline():
    @task
    def download(data_interval_start=None) -> str:
        from ingestion.download_csv import download_month
        return download_month(data_interval_start.year, data_interval_start.month)

    @task
    def load_postgres(csv_path: str) -> str:
        from ingestion.load_to_postgres import load_file
        source_file = Path(csv_path).name
        load_file(csv_path, source_file)
        return source_file

    @task
    def load_clickhouse(source_file: str) -> int:
        from ingestion.load_to_clickhouse import load_source
        return load_source(source_file)

    @task
    def dbt_build(_row_count: int) -> None:
        project = "/opt/airflow/project/transformation"
        dbt_runtime = "/tmp/citibike-dbt"
        Path(dbt_runtime).mkdir(parents=True, exist_ok=True)
        subprocess.run(
            ["dbt", "build", "--project-dir", project],
            env={
                **os.environ,
                "DBT_PROFILES_DIR": project,
                "DBT_TARGET_PATH": f"{dbt_runtime}/target",
                "DBT_LOG_PATH": f"{dbt_runtime}/logs",
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
                "DO_NOT_TRACK": "1",
            },
            check=True,
        )

    dbt_build(load_clickhouse(load_postgres(download())))


citibike_monthly_pipeline()
