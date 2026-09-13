"""Monthly legacy-schema pipeline for 2020-01 through 2021-01."""

from __future__ import annotations

import os
import subprocess
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="citibike_monthly_pipeline",
    description="Legacy Citi Bike ingestion for months before the 2021-02 schema boundary",
    start_date=pendulum.datetime(2020, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    schedule="@monthly",
    catchup=True, max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["citibike", "legacy", "source-v1"],
)
def citibike_monthly_pipeline():
    @task
    def download() -> str:
        from ingestion.download_csv import download_month

        logical_date = get_current_context()["logical_date"]
        if logical_date is None:
            raise ValueError("This monthly pipeline requires a logical date")
        return download_month(logical_date.year, logical_date.month)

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
            ["/opt/dbt/bin/dbt", "build", "--project-dir", project],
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
