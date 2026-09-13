"""Monthly Citi Bike v2 pipeline for 2021-02 onward."""

from __future__ import annotations

import os
import subprocess
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="citibike_monthly_pipeline_v2",
    description="Citi Bike v2 ingestion for 2021-02 onward and canonical model refresh",
    start_date=pendulum.datetime(2021, 2, 1, tz="UTC"),
    schedule="@monthly",
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["citibike", "current", "source-v2"],
)
def citibike_monthly_pipeline_v2():
    @task
    def download() -> str:
        from ingestion.download_csv_v2 import download_month

        logical_date = get_current_context()["logical_date"]
        if logical_date is None:
            raise ValueError("This monthly pipeline requires a logical date")
        return download_month(logical_date.year, logical_date.month)

    @task
    def load_postgres(csv_path: str) -> str:
        from ingestion.load_to_postgres_v2 import load_file

        source_file = Path(csv_path).name
        load_file(csv_path, source_file)
        return source_file

    @task
    def load_clickhouse(source_file: str) -> int:
        from ingestion.load_to_clickhouse_v2 import load_source

        return load_source(source_file)

    @task
    def dbt_build(_row_count: int) -> None:
        project = "/opt/airflow/project/transformation"
        dbt_runtime = "/tmp/citibike-dbt-v2"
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


citibike_monthly_pipeline_v2()
