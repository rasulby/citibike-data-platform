"""
Citi Bike aylıq pipeline DAG-ı.

Phase 4-də real task-larla (download -> load -> transform -> test)
tamamlanacaq. Hazırda skelet strukturu göstərir ki, Airflow DAG-ı
tanıyır və UI-də görünür.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


def placeholder_task(**context):
    """Phase 1-4-də real ingestion/load/transform çağırışları ilə əvəz olunacaq."""
    print("Placeholder task işlədi — real məntiq sonrakı fazalarda əlavə olunacaq.")


with DAG(
    dag_id="citibike_monthly_pipeline",
    description="NYC Citi Bike aylıq ingestion -> load -> transform pipeline",
    start_date=datetime(2020, 1, 1),
    schedule_interval="@monthly",
    catchup=True,
    max_active_runs=1,
    tags=["citibike", "phase0-skeleton"],
) as dag:

    download = PythonOperator(
        task_id="download_csv",
        python_callable=placeholder_task,
    )

    load_to_postgres = PythonOperator(
        task_id="load_to_postgres",
        python_callable=placeholder_task,
    )

    load_to_clickhouse = PythonOperator(
        task_id="load_postgres_to_clickhouse",
        python_callable=placeholder_task,
    )

    dbt_run = PythonOperator(
        task_id="dbt_run",
        python_callable=placeholder_task,
    )

    dbt_test = PythonOperator(
        task_id="dbt_test",
        python_callable=placeholder_task,
    )

    download >> load_to_postgres >> load_to_clickhouse >> dbt_run >> dbt_test
