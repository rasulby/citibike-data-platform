"""Static regression checks for the Airflow 3 public DAG interface."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_dag_uses_airflow3_task_sdk_and_logical_date():
    source = (PROJECT_ROOT / "orchestration/dags/citibike_pipeline_dag.py").read_text()

    assert "from airflow.sdk import" in source
    assert "get_current_context()[\"logical_date\"]" in source
    assert "airflow.decorators" not in source
    assert "data_interval_start" not in source


def test_versioned_dags_have_deterministic_schema_boundary():
    legacy = (PROJECT_ROOT / "orchestration/dags/citibike_pipeline_dag.py").read_text()
    current = (PROJECT_ROOT / "orchestration/dags/citibike_pipeline_v2_dag.py").read_text()

    assert 'end_date=pendulum.datetime(2021, 1, 1, tz="UTC")' in legacy
    assert 'start_date=pendulum.datetime(2021, 2, 1, tz="UTC")' in current
    assert 'dag_id="citibike_monthly_pipeline_v2"' in current
    assert "from airflow.sdk import" in current
