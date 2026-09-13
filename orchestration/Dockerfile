FROM apache/airflow:3.3.1-python3.11
COPY requirements.txt /tmp/requirements.txt
COPY transformation/requirements.txt /tmp/dbt-requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.3.1" -r /tmp/requirements.txt

# dbt 1.9 and Airflow 3.3.1 providers require incompatible protobuf versions.
# Keep dbt isolated so installing it cannot downgrade Airflow's dependencies.
USER root
RUN python -m venv /opt/dbt && chown -R airflow:0 /opt/dbt
USER airflow
RUN /opt/dbt/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt
