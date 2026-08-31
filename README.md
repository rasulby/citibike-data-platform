# Jersey City Citi Bike Data Platform

An end-to-end batch platform for historical Jersey City Citi Bike trips. It
downloads monthly 2020 archives, preserves raw records, builds analytical models,
and measures daily bicycle flow by station to support rebalancing decisions.

See [Project Plan](docs/PROJECT_PLAN.md) for architecture and data-model details,
and [Contributing](CONTRIBUTING.md) for the development workflow.

## Architecture

```mermaid
flowchart LR
    S3["Monthly JC Citi Bike ZIP/CSV"] --> ING["Python ingestion"]
    ING --> PG[("PostgreSQL raw layer")]
    PG --> LOAD["Python batch loader"]
    LOAD --> CH[("ClickHouse raw copy")]
    CH --> DBT["dbt staging and marts"]
    DBT --> MART[("ClickHouse serving layer")]
    AF["Apache Airflow"] -. orchestrates .-> ING
    AF -. orchestrates .-> LOAD
    AF -. orchestrates .-> DBT
```

## Technology stack

| Component | Technology |
|---|---|
| Ingestion | Python |
| Raw storage | PostgreSQL 16 |
| Schema migration | Liquibase |
| Warehouse and serving | ClickHouse 24.8 |
| Transformation and tests | dbt with `dbt-clickhouse` |
| Orchestration | Apache Airflow 2.10 |
| Infrastructure | Docker Compose |

## Quick start

Requirements: Docker with Docker Compose and Git.

```bash
# Create local configuration. Do not overwrite an existing .env file.
cp .env.example .env

# Build the Airflow image and start the platform.
docker compose up --build -d

# Check service state and health.
docker compose ps
```

Open Airflow at <http://localhost:8080>. Credentials are configured with
`_AIRFLOW_WWW_USER_USERNAME` and `_AIRFLOW_WWW_USER_PASSWORD` in `.env`.

Enable `citibike_monthly_pipeline` to process all twelve months of 2020. The DAG
uses `catchup=True` and `max_active_runs=1`, so historical months run sequentially.

Test January only:

```bash
docker compose exec airflow-scheduler \
  airflow dags test citibike_monthly_pipeline 2020-01-01
```

## Pipeline

```text
download → load_postgres → load_clickhouse → dbt_build
```

- `download` retrieves `JC-YYYYMM-citibike-tripdata.csv.zip` and extracts the CSV.
- `load_postgres` validates the 2020 schema and atomically replaces source-file rows.
- `load_clickhouse` copies that source month into ClickHouse in batches.
- `dbt_build` creates analytical models and runs data-quality tests.

Example source:
`https://s3.amazonaws.com/tripdata/JC-202001-citibike-tripdata.csv.zip`.

## Data models

| Model | Grain | Purpose |
|---|---|---|
| `raw_trips` | One trip | Source-aligned records with ingestion lineage |
| `stg_trips` | One trip | Clean identifiers, timestamps, and generated `trip_key` |
| `stg_stations` | One station | Deduplicated station attributes |
| `dim_station` | One station | Station dimension |
| `dim_date` | One date | Calendar dimension |
| `fct_trips` | One trip | Incremental analytical fact table |
| `agg_daily_station_demand` | Station and date | Departures, arrivals, and net bicycle flow |

```sql
SELECT demand_date, station_id, trips_started, trips_ended, net_bike_flow
FROM citibike_curated.agg_daily_station_demand
ORDER BY abs(net_bike_flow) DESC
LIMIT 20;
```

`net_bike_flow` is `trips_ended - trips_started`. Negative values indicate that a
station lost bicycles; positive values indicate that it gained bicycles and used docks.

## Common commands

```bash
make             # List Make targets.
make up          # Start services.
make down        # Stop services and preserve data.
make restart     # Restart services.
make ps          # Show service status.
make logs        # Follow logs.
make test        # Run Python unit tests locally.
make dbt-build   # Build and test dbt models locally.
make clean       # Delete containers and persistent volumes.
```

The `data-init`, `liquibase`, and `airflow-init` services are one-time
initialization jobs and normally finish with exit code 0.

## Stop or reset

```bash
# Stop containers and preserve data.
docker compose down

# Start them again.
docker compose up -d

# Destructive: remove all persistent project data.
docker compose down -v
```

## Repository structure

```text
citibike-data-platform/
├── ingestion/              Python download and database loaders
├── transformation/         dbt project, models, and tests
├── orchestration/dags/     Airflow DAG
├── infra/liquibase/        Versioned PostgreSQL schema
├── infra/postgres/init/    Airflow metadata database initialization
├── tests/                  Python unit tests
├── docs/PROJECT_PLAN.md    Architecture and implementation decisions
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Status and limitations

Phases 0–5 are implemented. The pipeline supports only the stable 2020 legacy
schema. Files from 2021 onward use a different schema and are rejected.
