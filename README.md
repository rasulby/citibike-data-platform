# Jersey City Citi Bike Data Platform

An end-to-end batch platform for historical Jersey City Citi Bike trips. It
downloads monthly archives, preserves both source-schema versions, builds analytical models,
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
| Orchestration | Apache Airflow 3.3.1 |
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

Enable `citibike_monthly_pipeline` for legacy data from 2020-01 through 2021-01.
Enable `citibike_monthly_pipeline_v2` for 2021-02 onward. Both use `catchup=True`
and `max_active_runs=1`, so each pipeline processes its historical months sequentially.

Test January only:

```bash
docker compose exec airflow-scheduler \
  airflow dags test citibike_monthly_pipeline 2020-01-01
```

Test the first v2 month:

```bash
docker compose exec airflow-scheduler \
  airflow dags test citibike_monthly_pipeline_v2 2021-02-01
```

## Versioned pipelines

```text
Before 2021-02: citibike_monthly_pipeline    → raw_trips
2021-02 onward: citibike_monthly_pipeline_v2 → raw_trips_v2
                                                   ↓
                    versioned dbt adapters → canonical stg_trips → marts
```

- `download` retrieves `JC-YYYYMM-citibike-tripdata.csv.zip` and extracts the CSV.
- Each PostgreSQL loader validates only its source version and atomically replaces source-file rows.
- `load_clickhouse` copies that source month into ClickHouse in batches.
- Version-specific dbt staging models map both raw schemas to the current canonical contract.
- `dbt_build` creates shared analytical models and runs data-quality tests.

The boundary is deterministic: logical months through 2021-01 use the legacy DAG;
logical months from 2021-02 use the v2 DAG. Raw tables never union or overwrite one
another. The canonical model maps legacy `Subscriber`/`Customer` values to
`member`/`casual`, derives a stable legacy trip key, and keeps source-version lineage.

When deploying this schema migration over existing marts, rebuild them once so all
historical rows receive the canonical columns and string station-ID type:

```bash
docker compose exec airflow-scheduler bash -lc \
  'DBT_PROFILES_DIR=/opt/airflow/project/transformation DBT_TARGET_PATH=/tmp/citibike-dbt/target DBT_LOG_PATH=/tmp/citibike-dbt/logs /opt/dbt/bin/dbt build --full-refresh --project-dir /opt/airflow/project/transformation'
```

This rebuilds derived ClickHouse models only; neither PostgreSQL nor ClickHouse raw
tables are deleted or rewritten.

dbt runs from an isolated `/opt/dbt` virtual environment inside the Airflow image.
This prevents dbt's Protobuf requirement from conflicting with Airflow 3 providers.

Example source:
`https://s3.amazonaws.com/tripdata/JC-202001-citibike-tripdata.csv.zip`.

## Data models

| Model | Grain | Purpose |
|---|---|---|
| `raw_trips` | One legacy trip | Unchanged pre-2021-02 source records and lineage |
| `raw_trips_v2` | One current trip | Unchanged 2021-02+ source records and lineage |
| `stg_trips_legacy` | One legacy trip | Legacy-to-canonical schema adapter |
| `stg_trips_v2` | One current trip | Current source adapter |
| `stg_trips` | One trip | Unioned canonical contract for downstream consumers |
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
make dbt-build   # Build and test dbt models in the running Airflow container.
make clean       # Delete containers and persistent volumes.
```

The `volume-init`, `clickhouse-init`, `liquibase`, and `airflow-init` services are one-time
initialization jobs and normally finish with exit code 0.

Airflow 3 runs three long-lived components: `airflow-apiserver` serves the UI and
API, `airflow-scheduler` schedules and executes local tasks, and
`airflow-dag-processor` parses DAG files independently.

### Upgrade an existing Airflow 2 installation

Back up the PostgreSQL volume before a production migration. For this local project,
preserve the volume and recreate the Airflow services:

```bash
docker compose down
docker compose build --no-cache airflow-init
docker compose up -d --remove-orphans
docker compose ps
```

`airflow-init` runs the metadata migration through the official image entrypoint.
The obsolete Airflow 2 webserver container is removed by `--remove-orphans`.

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

Phases 0–5 and the source-v2 migration are implemented. The legacy raw path remains
available for reproducible backfills while all shared marts use the v2-shaped canonical model.
