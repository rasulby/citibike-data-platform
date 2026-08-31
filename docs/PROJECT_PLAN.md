# Project Plan — Jersey City Citi Bike Data Platform

## 1. Problem statement

Bike-share operators must rebalance stations when some run out of bicycles while
others run out of empty docks. This platform analyzes historical Jersey City Citi
Bike trips by station and day to identify large inbound and outbound flows.

- Consumer: operations, logistics, and data analysts.
- Supported decision: which stations should receive or release bicycles.
- Primary metric: `net_bike_flow = trips_ended - trips_started`.

## 2. Data source

| Property | Value |
|---|---|
| Source | Public Citi Bike trip-history S3 bucket |
| Base URL | `https://s3.amazonaws.com/tripdata` |
| File rule | `JC-YYYYMM-citibike-tripdata.csv.zip` |
| Supported interval | January through December 2020 |
| Format | One or more CSV files inside a monthly ZIP archive |
| Authentication | None |

Example: `https://s3.amazonaws.com/tripdata/JC-202001-citibike-tripdata.csv.zip`.

The supported legacy schema contains duration, start/end timestamps, station
attributes, bicycle ID, user type, birth year, and gender. The downloader rejects
other years because the source schema changed in 2021.

Known quality risks:

- Birth year can be null or unrealistic.
- Station IDs can be integers, strings, or decimal-looking strings.
- A monthly archive can contain multiple CSV parts.
- Trips near month boundaries can contain dates from an adjacent month.

## 3. Architecture

```mermaid
flowchart LR
    S3["JC monthly ZIP/CSV"] --> DL["Python download and extraction"]
    DL --> PG[("PostgreSQL raw_trips")]
    PG --> BRIDGE["Python batch copy"]
    BRIDGE --> CHRAW[("ClickHouse raw_trips")]
    CHRAW --> STG["dbt staging views"]
    STG --> DQ["dbt data-quality tests"]
    DQ --> MART["Dimensions, fact, and demand mart"]
    AF["Airflow monthly backfill"] -. orchestrates .-> DL
    AF -. orchestrates .-> BRIDGE
    AF -. orchestrates .-> MART
```

Component responsibilities:

- Python download validates the date, caches files, downloads to a temporary path,
  checks ZIP structure, combines split CSV parts, and performs atomic replacement.
- PostgreSQL retains source-aligned raw data and lineage. Liquibase owns its schema.
- The Python bridge copies one source file from PostgreSQL to ClickHouse in batches.
- dbt normalizes types, creates analytical models, and enforces quality rules.
- ClickHouse stores the raw copy and serves analytical tables.
- Airflow schedules, retries, and sequences the monthly pipeline.
- Docker Compose provides a reproducible local environment.

## 4. Technology decisions

| Concern | Choice | Reason |
|---|---|---|
| File ingestion | Python and Requests | Explicit download and validation behavior |
| Raw database | PostgreSQL | Transactional replacement and relational inspection |
| Schema versioning | Liquibase | Repeatable, tracked migrations |
| Analytical database | ClickHouse | Efficient aggregation workloads |
| Transformation | dbt-clickhouse | SQL lineage, incremental models, and tests |
| Orchestration | Apache Airflow | Scheduling, catchup, retries, logs, and UI |
| Infrastructure | Docker Compose | Single-machine reproducibility and persistence |
| Configuration | `.env` | Central settings without committed secrets |

## 5. Data model

### PostgreSQL `raw_trips`

Grain: one source trip per row.

| Columns | Meaning |
|---|---|
| `tripduration` | Duration in seconds |
| `starttime`, `stoptime` | Trip timestamps |
| `start_station_id`, `end_station_id` | Source station identifiers |
| station names and coordinates | Source station attributes |
| `bikeid` | Bicycle identifier |
| `usertype` | `Subscriber` or `Customer` |
| `birth_year`, `gender` | Nullable legacy rider attributes |
| `_ingested_at` | Load timestamp |
| `_source_file` | Monthly lineage and replacement key |

### dbt models

| Model | Materialization | Grain and purpose |
|---|---|---|
| `stg_trips` | view | One normalized trip with hashed `trip_key` |
| `stg_stations` | view | One station using latest known attributes |
| `dim_station` | table | One station |
| `dim_date` | table | One calendar date |
| `fct_trips` | incremental | One analytical trip |
| `agg_daily_station_demand` | incremental | One station and date |

The aggregate contains trips started, trips ended, mean positive duration, net
bicycle flow, and the latest contributing ingestion timestamp.

## 6. Pipeline behavior

The Airflow DAG is bounded to 2020, scheduled monthly, configured with catchup, and
allows one active run at a time:

```text
download → load_postgres → load_clickhouse → dbt_build
```

Idempotency rules:

- An existing non-empty downloaded CSV is reused.
- PostgreSQL replaces all rows for `_source_file` in one transaction.
- ClickHouse deletes the existing source-file slice synchronously before reloading.
- Incremental dbt models use stable unique keys and `delete+insert` behavior.

Failure behavior:

| Failure | Response |
|---|---|
| HTTP error or invalid ZIP | Download task fails and retries |
| Unsupported CSV header | Load fails before PostgreSQL mutation |
| Database connection or insert failure | Current task fails and retries |
| Critical dbt test failure | `dbt_build` and the DAG run fail |
| Warning-level quality failure | Failure rows are retained; build can continue |

## 7. Data-quality strategy

Critical checks:

- Required timestamps and station IDs are not null.
- `trip_key` is not null and unique.
- Station and date keys are unique.
- Fact and staging row counts match.

Warning-level checks:

- Trip duration is positive.
- Duration approximately matches the timestamp difference.
- User type belongs to the expected legacy values.
- Station coordinates fall within the configured regional bounds.

## 8. Delivery phases

| Phase | Delivered scope |
|---|---|
| 0 | Repository, configuration, Docker services, and documentation |
| 1 | Download, schema validation, PostgreSQL raw layer, and Liquibase |
| 2 | PostgreSQL-to-ClickHouse bridge, staging models, and quality tests |
| 3 | Dimensions, fact table, demand mart, and incremental behavior |
| 4 | Bounded monthly Airflow DAG with retries and backfill |
| 5 | Unit tests, CI, contribution workflow, and operational polish |

All planned phases are implemented.

## 9. Risks and limitations

- Only the legacy 2020 schema is supported.
- The public source bucket is an external dependency.
- Cross-database replacement is retry-safe but not one atomic transaction.
- Catchup intentionally creates twelve historical runs.
- Local disk and memory must accommodate downloads and both database copies.
- Warning-failure tables require monitoring during repeated processing.

## 10. Quick start

```bash
cp .env.example .env
docker compose up --build -d
docker compose ps
```

Open <http://localhost:8080>, sign in using `.env`, and enable
`citibike_monthly_pipeline`.

```bash
# Stop and preserve data.
docker compose down

# Destructive clean reset.
docker compose down -v
```
