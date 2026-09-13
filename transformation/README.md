# Transformation (dbt + ClickHouse)

This is the production dbt project for the Citi Bike warehouse. It creates:

- `stg_trips_legacy` and `stg_trips_v2` source-version adapters;
- `stg_trips` and `stg_stations` canonical normalization views;
- `dim_station` and `dim_date` dimensions;
- incremental `fct_trips` and `agg_daily_station_demand` marts;
- critical uniqueness/null tests and warning-level duration, value, and coordinate tests.

Run it through the Airflow container after the databases contain data:

```bash
make dbt-build
```

The container invokes `/opt/dbt/bin/dbt` from a dedicated virtual environment so
dbt dependencies cannot conflict with Airflow providers.

The canonical contract follows the 2021-02+ source: ride ID/type, timestamps,
string station IDs, coordinates, and `member_casual`. Legacy-only attributes remain
in `raw_trips` and its adapter but are intentionally excluded from shared marts.
