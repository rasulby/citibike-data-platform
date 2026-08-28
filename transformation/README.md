# Transformation (dbt + ClickHouse)

This is the production dbt project for the Citi Bike warehouse. It creates:

- `stg_trips` and `stg_stations` normalization views;
- `dim_station` and `dim_date` dimensions;
- incremental `fct_trips` and `agg_daily_station_demand` marts;
- critical uniqueness/null tests and warning-level duration, value, and coordinate tests.

Run it locally after the databases contain data:

```bash
DBT_PROFILES_DIR=transformation dbt build --project-dir transformation
```
