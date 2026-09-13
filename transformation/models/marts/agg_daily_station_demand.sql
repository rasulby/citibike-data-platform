{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key=['demand_date', 'station_id'], on_schema_change='sync_all_columns') }}

with changed_dates as (
    select distinct demand_date from (
      select toDate(started_at) as demand_date, ingested_at from {{ ref('stg_trips') }}
      union all
      select toDate(ended_at) as demand_date, ingested_at from {{ ref('stg_trips') }}
    )
    {% if is_incremental() %}
    where ingested_at >= (select max(max_ingested_at) from {{ this }})
    {% endif %}
), events as (
    select toDate(started_at) as demand_date, start_station_id as station_id, 1 as starts, 0 as ends,
           trip_duration_seconds, ingested_at from {{ ref('stg_trips') }}
    where start_station_id is not null and toDate(started_at) in (select demand_date from changed_dates)
    union all
    select toDate(ended_at), end_station_id, 0, 1, trip_duration_seconds, ingested_at
    from {{ ref('stg_trips') }}
    where end_station_id is not null and toDate(ended_at) in (select demand_date from changed_dates)
)
select demand_date, station_id, sum(starts) as trips_started, sum(ends) as trips_ended,
       sum(ends) - sum(starts) as net_bike_flow,
       avgIf(trip_duration_seconds, trip_duration_seconds > 0) as avg_trip_duration_seconds,
       max(ingested_at) as max_ingested_at
from events group by demand_date, station_id
