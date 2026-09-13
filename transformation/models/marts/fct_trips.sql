{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='trip_key', on_schema_change='sync_all_columns') }}

select
    trip_key, ride_id, rideable_type, started_at, ended_at, toDate(started_at) as trip_date,
    start_station_id, end_station_id, member_casual, trip_duration_seconds,
    source_schema_version, source_file, ingested_at
from {{ ref('stg_trips') }}
{% if is_incremental() %}
where ingested_at >= (select max(ingested_at) from {{ this }})
{% endif %}
