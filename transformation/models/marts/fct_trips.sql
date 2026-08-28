{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='trip_key') }}

select
    trip_key, started_at, ended_at, toDate(started_at) as trip_date,
    start_station_id, end_station_id, bike_id, user_type, birth_year, gender,
    trip_duration_seconds, source_file, ingested_at
from {{ ref('stg_trips') }}
{% if is_incremental() %}
where ingested_at >= (select max(ingested_at) from {{ this }})
{% endif %}
