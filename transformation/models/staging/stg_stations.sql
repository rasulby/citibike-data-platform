{{ config(materialized='view') }}

with stations as (
    select start_station_id as station_id, start_station_name as station_name,
           start_station_latitude as latitude, start_station_longitude as longitude, started_at
    from {{ ref('stg_trips') }} where start_station_id is not null
    union all
    select end_station_id, end_station_name, end_station_latitude, end_station_longitude, ended_at
    from {{ ref('stg_trips') }} where end_station_id is not null
)
select station_id,
       argMax(station_name, started_at) as station_name,
       argMax(latitude, started_at) as latitude,
       argMax(longitude, started_at) as longitude
from stations group by station_id
