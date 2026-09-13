{{ config(materialized='view') }}

select
    concat('v2:', ride_id) as trip_key,
    ride_id,
    rideable_type,
    started_at,
    ended_at,
    dateDiff('second', started_at, ended_at) as trip_duration_seconds,
    nullIf(start_station_id, '') as start_station_id,
    start_station_name,
    start_lat,
    start_lng,
    nullIf(end_station_id, '') as end_station_id,
    end_station_name,
    end_lat,
    end_lng,
    member_casual,
    cast(null as Nullable(String)) as legacy_bike_id,
    cast(null as Nullable(Int32)) as legacy_birth_year,
    cast(null as Nullable(Int8)) as legacy_gender,
    'v2_current' as source_schema_version,
    _ingested_at as ingested_at,
    _source_file as source_file
from {{ source('raw', 'raw_trips_v2') }}
