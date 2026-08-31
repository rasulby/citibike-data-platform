{{ config(materialized='view') }}

select
    hex(MD5(concat(
        toString(starttime),
        '|', ifNull(toString(bikeid), ''),
        '|', ifNull(toString(start_station_id), ''),
        '|', _source_file
    ))) as trip_key,
    tripduration as trip_duration_seconds,
    starttime as started_at,
    stoptime as ended_at,
    toInt64OrNull(replaceRegexpOne(ifNull(toString(start_station_id), ''), '\\.0$', '')) as start_station_id,
    start_station_name,
    start_station_latitude,
    start_station_longitude,
    toInt64OrNull(replaceRegexpOne(ifNull(toString(end_station_id), ''), '\\.0$', '')) as end_station_id,
    end_station_name,
    end_station_latitude,
    end_station_longitude,
    ifNull(toString(bikeid), '') as bike_id,
    usertype as user_type,
    birth_year,
    gender,
    _ingested_at as ingested_at,
    _source_file as source_file
from {{ source('raw', 'raw_trips') }}
