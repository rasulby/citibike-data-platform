{{ config(materialized='view') }}

-- Adapt the immutable legacy source into the v2 canonical contract.
select
    hex(MD5(concat(
        toString(starttime), '|', ifNull(toString(bikeid), ''), '|',
        ifNull(toString(start_station_id), ''), '|', _source_file
    ))) as trip_key,
    cast(null as Nullable(String)) as ride_id,
    cast(null as Nullable(String)) as rideable_type,
    starttime as started_at,
    stoptime as ended_at,
    tripduration as trip_duration_seconds,
    nullIf(replaceRegexpOne(ifNull(toString(start_station_id), ''), '\\.0$', ''), '') as start_station_id,
    start_station_name,
    toFloat64(start_station_latitude) as start_lat,
    toFloat64(start_station_longitude) as start_lng,
    nullIf(replaceRegexpOne(ifNull(toString(end_station_id), ''), '\\.0$', ''), '') as end_station_id,
    end_station_name,
    toFloat64(end_station_latitude) as end_lat,
    toFloat64(end_station_longitude) as end_lng,
    multiIf(usertype = 'Subscriber', 'member', usertype = 'Customer', 'casual', lower(usertype)) as member_casual,
    ifNull(toString(bikeid), '') as legacy_bike_id,
    birth_year as legacy_birth_year,
    gender as legacy_gender,
    'v1_legacy' as source_schema_version,
    _ingested_at as ingested_at,
    _source_file as source_file
from {{ source('raw', 'raw_trips') }}
