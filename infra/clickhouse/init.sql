CREATE TABLE IF NOT EXISTS raw_trips (
    tripduration Nullable(Int32), starttime DateTime, stoptime DateTime,
    start_station_id Nullable(String), start_station_name Nullable(String),
    start_station_latitude Nullable(Decimal64(8)), start_station_longitude Nullable(Decimal64(8)),
    end_station_id Nullable(String), end_station_name Nullable(String),
    end_station_latitude Nullable(Decimal64(8)), end_station_longitude Nullable(Decimal64(8)),
    bikeid Nullable(String), usertype Nullable(String), birth_year Nullable(Int32), gender Nullable(Int8),
    _ingested_at DateTime, _source_file String
) ENGINE = MergeTree ORDER BY (_source_file, starttime);

CREATE TABLE IF NOT EXISTS raw_trips_v2 (
    ride_id String, rideable_type Nullable(String), started_at DateTime, ended_at DateTime,
    start_station_name Nullable(String), start_station_id Nullable(String),
    end_station_name Nullable(String), end_station_id Nullable(String),
    start_lat Nullable(Float64), start_lng Nullable(Float64),
    end_lat Nullable(Float64), end_lng Nullable(Float64), member_casual Nullable(String),
    _ingested_at DateTime, _source_file String
) ENGINE = MergeTree ORDER BY (_source_file, started_at, ride_id);
