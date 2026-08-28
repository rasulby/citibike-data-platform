{{ config(severity='warn', store_failures=true) }}
select * from {{ ref('stg_trips') }}
where abs(trip_duration_seconds - dateDiff('second', started_at, ended_at)) > 2
