{{ config(severity='warn', store_failures=true) }}
select * from {{ ref('stg_trips') }} where trip_duration_seconds <= 0
