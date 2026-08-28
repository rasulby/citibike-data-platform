select
    date_day,
    toYear(date_day) as year,
    toMonth(date_day) as month,
    toDayOfMonth(date_day) as day,
    toDayOfWeek(date_day) as day_of_week,
    toISOWeek(date_day) as iso_week,
    toDayOfWeek(date_day) in (6, 7) as is_weekend
from (
    select arrayJoin(arrayMap(x -> toDate(x), range(
        toUInt32(toUnixTimestamp(toStartOfDay((select min(started_at) from {{ ref('stg_trips') }})))),
        toUInt32(toUnixTimestamp(toStartOfDay((select max(started_at) from {{ ref('stg_trips') }})))) + 86400,
        86400
    ))) as date_day
)
