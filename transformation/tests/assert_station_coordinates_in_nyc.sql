{{ config(severity='warn', store_failures=true) }}
select * from {{ ref('dim_station') }}
where latitude not between 40 and 41 or longitude not between -74.5 and -73
