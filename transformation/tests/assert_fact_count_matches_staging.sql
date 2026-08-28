select 1 where (select count(*) from {{ ref('fct_trips') }}) != (select count(*) from {{ ref('stg_trips') }})
