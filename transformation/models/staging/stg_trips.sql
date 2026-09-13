{{ config(materialized='view') }}

-- This is the single downstream contract. Source-specific mappings stay upstream.
select * from {{ ref('stg_trips_legacy') }}
union all
select * from {{ ref('stg_trips_v2') }}
