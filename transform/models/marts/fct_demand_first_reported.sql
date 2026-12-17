-- Demand as EIA first published it, next to today's figure: the earliest version GridWatch has seen of each hour.
-- Only hours GridWatch saw within two days of the hour are "first reported"; older hours came in already revised,
-- from the six-month files, so they are left out.
{{ config(materialized='incremental', unique_key=['ba', 'hour_end'], on_schema_change='append_new_columns') }}
with versions as (
    select ba, hour_end, coalesce(demand_adj, demand) as demand_mw, as_of from {{ source('raw', 'balance_history') }}
    union all
    select ba, hour_end, coalesce(demand_adj, demand), as_of from {{ source('raw', 'balance') }}
), ranked as (
    select *, row_number() over (partition by ba, hour_end order by as_of) as nth,
           count(*) over (partition by ba, hour_end) as versions,
           last_value(demand_mw) over (partition by ba, hour_end order by as_of rows between unbounded preceding and unbounded following) as latest_mw
    from versions
    {% if is_incremental() %}
    where (ba, hour_end) in (select ba, hour_end from {{ source('raw', 'balance') }} where loaded_at > (select max(updated_at) from {{ this }}))
    {% endif %}
)
select ba, hour_end, demand_mw as first_mw, as_of as first_seen, latest_mw, latest_mw - demand_mw as revised_by_mw,
       versions - 1 as revisions, now() as updated_at
from ranked
where nth = 1 and as_of - hour_end <= interval '2 days'
