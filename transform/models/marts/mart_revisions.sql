-- Every time EIA changed a demand figure that was already published: how much, and how long after the hour.
with versions as (
    select ba, hour_end, coalesce(demand_adj, demand) as demand_mw, as_of, replaced_as_of from {{ source('raw', 'balance_history') }}
    union all
    select ba, hour_end, coalesce(demand_adj, demand), as_of, null from {{ source('raw', 'balance') }}
    where (ba, hour_end) in (select ba, hour_end from {{ source('raw', 'balance_history') }})
), steps as (
    select ba, hour_end, demand_mw as before_mw, replaced_as_of as changed_at,
        lead(demand_mw) over (partition by ba, hour_end order by as_of) as after_mw
    from versions
)
select ba, hour_end, before_mw, after_mw, after_mw - before_mw as change_mw, changed_at, changed_at - hour_end as age
from steps where changed_at is not null and before_mw is not null and after_mw is distinct from before_mw
