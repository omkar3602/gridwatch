-- One row per operator and hour. EIA's adjusted figure is used, or the reported one when there is none yet.
-- Demand of zero or far outside the operator's own normal range is a reporting error, so it becomes null.
with typical as (
    select ba, percentile_cont(0.5) within group (order by coalesce(demand_adj, demand)) as mid
    from {{ source('raw', 'balance') }} where coalesce(demand_adj, demand) > 0 group by ba
)
select b.ba, b.region, b.hour_end,
    case when coalesce(b.demand_adj, b.demand) between t.mid * 0.2 and t.mid * 4 then coalesce(b.demand_adj, b.demand) end as demand_mw,
    case when b.demand_forecast between t.mid * 0.2 and t.mid * 4 then b.demand_forecast end as forecast_mw,
    coalesce(b.net_generation_adj, b.net_generation) as generation_mw,
    coalesce(b.interchange_adj, b.interchange) as interchange_mw,
    b.coal, b.gas, b.nuclear, b.oil, b.hydro, b.pumped_storage, b.solar, b.wind, b.battery, b.other,
    b.as_of, b.loaded_at
from {{ source('raw', 'balance') }} b join typical t using (ba)
