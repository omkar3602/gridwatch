-- The incremental table must hold exactly the hours that were loaded, with the latest figures.
-- Operators that only generate power never report demand, so they aren't in it.
with operators as materialized (
    select ba from {{ source('raw', 'balance') }} group by ba having max(coalesce(demand_adj, demand)) > 0
)
select b.ba, b.hour_end from {{ source('raw', 'balance') }} b join operators using (ba)
left join {{ ref('fct_grid_hourly') }} f on f.ba = b.ba and f.hour_end = b.hour_end
where f.ba is null or f.as_of <> b.as_of
