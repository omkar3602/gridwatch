-- Operators whose data needs a look: demand that stopped arriving, or an hour far from its usual level.
with recent as (
    select ba, max(hour_end) as last_hour from {{ ref('fct_grid_hourly') }} where demand_mw is not null group by ba
), stopped as (
    -- reported within the last 30 days, but nothing for the last 48 hours of the newest data
    select ba, 'stopped' as alert, last_hour as hour_end, null::real as demand_mw, null::real as usual_mw
    from recent where last_hour < (select max(last_hour) from recent) - interval '48 hours'
                  and last_hour > (select max(last_hour) from recent) - interval '30 days'
), daily as (
    select ba, hour_end, demand_mw,
           avg(demand_mw) over (partition by ba order by hour_end rows between 168 preceding and 1 preceding) as usual_mw
    from {{ ref('fct_grid_hourly') }}
    where hour_end > (select max(last_hour) from recent) - interval '14 days' and demand_mw is not null
), jumps as (
    select ba, case when demand_mw > 3 * usual_mw then 'spike' else 'drop' end, hour_end, demand_mw, usual_mw
    from daily
    where hour_end > (select max(last_hour) from recent) - interval '7 days' and usual_mw > 0
      and (demand_mw > 3 * usual_mw or demand_mw < usual_mw / 3)
)
select * from stopped
union all
select * from jumps
