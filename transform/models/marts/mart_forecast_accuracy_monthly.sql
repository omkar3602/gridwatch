-- How close each operator's own day-ahead forecast came to actual demand. This is the bar LoadCast has to beat.
select ba, date_trunc('month', hour_end at time zone 'UTC')::date as month, count(*) as hours,
    avg(abs(forecast_mw - demand_mw) / demand_mw) as mape,
    avg(forecast_mw - demand_mw) / avg(demand_mw) as bias,
    max(demand_mw) as peak_mw
from {{ ref('fct_grid_hourly') }}
where demand_mw is not null and forecast_mw is not null
group by 1, 2
