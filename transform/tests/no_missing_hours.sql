-- Operators with weather must have every hour from their first to their last.
select ba from {{ ref('fct_grid_hourly') }} where ba in (select ba from {{ ref('stations') }})
group by ba having count(*) <> extract(epoch from max(hour_end) - min(hour_end)) / 3600 + 1
