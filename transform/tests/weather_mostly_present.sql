-- NOAA runs about a week behind, so recent days are left out.
select ba from {{ ref('fct_grid_hourly') }}
where ba in (select ba from {{ ref('stations') }}) and hour_end < (select max(hour_end) - interval '3 days' from {{ source('raw', 'weather') }})
group by ba having avg((temp_c is not null)::int) < 0.97
