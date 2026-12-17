-- Energy by source per operator and UTC day, in MWh. Share is of everything generated, so charging storage is left out.
with d as (
    select ba, ((hour_end - interval '1 hour') at time zone 'UTC')::date as day,
        {% for f in ['coal', 'gas', 'nuclear', 'oil', 'hydro', 'solar', 'wind', 'other'] %}sum(greatest({{ f }}, 0)) as {{ f }}_mwh,
        {% endfor %}count(*) as hours
    from {{ ref('fct_grid_hourly') }} group by 1, 2
)
select *, (coalesce(hydro_mwh, 0) + coalesce(solar_mwh, 0) + coalesce(wind_mwh, 0)) / nullif(
    coalesce(coal_mwh, 0) + coalesce(gas_mwh, 0) + coalesce(nuclear_mwh, 0) + coalesce(oil_mwh, 0) + coalesce(hydro_mwh, 0)
    + coalesce(solar_mwh, 0) + coalesce(wind_mwh, 0) + coalesce(other_mwh, 0), 0) as renewable_share
from d
