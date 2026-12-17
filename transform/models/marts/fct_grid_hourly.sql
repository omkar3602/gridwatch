-- depends_on: {{ ref('stations') }}
-- Demand, forecast, generation and weather per operator and hour. Rebuilds only the hours whose grid or weather
-- figures were loaded since the last run, however far back they are.
{{ config(materialized='incremental', unique_key=['ba', 'hour_end'], incremental_strategy='merge',
          indexes=[{'columns': ['ba', 'hour_end'], 'unique': true}, {'columns': ['loaded_at']}]) }}
{% if is_incremental() %}
with since as (select max(loaded_at) as t from {{ this }}),
changed as (
    select ba, hour_end from {{ source('raw', 'balance') }} where loaded_at > (select t from since)
    union
    select s.ba, w.hour_end from {{ source('raw', 'weather') }} w join {{ ref('stations') }} s using (station)
    where w.loaded_at > (select t from since)
)
{% endif %}
select g.ba, g.region, g.hour_end, g.demand_mw, g.forecast_mw, g.generation_mw, g.interchange_mw,
    g.coal, g.gas, g.nuclear, g.oil, g.hydro, g.pumped_storage, g.solar, g.wind, g.battery, g.other,
    w.temp_c, w.dew_point_c, w.wind_ms, g.as_of, greatest(g.loaded_at, w.loaded_at) as loaded_at
from {{ ref('stg_grid') }} g
left join {{ ref('stg_weather') }} w on w.ba = g.ba and w.hour_end = g.hour_end
{% if is_incremental() %}join changed c on c.ba = g.ba and c.hour_end = g.hour_end{% endif %}
