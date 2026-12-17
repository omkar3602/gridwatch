-- Plain average of each operator's main cities.
select s.ba, w.hour_end, avg(w.temp_c)::real as temp_c, avg(w.dew_point_c)::real as dew_point_c, avg(w.wind_ms)::real as wind_ms,
    count(w.temp_c) as stations, max(w.loaded_at) as loaded_at
from {{ source('raw', 'weather') }} w join {{ ref('stations') }} s using (station)
group by s.ba, w.hour_end
