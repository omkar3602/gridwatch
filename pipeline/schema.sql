CREATE SCHEMA raw;

-- One row per source file: skipped next time if the server says it hasn't changed.
CREATE TABLE raw.files (
    url text PRIMARY KEY, etag text, as_of timestamptz NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now(),
    rows_read int NOT NULL, rows_new int NOT NULL, rows_changed int NOT NULL
);

-- Latest figures for each grid operator (balancing authority) and hour, in MW.
CREATE TABLE raw.balance (
    ba text NOT NULL, hour_end timestamptz NOT NULL, region text,
    demand_forecast real, demand real, demand_adj real, net_generation real, net_generation_adj real,
    interchange real, interchange_adj real,
    coal real, gas real, nuclear real, oil real, hydro real, pumped_storage real, solar real, wind real, battery real, other real,
    as_of timestamptz NOT NULL,            -- when EIA published the file these figures came from
    loaded_at timestamptz NOT NULL DEFAULT now(),   -- when we stored them; dbt picks up whatever is newer than its last run
    PRIMARY KEY (ba, hour_end)
);
CREATE INDEX ON raw.balance (loaded_at);

-- What the figures were before EIA changed them, so any past view can be rebuilt.
CREATE TABLE raw.balance_history (LIKE raw.balance, replaced_as_of timestamptz NOT NULL);
CREATE INDEX ON raw.balance_history (ba, hour_end);

CREATE TABLE raw.weather (
    station text NOT NULL, hour_end timestamptz NOT NULL,
    temp_c real, dew_point_c real, wind_ms real, as_of timestamptz NOT NULL,
    loaded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (station, hour_end)
);
CREATE INDEX ON raw.weather (loaded_at);
