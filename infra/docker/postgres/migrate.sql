-- Additive migrations for existing SkyFlow Postgres volumes
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS quality;

CREATE TABLE IF NOT EXISTS gold.agg_delay_cause_daily (
    fl_date                    DATE NOT NULL,
    carrier_code               TEXT NOT NULL,
    delayed_flights            BIGINT NOT NULL,
    avg_carrier_delay          DOUBLE PRECISION,
    avg_weather_delay          DOUBLE PRECISION,
    avg_nas_delay              DOUBLE PRECISION,
    avg_late_aircraft_delay    DOUBLE PRECISION,
    sum_carrier_delay          DOUBLE PRECISION,
    sum_weather_delay          DOUBLE PRECISION,
    sum_nas_delay              DOUBLE PRECISION,
    sum_late_aircraft_delay    DOUBLE PRECISION,
    PRIMARY KEY (fl_date, carrier_code)
);

CREATE TABLE IF NOT EXISTS gold.agg_weather_delay_daily (
    fl_date              DATE NOT NULL,
    origin_airport       TEXT NOT NULL,
    weather_severity     TEXT NOT NULL,
    flights              BIGINT NOT NULL,
    avg_arr_delay        DOUBLE PRECISION,
    delayed_15_flights   BIGINT NOT NULL,
    PRIMARY KEY (fl_date, origin_airport, weather_severity)
);

CREATE TABLE IF NOT EXISTS gold.agg_delay_burst_5m (
    window_start         TIMESTAMPTZ NOT NULL,
    window_end           TIMESTAMPTZ NOT NULL,
    origin               TEXT NOT NULL,
    event_type           TEXT NOT NULL,
    count                BIGINT NOT NULL,
    computed_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.flight_events_latest (
    flight_id            TEXT PRIMARY KEY,
    event_ts             TIMESTAMPTZ,
    event_type           TEXT,
    fl_date              TEXT,
    op_unique_carrier    TEXT,
    op_carrier_fl_num    INTEGER,
    origin               TEXT,
    dest                 TEXT,
    dep_delay_minutes    DOUBLE PRECISION,
    arr_delay_minutes    DOUBLE PRECISION,
    cancellation_code    TEXT,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gold.dim_airport (
    airport_iata         TEXT PRIMARY KEY,
    airport_name         TEXT,
    city                 TEXT,
    state                TEXT,
    latitude             DOUBLE PRECISION,
    longitude            DOUBLE PRECISION,
    timezone             TEXT
);

CREATE TABLE IF NOT EXISTS gold.dim_carrier (
    carrier_code         TEXT NOT NULL,
    carrier_name         TEXT,
    alliance             TEXT,
    valid_from           DATE NOT NULL,
    valid_to             DATE NOT NULL,
    is_current           INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (carrier_code, valid_from)
);

CREATE TABLE IF NOT EXISTS quality.quarantine_events (
    quarantine_id        BIGSERIAL PRIMARY KEY,
    source               TEXT NOT NULL,
    reason               TEXT NOT NULL,
    payload              TEXT,
    quarantined_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS origin_airport_name TEXT;
ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS origin_city TEXT;
ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS origin_state TEXT;
ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS carrier_name TEXT;
ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS alliance TEXT;
ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS weather_severity TEXT;
ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS temp_c DOUBLE PRECISION;
ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS wind_kts DOUBLE PRECISION;
ALTER TABLE gold.fact_flight_operations ADD COLUMN IF NOT EXISTS precip_mm DOUBLE PRECISION;
