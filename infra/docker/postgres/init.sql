-- Airflow metadata DB + SkyFlow warehouse schemas
CREATE DATABASE airflow;
GRANT ALL PRIVILEGES ON DATABASE airflow TO skyflow;

\connect skyflow

CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS quality;

CREATE TABLE IF NOT EXISTS gold.fact_flight_operations (
    flight_sk            TEXT PRIMARY KEY,
    fl_date              DATE NOT NULL,
    carrier_code         TEXT NOT NULL,
    flight_number        INTEGER NOT NULL,
    origin_airport       TEXT NOT NULL,
    dest_airport         TEXT NOT NULL,
    dep_delay_minutes    DOUBLE PRECISION,
    arr_delay_minutes    DOUBLE PRECISION,
    is_cancelled         INTEGER NOT NULL DEFAULT 0,
    is_diverted          INTEGER NOT NULL DEFAULT 0,
    is_delayed_15        INTEGER NOT NULL DEFAULT 0,
    distance_miles       DOUBLE PRECISION,
    carrier_delay        DOUBLE PRECISION,
    weather_delay        DOUBLE PRECISION,
    nas_delay            DOUBLE PRECISION,
    security_delay       DOUBLE PRECISION,
    late_aircraft_delay  DOUBLE PRECISION,
    source_system        TEXT NOT NULL,
    loaded_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    origin_airport_name  TEXT,
    origin_city          TEXT,
    origin_state         TEXT,
    carrier_name         TEXT,
    alliance             TEXT,
    weather_severity     TEXT,
    temp_c               DOUBLE PRECISION,
    wind_kts             DOUBLE PRECISION,
    precip_mm            DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS gold.agg_route_reliability_daily (
    fl_date              DATE NOT NULL,
    origin_airport       TEXT NOT NULL,
    dest_airport         TEXT NOT NULL,
    carrier_code         TEXT NOT NULL,
    flights              BIGINT NOT NULL,
    cancelled_flights    BIGINT NOT NULL,
    delayed_15_flights   BIGINT NOT NULL,
    avg_arr_delay        DOUBLE PRECISION,
    pct_on_time          DOUBLE PRECISION,
    PRIMARY KEY (fl_date, origin_airport, dest_airport, carrier_code)
);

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

CREATE TABLE IF NOT EXISTS quality.pipeline_checks (
    check_id             BIGSERIAL PRIMARY KEY,
    run_id               TEXT NOT NULL,
    layer                TEXT NOT NULL,
    check_name           TEXT NOT NULL,
    status               TEXT NOT NULL,
    metric_value         DOUBLE PRECISION,
    threshold            DOUBLE PRECISION,
    details              TEXT,
    checked_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS quality.quarantine_events (
    quarantine_id        BIGSERIAL PRIMARY KEY,
    source               TEXT NOT NULL,
    reason               TEXT NOT NULL,
    payload              TEXT,
    quarantined_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
