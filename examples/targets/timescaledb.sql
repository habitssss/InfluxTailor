CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE TABLE IF NOT EXISTS public.influx_points (
    time_ns BIGINT NOT NULL,
    measurement TEXT NOT NULL,
    tags_json JSONB NOT NULL,
    field_key TEXT NOT NULL,
    field_type TEXT NOT NULL,
    float_value DOUBLE PRECISION,
    int_value BIGINT,
    uint_value NUMERIC(20,0),
    bool_value BOOLEAN,
    string_value TEXT
);
SELECT create_hypertable('public.influx_points', by_range('time_ns', 86400000000000::bigint), if_not_exists => TRUE);
