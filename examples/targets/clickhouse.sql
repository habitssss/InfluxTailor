CREATE TABLE IF NOT EXISTS default.influx_points
(
    time_ns Int64,
    measurement String,
    tags_json String,
    field_key String,
    field_type String,
    float_value Nullable(Float64),
    int_value Nullable(Int64),
    uint_value Nullable(UInt64),
    bool_value Nullable(Bool),
    string_value Nullable(String)
)
ENGINE = MergeTree
ORDER BY (measurement, field_key, time_ns, tags_json);
