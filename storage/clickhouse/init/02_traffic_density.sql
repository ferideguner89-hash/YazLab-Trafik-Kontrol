CREATE TABLE IF NOT EXISTS traffic.traffic_density
(
    metric_id String,
    run_id String,
    scenario_id String,
    seed Int32,
    junction_id String,
    window_id UInt32,
    window_end_s UInt32,
    plan_id String,

    source_produced_at_utc Nullable(DateTime64(3, 'UTC')),
    metrics_generated_at_utc DateTime64(3, 'UTC'),

    valid Bool,
    junction_density_level Nullable(String),
    approach_density_level Nullable(String),

    junction_result Tuple(
        junction_id String,
        valid Bool,
        density_level Nullable(String),
        indicator_levels Map(String, String),
        high_indicator_count UInt32,
        medium_or_high_indicator_count UInt32,
        calibration_status Nullable(String),
        reason String
    ),

    approach_result Tuple(
        junction_id String,
        valid Bool,
        density_level Nullable(String),
        indicator_levels Map(String, String),
        high_indicator_count UInt32,
        medium_or_high_indicator_count UInt32,
        calibration_status Nullable(String),
        reason String
    ),

    both_high Bool,
    both_low Bool
)
ENGINE = ReplacingMergeTree(metrics_generated_at_utc)
ORDER BY (run_id, junction_id, window_id, metric_id);
