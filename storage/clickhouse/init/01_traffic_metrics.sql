CREATE DATABASE IF NOT EXISTS traffic;

CREATE TABLE IF NOT EXISTS traffic.traffic_metrics
(
    schema_version UInt16,
    metric_id String,
    run_id String,
    scenario_id String,
    seed Int32,
    control_mode String,
    junction_id String,
    plan_id String,

    window_id UInt32,
    window_start_s UInt32,
    window_end_s UInt32,
    first_simulation_time UInt32,
    last_simulation_time UInt32,

    event_time DateTime64(3, 'UTC'),
    source_produced_at_utc Nullable(DateTime64(3, 'UTC')),
    metrics_generated_at_utc DateTime64(3, 'UTC'),

    avg_vehicle_count Float64,
    max_vehicle_count UInt64,
    avg_halting_count Float64,
    max_halting_count UInt64,

    avg_speed_mps Nullable(Float64),
    avg_occupancy_pct Float64,
    max_occupancy_pct Float64,

    avg_waiting_time_s Nullable(Float64),
    avg_total_waiting_time_s Float64,

    avg_queue_extent_m Float64,
    max_queue_extent_m Float64,

    approach_avg_vehicle_count Float64,
    approach_max_vehicle_count UInt64,
    approach_avg_halting_count Float64,
    approach_max_halting_count UInt64,

    approach_avg_occupancy_pct Float64,
    approach_max_occupancy_pct Float64,
    approach_avg_queue_m Float64,
    approach_max_queue_m Float64,

    snapshot_count UInt64,
    unique_snapshot_count UInt64,
    complete_snapshot_count UInt64,
    aligned_snapshot_count UInt64,
    expected_snapshot_count UInt64,
    distinct_plan_count UInt64,

    plan_changed Bool,
    window_complete Bool
)
ENGINE = ReplacingMergeTree(metrics_generated_at_utc)
ORDER BY (run_id, junction_id, window_id, metric_id);
