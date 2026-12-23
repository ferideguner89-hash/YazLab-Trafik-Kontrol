CREATE TABLE IF NOT EXISTS traffic.control_events
(
    schema_version UInt16,
    event_id String,
    command_id String,
    run_id String,
    scenario_id String,
    seed Int32,
    junction_id String,
    command_seq UInt64,

    status String,
    previous_plan_id Nullable(String),
    target_plan_id String,
    active_plan_id Nullable(String),

    source_simulation_time UInt32,
    received_simulation_time UInt32,
    applied_simulation_time Nullable(UInt32),

    source_produced_at_utc DateTime64(3, 'UTC'),
    decision_at_utc DateTime64(3, 'UTC'),
    received_at_utc DateTime64(3, 'UTC'),
    applied_at_utc Nullable(DateTime64(3, 'UTC')),
    event_at_utc DateTime64(3, 'UTC'),

    safe_switch_wait_sim_s Nullable(UInt32),
    end_to_end_latency_ms Nullable(Float64),

    changed_tls_ids Array(String),
    reason String
)
ENGINE = ReplacingMergeTree()
ORDER BY (run_id, junction_id, event_id);
