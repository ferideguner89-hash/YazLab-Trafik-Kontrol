CREATE TABLE IF NOT EXISTS traffic.signal_states
(
    schema_version UInt16,
    run_id String,
    scenario_id String,
    seed Int32,
    control_mode String,
    junction_id String,
    plan_id String,

    simulation_time UInt32,
    event_time DateTime64(3, 'UTC'),
    produced_at_utc Nullable(DateTime64(3, 'UTC')),

    tls_id String,
    program_id String,
    phase_index UInt32,
    signal_state String,
    remaining_phase_s Float64
)
ENGINE = ReplacingMergeTree()
ORDER BY (run_id, junction_id, simulation_time, tls_id);
