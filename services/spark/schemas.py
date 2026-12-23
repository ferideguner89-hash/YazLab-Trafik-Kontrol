from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)


# ============================================================
# Common fields
# ============================================================

COMMON_FIELDS = [
    StructField("schema_version", IntegerType(), False),
    StructField("run_id", StringType(), False),
    StructField("scenario_id", StringType(), False),
    StructField("seed", IntegerType(), False),
    StructField("control_mode", StringType(), False),
    StructField("plan_id", StringType(), False),
    StructField("simulation_time", IntegerType(), False),
    StructField("event_time", StringType(), False),
    StructField("junction_id", StringType(), False),
]


# ============================================================
# traffic.raw schema
# ============================================================

TRAFFIC_SCHEMA = StructType(
    COMMON_FIELDS + [
        StructField("produced_at_utc", StringType(), True),
        StructField("lane_id", StringType(), False),
        StructField("vehicle_count", IntegerType(), False),
        StructField("halting_count", IntegerType(), False),
        StructField("mean_speed_mps", DoubleType(), True),
        StructField("waiting_time_s", DoubleType(), False),
        StructField("occupancy_raw_ratio", DoubleType(), False),
        StructField("occupancy_pct", DoubleType(), False),
        StructField("lane_length_m", DoubleType(), False),
        StructField("queue_extent_m", DoubleType(), False),
    ]
)


# ============================================================
# signals.raw schema
# ============================================================

SIGNALS_SCHEMA = StructType(
    COMMON_FIELDS + [
        StructField("tls_id", StringType(), False),
        StructField("program_id", StringType(), False),
        StructField("phase_index", IntegerType(), False),
        StructField("signal_state", StringType(), False),
        StructField("remaining_phase_s", DoubleType(), False),
    ]
)