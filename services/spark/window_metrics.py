from pyspark.sql import functions as F

from spark_config import (
    load_window_config,
    validate_window_config,
)


WINDOW_KEYS = [
    "run_id",
    "scenario_id",
    "seed",
    "control_mode",
    "junction_id",
    "window_id",
]


def calculate_window_metrics(
    snapshot_df,
    window_config=None,
):
    if window_config is None:
        window_config = load_window_config()
    else:
        window_config = validate_window_config(
            window_config
        )

    window_size_s = window_config[
        "window_size_s"
    ]

    sample_interval_s = window_config[
        "sample_interval_s"
    ]

    expected_snapshot_count = window_config[
        "expected_snapshot_count"
    ]

    if "snapshot_produced_at_utc" not in snapshot_df.columns:
        snapshot_df = snapshot_df.withColumn(
            "snapshot_produced_at_utc",
            F.lit(None).cast("timestamp"),
        )

    df = snapshot_df.withColumn(
        "window_id",
        (
            F.floor(
                (F.col("simulation_time") - 1)
                / window_size_s
            ) + 1
        ).cast("int"),
    )

    window_df = df.groupBy(*WINDOW_KEYS).agg(

        F.count("*").alias("snapshot_count"),

        F.countDistinct("simulation_time").alias(
            "unique_snapshot_count"
        ),

        F.sum(
            F.when(
                F.col("snapshot_complete"),
                1,
            ).otherwise(0)
        ).alias("complete_snapshot_count"),

        F.min("simulation_time").alias(
            "first_simulation_time"
        ),

        F.max("simulation_time").alias(
            "last_simulation_time"
        ),

        F.max("event_time").alias("event_time"),

        F.max_by(
            "snapshot_produced_at_utc",
            "simulation_time",
        ).alias("source_produced_at_utc"),

        F.countDistinct("plan_id").alias(
            "distinct_plan_count"
        ),

        F.max_by(
            "plan_id",
            "simulation_time",
        ).alias("plan_id"),

        # Junction metrics

        F.avg("total_vehicle_count").alias(
            "avg_vehicle_count"
        ),

        F.max("total_vehicle_count").alias(
            "max_vehicle_count"
        ),

        F.avg("total_halting_count").alias(
            "avg_halting_count"
        ),

        F.max("total_halting_count").alias(
            "max_halting_count"
        ),

        F.avg("avg_speed_mps").alias(
            "avg_speed_mps"
        ),

        F.avg("avg_occupancy_pct").alias(
            "avg_occupancy_pct"
        ),

        F.max("avg_occupancy_pct").alias(
            "max_occupancy_pct"
        ),

        F.avg("total_waiting_time_s").alias(
            "avg_total_waiting_time_s"
        ),

        F.when(
            F.sum("total_vehicle_count") > 0,
            F.sum("total_waiting_time_s")
            / F.sum("total_vehicle_count"),
        ).otherwise(
            F.lit(None).cast("double")
        ).alias("avg_waiting_time_s"),

        F.avg("max_queue_extent_m").alias(
            "avg_queue_extent_m"
        ),

        F.max("max_queue_extent_m").alias(
            "max_queue_extent_m"
        ),

        # Target approach metrics

        F.avg("approach_vehicle_count").alias(
            "approach_avg_vehicle_count"
        ),

        F.max("approach_vehicle_count").alias(
            "approach_max_vehicle_count"
        ),

        F.avg("approach_halting_count").alias(
            "approach_avg_halting_count"
        ),

        F.max("approach_halting_count").alias(
            "approach_max_halting_count"
        ),

        F.avg("approach_avg_occupancy_pct").alias(
            "approach_avg_occupancy_pct"
        ),

        F.max("approach_avg_occupancy_pct").alias(
            "approach_max_occupancy_pct"
        ),

        F.avg("approach_max_queue_m").alias(
            "approach_avg_queue_m"
        ),

        F.max("approach_max_queue_m").alias(
            "approach_max_queue_m"
        ),

        F.sum(
            F.when(
                (F.col("simulation_time") > 0)
                & (
                    F.col("simulation_time")
                    % sample_interval_s == 0
                ),
                1,
            ).otherwise(0)
        ).alias("aligned_snapshot_count"),
    )

    window_df = (
        window_df
        .withColumn(
            "window_start_s",
            (F.col("window_id") - 1)
            * window_size_s,
        )
        .withColumn(
            "window_end_s",
            F.col("window_id") * window_size_s,
        )
        .withColumn(
            "expected_snapshot_count",
            F.lit(expected_snapshot_count),
        )
        .withColumn(
            "plan_changed",
            F.col("distinct_plan_count") > 1,
        )
        .withColumn(
            "window_complete",
            (
                F.col("snapshot_count")
                == expected_snapshot_count
            )
            & (
                F.col("unique_snapshot_count")
                == expected_snapshot_count
            )
            & (
                F.col("complete_snapshot_count")
                == expected_snapshot_count
            )
            & (
                F.col("aligned_snapshot_count")
                == expected_snapshot_count
            )
            & (
                F.col("first_simulation_time")
                == F.col("window_start_s")
                + sample_interval_s
            )
            & (
                F.col("last_simulation_time")
                == F.col("window_end_s")
            ),
        )
    )

    window_df = window_df.withColumn(
        "source_produced_at_utc",
        F.when(
            F.col("window_complete"),
            F.col("source_produced_at_utc"),
        ).otherwise(
            F.lit(None).cast("timestamp")
        ),
    )

    return window_df