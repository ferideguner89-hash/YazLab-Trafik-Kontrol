from pyspark.sql import functions as F

from spark_config import load_network_config


SNAPSHOT_KEYS = [
    "run_id",
    "scenario_id",
    "seed",
    "control_mode",
    "plan_id",
    "junction_id",
    "simulation_time",
    "event_time",
]


# ============================================================
# Junction snapshot metrics
# ============================================================

def calculate_snapshot_metrics(
    traffic_df,
    network_config=None,
):
    if network_config is None:
        network_config = load_network_config()


    if "produced_at_utc" not in traffic_df.columns:
        traffic_df = traffic_df.withColumn(
            "produced_at_utc",
            F.lit(None).cast("string"),
        )

    traffic_df = traffic_df.withColumn(
        "_parsed_produced_at_utc",
        F.when(
            F.col("produced_at_utc").rlike(
                r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$"
            ),
            F.try_to_timestamp(
                F.col("produced_at_utc")
            ),
        ),
    )
    expected_lane_counts = network_config[
        "expected_lane_counts"
    ]

    measurement_lanes = network_config[
        "measurement_lanes"
    ]

    approach_lanes = network_config[
        "approach_lanes"
    ]

    measurement_condition = F.lit(False)

    for junction_id, lanes in measurement_lanes.items():
        measurement_condition = measurement_condition | (
            (F.col("junction_id") == junction_id)
            & F.col("lane_id").isin(list(lanes))
        )

    approach_condition = F.lit(False)

    for junction_id, lanes in approach_lanes.items():
        approach_condition = approach_condition | (
            (F.col("junction_id") == junction_id)
            & F.col("lane_id").isin(list(lanes))
        )

    df = (
        traffic_df
        .withColumn(
            "is_valid_measurement_lane",
            F.coalesce(
                measurement_condition,
                F.lit(False),
            ),
        )
        .withColumn(
            "is_target_approach",
            approach_condition,
        )
    )

    metrics_df = df.groupBy(*SNAPSHOT_KEYS).agg(

        F.count("*").alias("record_count"),

        F.when(
            F.count("_parsed_produced_at_utc")
            == F.count("*"),
            F.max("_parsed_produced_at_utc"),
        ).alias("snapshot_produced_at_utc"),

        F.sum(
            F.when(
                ~F.col("is_valid_measurement_lane"),
                1,
            ).otherwise(0)
        ).alias("invalid_lane_count"),

        F.countDistinct("lane_id").alias(
            "measured_lane_count"
        ),

        F.sum("vehicle_count").alias(
            "total_vehicle_count"
        ),

        F.sum("halting_count").alias(
            "total_halting_count"
        ),

        F.sum(
            F.col("mean_speed_mps")
            * F.col("vehicle_count")
        ).alias("weighted_speed_sum"),

        F.sum(
            F.when(
                F.col("mean_speed_mps").isNotNull(),
                F.col("vehicle_count"),
            ).otherwise(0)
        ).alias("speed_vehicle_count"),

        F.avg("occupancy_pct").alias(
            "avg_occupancy_pct"
        ),

        F.sum("waiting_time_s").alias(
            "total_waiting_time_s"
        ),

        F.max("queue_extent_m").alias(
            "max_queue_extent_m"
        ),

        # Target approach metrics

        F.countDistinct(
            F.when(
                F.col("is_target_approach"),
                F.col("lane_id"),
            )
        ).alias("approach_lane_count"),

        F.sum(
            F.when(
                F.col("is_target_approach"),
                F.col("vehicle_count"),
            ).otherwise(0)
        ).alias("approach_vehicle_count"),

        F.sum(
            F.when(
                F.col("is_target_approach"),
                F.col("halting_count"),
            ).otherwise(0)
        ).alias("approach_halting_count"),

        F.avg(
            F.when(
                F.col("is_target_approach"),
                F.col("occupancy_pct"),
            )
        ).alias("approach_avg_occupancy_pct"),

        F.max(
            F.when(
                F.col("is_target_approach"),
                F.col("queue_extent_m"),
            )
        ).alias("approach_max_queue_m"),
    )

    metrics_df = metrics_df.withColumn(
        "avg_speed_mps",
        F.when(
            F.col("speed_vehicle_count") > 0,
            F.col("weighted_speed_sum")
            / F.col("speed_vehicle_count"),
        ).otherwise(F.lit(None).cast("double")),
    )

    expected_lanes = F.create_map(
        *[
            item
            for junction_id, count
            in expected_lane_counts.items()
            for item in (
                F.lit(junction_id),
                F.lit(count),
            )
        ]
    )

    expected_approach_lanes = F.create_map(
        *[
            item
            for junction_id, lanes
            in approach_lanes.items()
            for item in (
                F.lit(junction_id),
                F.lit(len(lanes)),
            )
        ]
    )

    metrics_df = (
        metrics_df
        .withColumn(
            "expected_lane_count",
            expected_lanes[F.col("junction_id")],
        )
        .withColumn(
            "expected_approach_lane_count",
            expected_approach_lanes[
                F.col("junction_id")
            ],
        )
        .withColumn(
            "snapshot_complete",
            F.coalesce(
                (
                    F.col("measured_lane_count")
                    == F.col("expected_lane_count")
                )
                & (
                    F.col("record_count")
                    == F.col("expected_lane_count")
                )
                & (
                    F.col("approach_lane_count")
                    == F.col("expected_approach_lane_count")
                )
                & (
                    F.col("invalid_lane_count") == 0
                ),
                F.lit(False),
            ),
        )
        .drop(
            "weighted_speed_sum",
            "speed_vehicle_count",
            "invalid_lane_count",
        )
    )

    return metrics_df