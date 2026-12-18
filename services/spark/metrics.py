from pyspark.sql import functions as F


# ============================================================
# Junction configuration
# ============================================================

EXPECTED_LANE_COUNTS = {
    "K1": 12,
    "K2": 9,
    "K3": 6,
}

APPROACH_LANES = {
    "K1": [
        "884865507#5_0",
        "884865507#5_1",
        "884865507#6_0",
        "884865507#6_1",
        "884865507#7_0",
        "884865507#7_1",
    ],
    "K2": [
        "192776700#8_0",
        "192776700#9_0",
        "192776700#10_0",
    ],
    "K3": [
        "59871343#7_0",
        "59871343#7_1",
    ],
}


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

def calculate_snapshot_metrics(traffic_df):

    approach_condition = F.lit(False)

    for junction_id, lanes in APPROACH_LANES.items():
        approach_condition = approach_condition | (
            (F.col("junction_id") == junction_id)
            & F.col("lane_id").isin(lanes)
        )

    df = traffic_df.withColumn(
        "is_target_approach",
        approach_condition,
    )

    metrics_df = df.groupBy(*SNAPSHOT_KEYS).agg(

        F.count("*").alias("record_count"),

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
            in EXPECTED_LANE_COUNTS.items()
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
            in APPROACH_LANES.items()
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
                ),
                F.lit(False),
            ),
        )
        .drop(
            "weighted_speed_sum",
            "speed_vehicle_count",
        )
    )

    return metrics_df