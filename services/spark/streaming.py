import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import TRAFFIC_SCHEMA
from metrics import calculate_snapshot_metrics
from window_metrics import calculate_window_metrics
from window_state import WindowState
from checkpoint_guard import ensure_checkpoint_compatibility

from spark_config import (
    load_streaming_config,
    load_network_config,
    validate_window_config,
)

def create_spark_session(config):
    spark_config = config["spark"]

    spark = (
        SparkSession.builder
        .appName(spark_config["app_name"])
        .master(spark_config["master"])
        .config(
            "spark.sql.session.timeZone",
            spark_config["timezone"],
        )
        .config(
            "spark.sql.shuffle.partitions",
            str(spark_config["shuffle_partitions"]),
        )
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark

def read_traffic_stream(spark, config):
    kafka_config = config["kafka"]

    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        kafka_config["bootstrap_servers"],
    )

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            bootstrap_servers,
        )
        .option(
            "subscribe",
            kafka_config["input_topic"],
        )
        .option(
            "startingOffsets",
            kafka_config["starting_offsets"],
        )
        .option(
            "maxOffsetsPerTrigger",
            kafka_config["max_offsets_per_trigger"],
        )
        .option("failOnDataLoss", "true")
        .load()
    )


def parse_traffic_stream(raw_df):
    return (
        raw_df
        .select(
            F.from_json(
                F.col("value").cast("string"),
                TRAFFIC_SCHEMA,
            ).alias("data"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select(
            "data.*",
            "kafka_key",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
        )
        .withColumn(
            "event_time",
            F.to_timestamp("event_time"),
        )
    )


def validate_traffic_stream(traffic_df, config):
    metrics_config = config["metrics"]

    return traffic_df.withColumn(
        "record_valid",
        F.coalesce(
            (
                (
                    F.col("schema_version")
                    == metrics_config["input_schema_version"]
                )
                & F.col("run_id").isNotNull()
                & F.col("scenario_id").isNotNull()
                & F.col("seed").isNotNull()
                & F.col("control_mode").isNotNull()
                & F.col("plan_id").isNotNull()
                & F.col("junction_id").isNotNull()
                & F.col("lane_id").isNotNull()
                & F.col("event_time").isNotNull()
                & (F.col("simulation_time") > 0)
                & (
                    F.col("simulation_time")
                    % metrics_config["sample_interval_s"]
                    == 0
                )
                & (F.col("vehicle_count") >= 0)
                & (F.col("halting_count") >= 0)
                & (
                    F.col("halting_count")
                    <= F.col("vehicle_count")
                )
                & (F.col("waiting_time_s") >= 0)
                & (F.col("occupancy_pct") >= 0)
                & (F.col("occupancy_pct") <= 100)
                & (F.col("lane_length_m") > 0)
                & (F.col("queue_extent_m") >= 0)
                & (
                    F.col("kafka_key")
                    == F.concat_ws(
                        "|",
                        F.col("run_id"),
                        F.col("junction_id"),
                    )
                )
            ),
            F.lit(False),
        ),
    )

def process_batch(
    batch_df,
    batch_id,
    config,
    network_config,
    window_config,
):
    metrics_config = config["metrics"]
    kafka_config = config["kafka"]

    window_size = window_config["window_size_s"]
    sample_interval = window_config["sample_interval_s"]

    measurement_lanes = {
        junction_id: set(lanes)
        for junction_id, lanes
        in network_config["measurement_lanes"].items()
    }

    state = WindowState(
        config["spark"]["state_location"]
    )

    batch_df = batch_df.cache()

    try:
        total_count = batch_df.count()

        invalid_count = batch_df.filter(
            ~F.col("record_valid")
        ).count()

        valid_df = batch_df.filter(
            F.col("record_valid")
        )

        records = []
        unknown_lane_count = 0

        for row in valid_df.toLocalIterator():
            payload = row.asDict(recursive=True)

            junction_id = payload["junction_id"]
            lane_id = payload["lane_id"]

            if lane_id not in measurement_lanes.get(
                junction_id, set()
            ):
                unknown_lane_count += 1
                continue

            simulation_time = payload["simulation_time"]

            window_id = (
                (simulation_time - 1) // window_size
            ) + 1

            window_key = json.dumps([
                payload["run_id"],
                payload["scenario_id"],
                payload["seed"],
                payload["control_mode"],
                junction_id,
                window_id,
            ], separators=(",", ":"))

            record_key = json.dumps([
                simulation_time,
                lane_id,
            ], separators=(",", ":"))

            clean_payload = {
                field.name: payload[field.name]
                for field in TRAFFIC_SCHEMA.fields
            }

            clean_payload["event_time"] = (
                clean_payload["event_time"].isoformat()
            )

            records.append((
                window_key,
                record_key,
                clean_payload,
            ))

        state.add_records(records)

        ready_records = []
        ready_keys = []

        for window_key in state.get_pending_windows():

            key_parts = json.loads(window_key)

            junction_id = key_parts[4]
            window_id = key_parts[5]

            window_records = state.get_records(
                window_key
            )

            expected_lanes = measurement_lanes[
                junction_id
            ]

            window_start = (
                (window_id - 1) * window_size
            )

            expected_times = range(
                window_start + sample_interval,
                window_start + window_size + 1,
                sample_interval,
            )

            expected_pairs = {
                (simulation_time, lane_id)
                for simulation_time in expected_times
                for lane_id in expected_lanes
            }

            actual_pairs = {
                (
                    record["simulation_time"],
                    record["lane_id"],
                )
                for record in window_records
            }

            if actual_pairs != expected_pairs:
                continue

            ready_records.extend(window_records)
            ready_keys.append(window_key)

        published_count = 0

        if ready_records:

            traffic_df = (
                batch_df.sparkSession
                .createDataFrame(
                    ready_records,
                    schema=TRAFFIC_SCHEMA,
                )
                .withColumn(
                    "event_time",
                    F.to_timestamp("event_time"),
                )
            )

            snapshot_df = calculate_snapshot_metrics(
                traffic_df,
                network_config=network_config,
            )

            window_df = calculate_window_metrics(
                snapshot_df,
                window_config=window_config,
            )

            complete_df = (
                window_df
                .filter(F.col("window_complete"))
                .withColumn(
                    "schema_version",
                    F.lit(
                        metrics_config["output_schema_version"]
                    ).cast("int"),
                )
                .withColumn(
                    "metric_id",
                    F.sha2(
                        F.to_json(
                            F.struct(
                                "schema_version",
                                "run_id",
                                "scenario_id",
                                "seed",
                                "control_mode",
                                "junction_id",
                                "window_id",
                            )
                        ),
                        256,
                    ),
                )
                .withColumn(
                    "metrics_generated_at_utc",
                    F.current_timestamp(),
                )
                .cache()
            )

            try:
                published_count = complete_df.count()

                if published_count != len(ready_keys):
                    raise RuntimeError(
                        "Complete window count mismatch: "
                        f"expected={len(ready_keys)}, "
                        f"actual={published_count}"
                    )

                output_df = complete_df.select(
                    F.concat_ws(
                        "|",
                        "run_id",
                        "junction_id",
                    ).alias("key"),

                    F.to_json(
                        F.struct("*"),
                        options={"ignoreNullFields": "false"},
                    ).alias("value"),
                )

                (
                    output_df.write
                    .format("kafka")
                    .option(
                        "kafka.bootstrap.servers",
                        os.getenv(
                            "KAFKA_BOOTSTRAP_SERVERS",
                            kafka_config[
                                "bootstrap_servers"
                            ],
                        ),
                    )
                    .option(
                        "topic",
                        kafka_config["output_topic"],
                    )
                    .save()
                )

                for window_key in ready_keys:
                    state.mark_published(window_key)

            finally:
                complete_df.unpersist()

        print(
            f"BATCH {batch_id} | "
            f"received={total_count} | "
            f"invalid={invalid_count} | "
            f"unknown_lanes={unknown_lane_count} | "
            f"published_windows={published_count} | "
            f"pending_windows="
            f"{len(state.get_pending_windows())}",
            flush=True,
        )

    finally:
        batch_df.unpersist()
        state.close()

def main():
    config = load_streaming_config()

    network_config = load_network_config()

    window_config = validate_window_config(
        config["metrics"]
    )

    compatibility = ensure_checkpoint_compatibility(
        config,
        network_config,
        window_config,
    )

    print(
        "[CHECKPOINT] Compatibility status: "
        f"{compatibility['status']}",
        flush=True,
    )

    print(
        "[CHECKPOINT] Pair ID: "
        f"{compatibility['pair_id']}",
        flush=True,
    )

    print(
        "[CHECKPOINT] Configuration SHA256: "
        f"{compatibility['config_sha256']}",
        flush=True,
    )

    spark = create_spark_session(config)

    query = None

    try:
        raw_df = read_traffic_stream(spark, config)

        traffic_df = parse_traffic_stream(raw_df)

        validated_df = validate_traffic_stream(
            traffic_df,
            config,
        )

        print(
            "Traffic Structured Streaming started.",
            flush=True,
        )

        query = (
            validated_df.writeStream
            .foreachBatch(
                lambda batch_df, batch_id:
                process_batch(
                    batch_df,
                    batch_id,
                    config,
                    network_config,
                    window_config,
                )
            )
            .outputMode("append")
            .option(
                "checkpointLocation",
                config["spark"]["checkpoint_location"],
            )
            .trigger(
                processingTime=config["spark"][
                    "trigger_interval"
                ]
            )
            .start()
        )

        query.awaitTermination()

    except KeyboardInterrupt:
        print("Streaming stopped by user.")

    finally:
        if query is not None and query.isActive:
            query.stop()

        spark.stop()


if __name__ == "__main__":
    main()
