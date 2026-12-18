import os
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from schemas import TRAFFIC_SCHEMA, SIGNALS_SCHEMA


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092",
)


def test_topic(spark, topic, schema):
    print(f"\nTesting topic: {topic}")

    raw_df = (
        spark.read
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS,
        )
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    parsed_df = (
        raw_df
        .select(
            F.from_json(
                F.col("value").cast("string"),
                schema,
            ).alias("data")
        )
        .select("data.*")
        .withColumn(
            "event_time",
            F.to_timestamp("event_time"),
        )
        .cache()
    )

    try:
        required_fields = [
            field.name
            for field in schema.fields
            if not field.nullable
        ]

        invalid_condition = reduce(
            lambda a, b: a | b,
            [
                F.col(name).isNull()
                for name in required_fields
            ],
        )

        invalid_condition = (
            invalid_condition
            | (F.col("schema_version") != 1)
        )

        total_count = parsed_df.count()

        invalid_count = (
            parsed_df
            .filter(invalid_condition)
            .count()
        )

        valid_count = total_count - invalid_count

        print(f"Topic: {topic}")
        print(f"Total records: {total_count}")
        print(f"Valid records: {valid_count}")
        print(f"Invalid records: {invalid_count}")

        parsed_df.printSchema()

        parsed_df.show(5, truncate=False)

        if total_count == 0:
            raise RuntimeError(
                f"No records found in {topic}"
            )

        if invalid_count > 0:
            raise RuntimeError(
                f"Invalid records found in {topic}"
            )

        print(f"[PASS] {topic}")

    finally:
        parsed_df.unpersist()


def main():
    spark = (
        SparkSession.builder
        .appName("TrafficParsingTest")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        test_topic(
            spark,
            "traffic.raw",
            TRAFFIC_SCHEMA,
        )

        test_topic(
            spark,
            "signals.raw",
            SIGNALS_SCHEMA,
        )

        print("\nALL PARSING TESTS PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()