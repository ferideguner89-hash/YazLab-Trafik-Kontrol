import os

from pyspark.sql import SparkSession


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:29092"
)

spark = (
    SparkSession.builder
    .appName("TrafficKafkaConnectionTest")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark started successfully.")
print(f"Kafka broker: {KAFKA_BOOTSTRAP_SERVERS}")

try:
    raw_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", "traffic.raw")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 1000)
        .load()
    )

    messages = raw_df.selectExpr(
        "CAST(key AS STRING) AS kafka_key",
        "CAST(value AS STRING) AS message",
        "partition",
        "offset"
    )

    query = (
        messages.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("numRows", 5)
        .trigger(availableNow=True)
        .start()
    )

    query.awaitTermination()

    print("Kafka-Spark connection test completed.")

finally:
    spark.stop()