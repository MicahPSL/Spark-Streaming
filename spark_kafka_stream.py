
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


def main():

    # TODO 2: Create a SparkSession
    spark = (
        SparkSession.builder
        .appName("KafkaSparkStreaming")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # TODO 3: Define Kafka connection parameters
    kafka_server = "kafka:29092"
    kafka_topic = "events"

    # TODO 4: Read data from Kafka as a streaming DataFrame
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_server)
        .option("subscribe", kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    # TODO 5: Inspect the schema
    print("Kafka DataFrame schema:")
    kafka_df.printSchema()

    # TODO 6: Convert binary Kafka messages into strings
    messages = kafka_df.selectExpr(
        "CAST(key AS STRING) AS key",
        "CAST(value AS STRING) AS message",
        "timestamp"
    )

    print("Parsed DataFrame schema:")
    messages.printSchema()

    # TODO 7: Filter messages containing ERROR
    filtered_df = messages
    # filtered_df = messages.filter(
    #     col("message").contains("ERROR")
    # )

    # TODO 8: Write streaming results to the console
    query = (
        filtered_df.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .trigger(processingTime="5 seconds")
        .start()
    )

    print("Spark Streaming application is running...")

    # TODO 9: Keep the streaming query running
    try:
        query.awaitTermination()

    except KeyboardInterrupt:
        print("Stopping streaming application...")

    # TODO 10: Gracefully stop the application
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
