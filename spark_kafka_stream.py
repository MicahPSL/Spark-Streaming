
import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


CSV_FILE = "/app/data/transactions.csv"

KAFKA_SERVER = "kafka:29092"
KAFKA_TOPIC = "transactions"

AMOUNT_COLUMN = "amount"
THRESHOLD = 450


def main():

    # TODO 2: Create SparkSession
    spark = (
        SparkSession.builder
        .appName("TransactionStreaming")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Read CSV column names to define the schema
    with open(
        CSV_FILE,
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)
        columns = reader.fieldnames or []

    print("Transaction columns:", columns)

    if AMOUNT_COLUMN not in columns:
        spark.stop()
        raise ValueError(
            f"Column '{AMOUNT_COLUMN}' not found. "
            f"Available columns: {columns}"
        )

    transaction_schema = StructType([
        StructField(name, StringType(), True)
        for name in columns
    ])

    # TODO 3 and 4: Read streaming data from Kafka
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_SERVER
        )
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    # TODO 5: Inspect Kafka schema
    kafka_df.printSchema()

    # TODO 6: Convert binary data into strings
    messages = kafka_df.selectExpr(
        "CAST(value AS STRING) AS message",
        "timestamp AS kafka_timestamp"
    )

    # Parse JSON transactions
    transactions = (
        messages.select(
            from_json(
                col("message"),
                transaction_schema
            ).alias("transaction"),
            col("kafka_timestamp")
        )
        .select(
            "transaction.*",
            "kafka_timestamp"
        )
        .withColumn(
            AMOUNT_COLUMN,
            col(AMOUNT_COLUMN).cast("double")
        )
    )

    transactions.printSchema()

    # TODO 7: Filter high-value transactions
    filtered_df = transactions.filter(
        col(AMOUNT_COLUMN) > THRESHOLD
    )

    # TODO 8: Write streaming results
    query = (
        filtered_df.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .trigger(processingTime="5 seconds")
        .start()
    )

    print("Transaction streaming is running...")
    print(f"Filtering transactions above {THRESHOLD}")

    # TODO 9: Keep streaming
    try:
        query.awaitTermination()

    except KeyboardInterrupt:
        print("Stopping streaming application...")

    # TODO 10: Gracefully stop Spark
    finally:
        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
