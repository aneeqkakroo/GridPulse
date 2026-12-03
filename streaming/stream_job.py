"""GridPulse streaming job, step 1: read the generation topic from Kafka and print it to the console."""
import os

from pyspark.sql import SparkSession

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

spark = SparkSession.builder.appName("gridpulse-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")  # hide Spark's very chatty INFO logs

# A Kafka topic as an "unbounded table": every message is a new row.
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", "grid.generation.raw")
    .option("startingOffsets", "earliest")  # your decision: read history first, then live data
    .load()
)

# Kafka gives us key and value as raw BYTES, plus metadata columns. Cast the bytes to text.
messages = raw.selectExpr(
    "CAST(key AS STRING) AS key",
    "CAST(value AS STRING) AS value",
    "partition",
    "offset",
    "timestamp AS kafka_timestamp",
)

query = (
    messages.writeStream.format("console")
    .option("truncate", False)
    .option("numRows", 5)
    .start()
)
query.awaitTermination()
