"""GridPulse streaming job (medallion layout).

    Kafka grid.generation.raw
      ├─► bronze   : every raw message           -> Parquet  data/bronze/generation
      ├─► silver   : parsed + valid + deduped    -> Parquet  data/silver/generation
      └─► DLQ      : invalid messages + reason   -> Kafka    grid.dlq
"""
import os

from pyspark.sql import SparkSession

from transforms import bronze, dead_letters, deduplicate_generation, parse_generation, valid_generation

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
BASE = "/opt/gridpulse"
CHECKPOINTS = f"{BASE}/checkpoints"
DLQ_TOPIC = "grid.dlq"

spark = SparkSession.builder.appName("gridpulse-stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")  # hide Spark's very chatty INFO logs

# A Kafka topic as an "unbounded table": every message is a new row.
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", "grid.generation.raw")
    .option("startingOffsets", "earliest")  # only used on the very first run; then the checkpoint decides
    .load()
)

# Bronze: archive everything as received. File sink + checkpoint = exactly-once output files.
bronze_query = (
    bronze(raw).writeStream
    .queryName("generation_bronze")
    .format("parquet")
    .partitionBy("ingest_date")
    .option("path", f"{BASE}/data/bronze/generation")
    .option("checkpointLocation", f"{CHECKPOINTS}/generation_bronze")
    .trigger(processingTime="30 seconds")  # batch up small messages: fewer, bigger files
    .start()
)

parsed = parse_generation(raw)

# Silver: valid, typed, deduplicated readings.
silver_query = (
    deduplicate_generation(valid_generation(parsed), delay="1 hour").writeStream
    .queryName("generation_silver")
    .format("parquet")
    .option("path", f"{BASE}/data/silver/generation")
    .option("checkpointLocation", f"{CHECKPOINTS}/generation_silver")
    .trigger(processingTime="30 seconds")
    .start()
)

# DLQ: invalid rows -> dead-letter topic, with the reason and source offset.
dlq_query = (
    dead_letters(parsed).writeStream
    .queryName("generation_dlq")
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("topic", DLQ_TOPIC)
    .option("checkpointLocation", f"{CHECKPOINTS}/generation_dlq")
    .start()
)

# Block until any query stops (or fails), so the container keeps running.
spark.streams.awaitAnyTermination()
