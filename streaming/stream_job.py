"""GridPulse streaming job: Kafka -> parse + validate -> valid rows to console, invalid rows to the DLQ topic."""
import os

from pyspark.sql import SparkSession

from transforms import dead_letters, parse_generation, valid_generation

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
CHECKPOINTS = "/opt/gridpulse/checkpoints"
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

parsed = parse_generation(raw)

# Sink 1: valid, typed rows (console for now; Phase 3 replaces this with windows -> Postgres).
valid_query = (
    valid_generation(parsed).writeStream
    .queryName("generation_valid")
    .format("console")
    .option("truncate", False)
    .option("numRows", 5)
    # Each query gets its OWN checkpoint folder: offsets + state, so restarts resume instead of reprocessing.
    .option("checkpointLocation", f"{CHECKPOINTS}/generation_valid")
    .start()
)

# Sink 2: invalid rows -> dead-letter topic, with the reason and source offset.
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
