"""GridPulse streaming job (medallion layout + serving layer).

    Kafka grid.generation.raw
      ├─► bronze    : every raw message              -> Parquet   data/bronze/generation
      ├─► silver    : parsed + valid + deduped       -> Parquet   data/silver/generation
      ├─► serving   : same deduped rows, upserted    -> Postgres  generation_readings
      ├─► alerts    : WIND_DROP, COAL_ONLINE (30-min windows) -> Postgres alerts + Kafka grid.alerts
      └─► DLQ       : invalid messages + reason      -> Kafka     grid.dlq

    Kafka grid.carbon.regional.raw
      ├─► bronze    : every raw message              -> Parquet   data/bronze/carbon
      ├─► serving   : valid rows, upserted           -> Postgres  carbon_regional
      ├─► alerts    : HIGH_CARBON (stateless filter) -> Postgres alerts + Kafka grid.alerts
      └─► DLQ       : invalid messages + reason      -> Kafka     grid.dlq

Every query has its OWN checkpoint folder, so each resumes independently after a restart.
"""
import os

from pyspark.sql import DataFrame, SparkSession

from sinks import (
    CARBON_COLUMNS,
    CARBON_UPSERT,
    GENERATION_COLUMNS,
    GENERATION_UPSERT,
    alerts_to_postgres_and_kafka,
    upsert_to_postgres,
)
from transforms import (
    bronze,
    carbon_alerts,
    dead_letters,
    deduplicate_generation,
    generation_alerts,
    parse_carbon,
    parse_generation,
    valid_carbon,
    valid_generation,
)

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
BASE = "/opt/gridpulse"
CHECKPOINTS = f"{BASE}/checkpoints"
DLQ_TOPIC = "grid.dlq"
ALERTS_TOPIC = "grid.alerts"

spark = (
    SparkSession.builder.appName("gridpulse-stream")
    .config("spark.sql.session.timeZone", "UTC")   # interpret and output every timestamp as UTC
    .config("spark.sql.shuffle.partitions", "3")   # default 200 is far too many for this data volume
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")  # hide Spark's very chatty INFO logs


def read_topic(topic: str) -> DataFrame:
    """A Kafka topic as an "unbounded table": every message is a new row."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")  # only used on a query's very first run; then its checkpoint decides
        .load()
    )


def to_parquet(df: DataFrame, name: str, path: str, partition_by: str | None = None):
    writer = (
        df.writeStream.queryName(name).format("parquet")
        .option("path", f"{BASE}/data/{path}")
        .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
        .trigger(processingTime="30 seconds")  # batch up small messages: fewer, bigger files
    )
    return (writer.partitionBy(partition_by) if partition_by else writer).start()


def to_postgres(df: DataFrame, name: str, sql: str, columns: list[str]):
    return (
        df.writeStream.queryName(name)
        .foreachBatch(upsert_to_postgres(sql, columns))
        .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
        .trigger(processingTime="15 seconds")
        .start()
    )


def to_alerts(df: DataFrame, name: str, output_mode: str = "append"):
    return (
        df.writeStream.queryName(name)
        .outputMode(output_mode)
        .foreachBatch(alerts_to_postgres_and_kafka(BOOTSTRAP_SERVERS, ALERTS_TOPIC))
        .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
        .trigger(processingTime="15 seconds")
        .start()
    )


def to_dlq(df: DataFrame, name: str):
    return (
        dead_letters(df).writeStream.queryName(name).format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("topic", DLQ_TOPIC)
        .option("checkpointLocation", f"{CHECKPOINTS}/{name}")
        .start()
    )


# --- Generation (Elexon FUELINST) ---
raw_generation = read_topic("grid.generation.raw")
parsed_generation = parse_generation(raw_generation)
deduped_generation = deduplicate_generation(valid_generation(parsed_generation), delay="1 hour")

to_parquet(bronze(raw_generation), "generation_bronze", "bronze/generation", partition_by="ingest_date")
to_parquet(deduped_generation, "generation_silver", "silver/generation")
to_postgres(deduped_generation, "generation_postgres", GENERATION_UPSERT, GENERATION_COLUMNS)
to_dlq(parsed_generation, "generation_dlq")
# Update mode: a window's alert is emitted as soon as it crosses the threshold (and re-emitted as
# the window grows), instead of waiting ~1.5 h for the watermark to close it. The upsert absorbs re-emits.
to_alerts(generation_alerts(valid_generation(parsed_generation)), "generation_alerts", output_mode="update")

# --- Regional carbon intensity ---
raw_carbon = read_topic("grid.carbon.regional.raw")
parsed_carbon = parse_carbon(raw_carbon)

to_parquet(bronze(raw_carbon), "carbon_bronze", "bronze/carbon", partition_by="ingest_date")
to_postgres(valid_carbon(parsed_carbon), "carbon_postgres", CARBON_UPSERT, CARBON_COLUMNS)
to_dlq(parsed_carbon, "carbon_dlq")
to_alerts(carbon_alerts(valid_carbon(parsed_carbon)), "carbon_alerts")   # stateless -> plain append

# Block until any query stops (or fails), so the container keeps running.
spark.streams.awaitAnyTermination()
