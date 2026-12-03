"""Pure DataFrame transformations: no Kafka, no sinks. Easy to unit-test with small in-memory DataFrames."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

# The data contract for grid.generation.raw: field names and types every message must follow.
GENERATION_SCHEMA = StructType([
    StructField("dataset", StringType()),
    StructField("publishTime", TimestampType()),
    StructField("startTime", TimestampType()),       # EVENT time: when the generation happened
    StructField("settlementDate", StringType()),
    StructField("settlementPeriod", IntegerType()),
    StructField("fuelType", StringType()),
    StructField("generation", IntegerType()),        # MW; can be negative for interconnector exports
])


def parse_generation(kafka_df: DataFrame) -> DataFrame:
    """Parse the JSON value against the schema and label each row with an error_reason (null = valid).

    from_json never throws: on text that isn't JSON at all it returns a struct of all-null fields,
    and a field it can't read as the right type becomes null. So we detect "not JSON" separately
    with try_parse_json (null = unparseable), then check fields for nulls in order, keeping the FIRST problem.
    """
    parsed = kafka_df.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("raw_value"),   # keep the original text for the DLQ
        "topic", "partition", "offset",
        F.from_json(F.col("value").cast("string"), GENERATION_SCHEMA).alias("data"),
    )

    error_reason = (
        F.when(F.try_parse_json("raw_value").isNull(), "malformed_json")
        .when(F.col("data.fuelType").isNull(), "missing_fuelType")
        .when(F.col("data.startTime").isNull(), "invalid_startTime")
        .when(F.col("data.generation").isNull(), "invalid_generation")
        # no .otherwise() -> null when every check passes
    )
    return parsed.withColumn("error_reason", error_reason)


def valid_generation(parsed: DataFrame) -> DataFrame:
    """Rows that passed validation, flattened into typed columns."""
    return parsed.filter(F.col("error_reason").isNull()).select(
        "data.fuelType", "data.startTime", "data.publishTime",
        "data.settlementDate", "data.settlementPeriod", "data.generation",
    )


def deduplicate_generation(valid: DataFrame, delay: str = "1 hour") -> DataFrame:
    """Keep one row per (fuelType, startTime): the natural key of a reading.

    The watermark bounds the state: Spark only remembers keys whose startTime is within `delay`
    of the newest startTime seen, then forgets them. Without it, the set of seen keys grows forever.
    Side effect: a row arriving MORE than `delay` behind the newest event time is dropped as too late.
    """
    return valid.withWatermark("startTime", delay).dropDuplicates(["fuelType", "startTime"])


def bronze(kafka_df: DataFrame) -> DataFrame:
    """Every raw message exactly as received, plus its Kafka coordinates. Nothing is filtered out."""
    return kafka_df.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.to_date("timestamp").alias("ingest_date"),   # partition column: one folder per day
    )


def dead_letters(parsed: DataFrame) -> DataFrame:
    """Rows that failed, shaped as Kafka messages (key + JSON value) for the DLQ topic.

    The value carries everything needed to debug and replay: the original text, why it failed,
    and exactly where it came from (topic/partition/offset).
    """
    return parsed.filter(F.col("error_reason").isNotNull()).select(
        F.col("key"),
        F.to_json(F.struct(
            "error_reason", "raw_value", "topic", "partition", "offset",
            F.current_timestamp().alias("failed_at"),
        )).alias("value"),
    )
