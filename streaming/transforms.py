"""Pure DataFrame transformations: no Kafka, no sinks. Easy to unit-test with small in-memory DataFrames."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

# ---------------------------------------------------------------------------------------------
# Data contracts: field names and types every message on a topic must follow.
# ---------------------------------------------------------------------------------------------
GENERATION_SCHEMA = StructType([
    StructField("dataset", StringType()),
    StructField("publishTime", TimestampType()),
    StructField("startTime", TimestampType()),       # EVENT time: when the generation happened
    StructField("settlementDate", StringType()),
    StructField("settlementPeriod", IntegerType()),
    StructField("fuelType", StringType()),
    StructField("generation", IntegerType()),        # MW; negative for interconnector exports
])
# Fields that must be present and readable, checked in this order (first failure wins).
GENERATION_REQUIRED = ["fuelType", "startTime", "publishTime", "generation"]

CARBON_SCHEMA = StructType([
    StructField("from", TimestampType()),            # EVENT time: start of the 30-min period
    StructField("to", TimestampType()),
    StructField("regionid", IntegerType()),
    StructField("shortname", StringType()),
    StructField("forecast", IntegerType()),          # gCO2/kWh
    StructField("index", StringType()),              # "very low" ... "very high"
])
CARBON_REQUIRED = ["regionid", "from", "to", "shortname"]
# The Carbon Intensity API sends minutes but no seconds: "2026-12-03T13:30Z"
CARBON_JSON_OPTIONS = {"timestampFormat": "yyyy-MM-dd'T'HH:mmX"}


def parse_with_contract(kafka_df: DataFrame, schema: StructType, required: list[str],
                        options: dict | None = None) -> DataFrame:
    """Parse the JSON value against `schema` and label each row with an error_reason (null = valid).

    from_json never throws: on text that isn't JSON at all it returns a struct of all-null fields,
    and a field it can't read as the right type becomes null. So we detect "not JSON" separately
    with try_parse_json (null = unparseable), then check required fields for nulls in order.
    """
    parsed = kafka_df.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("raw_value"),   # keep the original text for the DLQ
        "topic", "partition", "offset",
        F.from_json(F.col("value").cast("string"), schema, options or {}).alias("data"),
    )

    error_reason = F.when(F.try_parse_json("raw_value").isNull(), "malformed_json")
    for field in required:
        error_reason = error_reason.when(F.col(f"data.{field}").isNull(), f"invalid_{field}")
    # no .otherwise() -> null when every check passes
    return parsed.withColumn("error_reason", error_reason)


def parse_generation(kafka_df: DataFrame) -> DataFrame:
    return parse_with_contract(kafka_df, GENERATION_SCHEMA, GENERATION_REQUIRED)


def parse_carbon(kafka_df: DataFrame) -> DataFrame:
    return parse_with_contract(kafka_df, CARBON_SCHEMA, CARBON_REQUIRED, CARBON_JSON_OPTIONS)


def valid_generation(parsed: DataFrame) -> DataFrame:
    """Rows that passed validation, flattened into typed columns."""
    return parsed.filter(F.col("error_reason").isNull()).select(
        "data.fuelType", "data.startTime", "data.publishTime",
        "data.settlementDate", "data.settlementPeriod", "data.generation",
    )


def valid_carbon(parsed: DataFrame) -> DataFrame:
    """Valid carbon rows. Not deduplicated in Spark on purpose: forecasts get REVISED,
    so the Postgres upsert (latest wins) is the right place to collapse repeats."""
    return parsed.filter(F.col("error_reason").isNull()).select(
        F.col("data.regionid").alias("regionid"),
        F.col("data.from").alias("period_from"),
        F.col("data.to").alias("period_to"),
        F.col("data.shortname").alias("shortname"),
        F.col("data.forecast").alias("forecast"),
        F.col("data.index").alias("intensity_index"),
    )


def deduplicate_generation(valid: DataFrame, delay: str = "1 hour") -> DataFrame:
    """Keep one row per (fuelType, startTime): the natural key of a reading.

    The watermark bounds the state: Spark only remembers keys whose startTime is within `delay`
    of the newest startTime seen, then forgets them. Without it, the set of seen keys grows forever.
    Side effect: a row arriving MORE than `delay` behind the newest event time is dropped as too late.
    """
    return valid.withWatermark("startTime", delay).dropDuplicates(["fuelType", "startTime"])


# ---------------------------------------------------------------------------------------------
# Alerts. Every alert has the same shape, so one sink handles them all:
#   alert_type, subject, window_start, window_end, severity, message, metric_value
# ---------------------------------------------------------------------------------------------
WIND_DROP_MW = 1000          # wind falling by more than this within one settlement period
HIGH_CARBON_GCO2 = 350       # regional forecast at or above this


def generation_alerts(valid: DataFrame, delay: str = "1 hour") -> DataFrame:
    """Windowed alerts on 30-minute event-time windows (aligned to settlement periods).

    Runs on the NON-deduplicated stream (Spark can't chain dedup + window in update mode),
    so every aggregate here is duplicate-insensitive: max, and first/last value by event time.
    avg/sum/count would be skewed by duplicates.
    """
    windows = (
        valid.withWatermark("startTime", delay)
        .groupBy(F.window("startTime", "30 minutes"), "fuelType")
        .agg(
            F.min_by("generation", "startTime").alias("first_mw"),   # value at the EARLIEST reading
            F.max_by("generation", "startTime").alias("last_mw"),    # value at the LATEST reading
            F.max("generation").alias("max_mw"),
        )
        .withColumn("change_mw", F.col("last_mw") - F.col("first_mw"))
    )

    wind_drop = windows.filter((F.col("fuelType") == "WIND") & (F.col("change_mw") <= -WIND_DROP_MW)).select(
        F.lit("WIND_DROP").alias("alert_type"),
        F.lit("Wind").alias("subject"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.lit("warning").alias("severity"),
        F.format_string("Wind fell %,d MW (%,d -> %,d MW) in one settlement period",
                        -F.col("change_mw"), F.col("first_mw"), F.col("last_mw")).alias("message"),
        F.col("change_mw").cast("double").alias("metric_value"),
    )

    coal_online = windows.filter((F.col("fuelType") == "COAL") & (F.col("max_mw") > 0)).select(
        F.lit("COAL_ONLINE").alias("alert_type"),
        F.lit("Coal").alias("subject"),
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.lit("critical").alias("severity"),
        F.format_string("Coal generating %,d MW", F.col("max_mw")).alias("message"),
        F.col("max_mw").cast("double").alias("metric_value"),
    )

    return wind_drop.unionByName(coal_online)


def carbon_alerts(valid: DataFrame) -> DataFrame:
    """Stateless rule: one row in, one alert out. No window or watermark needed."""
    return valid.filter(
        F.col("regionid").between(1, 14)                  # 15-18 are England/Scotland/Wales/GB totals
        & (F.col("forecast") >= HIGH_CARBON_GCO2)
    ).select(
        F.lit("HIGH_CARBON").alias("alert_type"),
        F.col("shortname").alias("subject"),
        F.col("period_from").alias("window_start"),
        F.col("period_to").alias("window_end"),
        F.lit("info").alias("severity"),
        F.format_string("%s forecast at %d gCO2/kWh (%s)",
                        F.col("shortname"), F.col("forecast"), F.col("intensity_index")).alias("message"),
        F.col("forecast").cast("double").alias("metric_value"),
    )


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
