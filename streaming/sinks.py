"""Postgres sink for foreachBatch: idempotent upserts, so a replayed micro-batch can't double-count.

    Replayable source (Kafka) + checkpoint + idempotent sink = effectively exactly-once.
"""
import os
from collections.abc import Callable

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

GENERATION_UPSERT = """
    INSERT INTO generation_readings
        (fuel_type, start_time, publish_time, settlement_date, settlement_period, generation_mw)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (fuel_type, start_time) DO UPDATE SET
        publish_time      = EXCLUDED.publish_time,
        settlement_date   = EXCLUDED.settlement_date,
        settlement_period = EXCLUDED.settlement_period,
        generation_mw     = EXCLUDED.generation_mw,
        updated_at        = now()
    -- Only let NEWER data win: replaying an old batch after a crash must not undo a correction.
    WHERE EXCLUDED.publish_time >= generation_readings.publish_time
"""
GENERATION_COLUMNS = ["fuelType", "startTime", "publishTime", "settlementDate", "settlementPeriod", "generation"]

CARBON_UPSERT = """
    INSERT INTO carbon_regional
        (region_id, period_from, period_to, region_name, forecast_gco2_kwh, intensity_index)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (region_id, period_from) DO UPDATE SET
        period_to         = EXCLUDED.period_to,
        region_name       = EXCLUDED.region_name,
        forecast_gco2_kwh = EXCLUDED.forecast_gco2_kwh,   -- revised forecasts overwrite: latest wins
        intensity_index   = EXCLUDED.intensity_index,
        updated_at        = now()
"""
CARBON_COLUMNS = ["regionid", "period_from", "period_to", "shortname", "forecast", "intensity_index"]


ALERT_UPSERT = """
    INSERT INTO alerts (alert_type, subject, window_start, window_end, severity, message, metric_value)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (alert_type, subject, window_start) DO UPDATE SET
        window_end   = EXCLUDED.window_end,
        severity     = EXCLUDED.severity,
        message      = EXCLUDED.message,        -- update mode re-emits a window as it grows
        metric_value = EXCLUDED.metric_value,
        updated_at   = now()
        -- first_seen_at is NOT updated: it records when the alert was first raised
"""
ALERT_COLUMNS = ["alert_type", "subject", "window_start", "window_end", "severity", "message", "metric_value"]


def _connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        options="-c timezone=UTC",   # Spark hands us UTC timestamps; store them as UTC
    )


def upsert_to_postgres(sql: str, columns: list[str]) -> Callable[[DataFrame, int], None]:
    """Build a foreachBatch function that upserts every row of a micro-batch."""

    def write_partition(rows) -> None:
        # Runs on the executors: one connection + one transaction per partition.
        params = [tuple(row) for row in rows]
        if not params:
            return
        with _connect() as conn, conn.cursor() as cur:
            cur.executemany(sql, params)
        # leaving the `with` block commits; an exception rolls the whole partition back

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.select(*columns).foreachPartition(write_partition)

    return write_batch


def alerts_to_postgres_and_kafka(bootstrap_servers: str, topic: str) -> Callable[[DataFrame, int], None]:
    """foreachBatch for alerts: upsert into Postgres (for the dashboard) AND publish to Kafka
    (for anything that wants to react: Slack bots, email, on-call tools).

    A replayed batch re-publishes to Kafka (at-least-once), so the message key is the alert's
    natural id: consumers can deduplicate on it. The Postgres side is idempotent via the upsert.
    """
    write_postgres = upsert_to_postgres(ALERT_UPSERT, ALERT_COLUMNS)

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()   # used twice below: don't recompute the batch
        try:
            write_postgres(batch_df, batch_id)
            (
                batch_df.select(
                    F.concat_ws("|", "alert_type", "subject", F.col("window_start").cast("string")).alias("key"),
                    F.to_json(F.struct(*ALERT_COLUMNS)).alias("value"),
                )
                .write.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap_servers)
                .option("topic", topic)
                .save()
            )
        finally:
            batch_df.unpersist()

    return write_batch
