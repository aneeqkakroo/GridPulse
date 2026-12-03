"""Postgres sink for foreachBatch: idempotent upserts, so a replayed micro-batch can't double-count.

    Replayable source (Kafka) + checkpoint + idempotent sink = effectively exactly-once.
"""
import os
from typing import Callable

import psycopg
from pyspark.sql import DataFrame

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
