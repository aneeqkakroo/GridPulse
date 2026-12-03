"""Fetch FUELINST (generation by fuel type) from the Elexon BMRS API and publish to Kafka."""
import time
from datetime import datetime, timedelta, timezone

import requests
from confluent_kafka import Producer

from common import FileWatermark, make_producer, publish

ELEXON_URL = "https://data.elexon.co.uk/bmrs/api/v1/datasets/FUELINST"
TOPIC = "grid.generation.raw"
POLL_SECONDS = 60          # Elexon publishes every 5 min; polling each minute keeps latency low
FIRST_RUN_LOOKBACK = timedelta(minutes=30)
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

# Watermark = publishTime of the newest record already sent.
watermark = FileWatermark("elexon")


def fetch_fuelinst(start: datetime, end: datetime) -> list[dict]:
    """Return FUELINST records published between start and end (UTC)."""
    # 1. Query-string parameters. The API expects ISO-8601 UTC timestamps.
    params = {
        "publishDateTimeFrom": start.strftime(TIME_FORMAT),
        "publishDateTimeTo": end.strftime(TIME_FORMAT),
        "format": "json",
    }

    # 2. Always set a timeout: without one, a hung API freezes the producer forever.
    response = requests.get(ELEXON_URL, params=params, timeout=30)

    # 3. Fail loudly on 4xx/5xx instead of silently processing an error page.
    response.raise_for_status()

    # 4. The records live under the "data" key of the JSON body.
    return response.json()["data"]


def run_once(producer: Producer) -> None:
    """One poll cycle: fetch everything newer than the watermark, publish it, then advance the watermark."""
    last = watermark.load()
    now = datetime.now(timezone.utc)
    if last is None:
        start = now - FIRST_RUN_LOOKBACK
    else:
        start = datetime.strptime(last, TIME_FORMAT).replace(tzinfo=timezone.utc)

    records = fetch_fuelinst(start, now)
    # The API's "from" bound is inclusive, so records AT the watermark come back again: drop them.
    # (ISO-8601 UTC strings sort correctly as plain strings.)
    if last is not None:
        records = [r for r in records if r["publishTime"] > last]

    if not records:
        print(f"{now:%H:%M:%S} no new records (watermark {last})")
        return

    # Key = fuelType: same fuel -> same partition -> stays in time order
    publish(producer, TOPIC, records, key=lambda r: r["fuelType"])
    # ORDER MATTERS: advance the watermark only AFTER Kafka confirmed delivery (at-least-once).
    # Crash between publish and save -> those records are re-sent next time (duplicates, never loss).
    new_watermark = max(r["publishTime"] for r in records)
    watermark.save(new_watermark)
    print(f"{now:%H:%M:%S} published {len(records)} records, watermark -> {new_watermark}")


if __name__ == "__main__":
    producer = make_producer()
    print(f"Elexon producer started: polling every {POLL_SECONDS}s -> topic {TOPIC}. Ctrl+C to stop.")
    try:
        while True:
            try:
                run_once(producer)
            except requests.RequestException as exc:
                # A flaky API shouldn't kill the producer: log it and try again next cycle.
                print(f"Elexon API error, will retry: {exc}")
            time.sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        print("Stopping: flushing any buffered messages...")
        producer.flush()
