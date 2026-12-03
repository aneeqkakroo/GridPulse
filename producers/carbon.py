"""Fetch regional carbon intensity from the National Grid Carbon Intensity API and publish to Kafka."""
import time
from datetime import datetime, timedelta, timezone

import requests
from confluent_kafka import Producer

from common import FileWatermark, make_producer, publish

CARBON_URL = "https://api.carbonintensity.org.uk/regional/intensity/{start}/{end}"
TOPIC = "grid.carbon.regional.raw"
POLL_SECONDS = 300         # data is per 30-min period; polling every 5 min is plenty
FIRST_RUN_LOOKBACK = timedelta(hours=2)
TIME_FORMAT = "%Y-%m-%dT%H:%MZ"   # this API uses minutes, no seconds

# Watermark = "from" of the newest 30-minute period already sent.
watermark = FileWatermark("carbon")


def fetch_regional(start: datetime, end: datetime) -> list[dict]:
    """Return the list of 30-minute periods (each with 18 regions) between start and end."""
    url = CARBON_URL.format(start=start.strftime(TIME_FORMAT), end=end.strftime(TIME_FORMAT))
    response = requests.get(url, timeout=30)
    response.raise_for_status()
    return response.json()["data"]


def flatten(periods: list[dict]) -> list[dict]:
    """Nested periods -> one flat record per (period, region). Kafka works best with small, flat events."""
    rows = []
    for period in periods:
        for region in period["regions"]:
            rows.append({
                "from": period["from"],
                "to": period["to"],
                "regionid": region["regionid"],
                "shortname": region["shortname"],
                "forecast": region["intensity"]["forecast"],   # nested: region -> intensity -> forecast
                "index": region["intensity"]["index"],
            })
    return rows


def run_once(producer: Producer) -> None:
    """One poll cycle: fetch periods newer than the watermark, publish them, then advance the watermark."""
    last = watermark.load()
    now = datetime.now(timezone.utc)
    if last is None:
        start = now - FIRST_RUN_LOOKBACK
    else:
        start = datetime.strptime(last, TIME_FORMAT).replace(tzinfo=timezone.utc)

    records = flatten(fetch_regional(start, now))
    # The API also returns the period that overlaps `start`, so drop anything at or before the watermark.
    if last is not None:
        records = [r for r in records if r["from"] > last]

    if not records:
        print(f"{now:%H:%M:%S} no new periods (watermark {last})")
        return

    # Key = regionid: each region's readings stay in time order in one partition
    publish(producer, TOPIC, records, key=lambda r: str(r["regionid"]))
    # Advance the watermark only AFTER Kafka confirmed delivery (at-least-once).
    new_watermark = max(r["from"] for r in records)
    watermark.save(new_watermark)
    print(f"{now:%H:%M:%S} published {len(records)} records, watermark -> {new_watermark}")


if __name__ == "__main__":
    producer = make_producer()
    print(f"Carbon producer started: polling every {POLL_SECONDS}s -> topic {TOPIC}. Ctrl+C to stop.")
    try:
        while True:
            try:
                run_once(producer)
            except requests.RequestException as exc:
                print(f"Carbon API error, will retry: {exc}")
            time.sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        print("Stopping: flushing any buffered messages...")
        producer.flush()
