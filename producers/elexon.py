"""Fetch FUELINST (generation by fuel type) from the Elexon BMRS API and publish to Kafka."""
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from confluent_kafka import Producer

ELEXON_URL = "https://data.elexon.co.uk/bmrs/api/v1/datasets/FUELINST"
TOPIC = "grid.generation.raw"
# EXTERNAL listener: this script runs on the Mac, not inside Docker
BOOTSTRAP_SERVERS = "localhost:19092"

# Watermark = publishTime of the newest record already sent. Stored on disk so it survives restarts.
WATERMARK_FILE = Path(__file__).resolve().parent.parent / "data" / "elexon_watermark.txt"
POLL_SECONDS = 60          # Elexon publishes every 5 min; polling each minute keeps latency low
FIRST_RUN_LOOKBACK = timedelta(minutes=30)
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def load_watermark() -> str | None:
    """Return the last publishTime we sent, or None on the very first run."""
    if WATERMARK_FILE.exists():
        return WATERMARK_FILE.read_text().strip()
    return None


def save_watermark(publish_time: str) -> None:
    """Write atomically: write a temp file, then rename. A crash mid-write can't corrupt the watermark."""
    WATERMARK_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = WATERMARK_FILE.with_suffix(".tmp")
    tmp.write_text(publish_time)
    tmp.replace(WATERMARK_FILE)


def fetch_fuelinst(start: datetime, end: datetime) -> list[dict]:
    """Return FUELINST records published between start and end (UTC)."""
    # 1. Query-string parameters. The API expects ISO-8601 UTC timestamps.
    params = {
        "publishDateTimeFrom": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "publishDateTimeTo": end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "format": "json",
    }

    # 2. Always set a timeout: without one, a hung API freezes the producer forever.
    response = requests.get(ELEXON_URL, params=params, timeout=30)

    # 3. Fail loudly on 4xx/5xx instead of silently processing an error page.
    response.raise_for_status()

    # 4. The records live under the "data" key of the JSON body.
    return response.json()["data"]


def make_producer() -> Producer:
    """A producer configured for no data loss (acks=all) and no retry duplicates (idempotence)."""
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
    })


def on_delivery(err, msg) -> None:
    """Called once per message when Kafka confirms (or rejects) it."""
    if err is not None:
        print(f"Delivery FAILED for key={msg.key()}: {err}")


def publish(producer: Producer, records: list[dict]) -> None:
    """Send each record to Kafka, keyed by fuelType so each fuel stays ordered in one partition."""
    for record in records:
        producer.produce(
            TOPIC,
            key=record["fuelType"],         # your decision A2: same fuel -> same partition -> ordered
            value=json.dumps(record),       # your decision B2: valid JSON that Spark can parse
            on_delivery=on_delivery,
        )
        producer.poll(0)  # serve delivery callbacks for messages already acknowledged
    # produce() is asynchronous: messages sit in a buffer. flush() blocks until all are delivered.
    producer.flush()


def run_once(producer: Producer) -> None:
    """One poll cycle: fetch everything newer than the watermark, publish it, then advance the watermark."""
    watermark = load_watermark()
    now = datetime.now(timezone.utc)
    if watermark is None:
        start = now - FIRST_RUN_LOOKBACK
    else:
        start = datetime.strptime(watermark, TIME_FORMAT).replace(tzinfo=timezone.utc)

    records = fetch_fuelinst(start, now)
    # The API's "from" bound is inclusive, so records AT the watermark come back again: drop them.
    # (ISO-8601 UTC strings sort correctly as plain strings.)
    if watermark is not None:
        records = [r for r in records if r["publishTime"] > watermark]

    if not records:
        print(f"{now:%H:%M:%S} no new records (watermark {watermark})")
        return

    publish(producer, records)  # includes flush(): returns only once Kafka has confirmed every message
    # ORDER MATTERS: advance the watermark only AFTER Kafka confirmed delivery.
    # Crash between publish and save -> those records are re-sent next time (duplicates, never loss).
    new_watermark = max(r["publishTime"] for r in records)
    save_watermark(new_watermark)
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
