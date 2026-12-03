"""Shared producer building blocks: a reliable Kafka producer and a file-based watermark."""
import json
import os
from collections.abc import Callable
from pathlib import Path

from confluent_kafka import Producer

# EXTERNAL listener by default (scripts run on the Mac). Inside Docker, set KAFKA_BOOTSTRAP_SERVERS=kafka:9092.
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
DATA_DIR = Path(__file__).resolve().parent.parent / "data"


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


def publish(producer: Producer, topic: str, records: list[dict], key: Callable[[dict], str]) -> None:
    """Send each record as JSON. `key` picks the message key, so each entity stays ordered in one partition."""
    for record in records:
        producer.produce(topic, key=key(record), value=json.dumps(record), on_delivery=on_delivery)
        producer.poll(0)  # serve delivery callbacks for messages already acknowledged
    # produce() is asynchronous: messages sit in a buffer. flush() blocks until all are delivered.
    producer.flush()


class FileWatermark:
    """Remembers the newest timestamp already sent, on disk, so it survives restarts."""

    def __init__(self, name: str):
        self.path = DATA_DIR / f"{name}_watermark.txt"

    def load(self) -> str | None:
        """Return the last timestamp sent, or None on the very first run."""
        return self.path.read_text().strip() if self.path.exists() else None

    def save(self, value: str) -> None:
        """Write atomically: write a temp file, then rename. A crash mid-write can't corrupt it."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(value)
        tmp.replace(self.path)
