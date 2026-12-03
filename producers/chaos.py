"""Chaos mode: send deliberately bad data to prove the pipeline copes with it.

    make chaos         -> runs this script
    make chaos-check   -> verifies each defence worked (scripts/chaos_check.sh)

What gets sent to grid.generation.raw, and what SHOULD happen:
    malformed   : text that isn't JSON                 -> grid.dlq (malformed_json)
    schema      : JSON that breaks the data contract    -> grid.dlq (invalid_<field>)
    duplicates  : the latest real readings, 3x again    -> dropped by Spark dedup / absorbed by the upsert
    late        : a reading 3 days old (> 1 h watermark)-> dropped by the watermark, kept in bronze only
"""
import json
from datetime import datetime, timedelta, timezone

from common import make_producer, publish
from elexon import TIME_FORMAT, TOPIC, fetch_fuelinst

LATE_MARKER_MW = 999_999   # an impossible value: if it ever reaches Postgres, the watermark failed


def main() -> None:
    producer = make_producer()
    now = datetime.now(timezone.utc)

    # 1 + 2. Bad messages, keyed CHAOS-* so they're easy to find in the DLQ
    bad = [
        ("CHAOS-MALFORMED", "hello"),
        ("CHAOS-MALFORMED", "{not valid json"),
        ("CHAOS-MALFORMED", ""),
        ("CHAOS-SCHEMA", json.dumps({"generation": 500, "startTime": now.strftime(TIME_FORMAT)})),
        ("CHAOS-SCHEMA", json.dumps({"fuelType": "WIND", "startTime": now.strftime(TIME_FORMAT),
                                     "publishTime": now.strftime(TIME_FORMAT), "generation": "lots"})),
    ]
    for key, value in bad:
        producer.produce(TOPIC, key=key, value=value)
    producer.flush()
    print(f"sent {len(bad)} bad messages (3 malformed, 2 schema violations)")

    # 3. Duplicates: re-send the latest real readings three more times
    latest = fetch_fuelinst(now - timedelta(minutes=10), now)
    for _ in range(3):
        publish(producer, TOPIC, latest, key=lambda r: r["fuelType"])
    print(f"sent {len(latest) * 3} duplicates ({len(latest)} real readings x 3)")

    # 4. Late data: a perfectly valid reading, but 3 days old
    old = now - timedelta(days=3)
    late = {"dataset": "FUELINST", "publishTime": old.strftime(TIME_FORMAT), "startTime": old.strftime(TIME_FORMAT),
            "settlementDate": old.strftime("%Y-%m-%d"), "settlementPeriod": 1,
            "fuelType": "WIND", "generation": LATE_MARKER_MW}
    publish(producer, TOPIC, [late], key=lambda r: r["fuelType"])
    print(f"sent 1 late reading (startTime {late['startTime']}, generation {LATE_MARKER_MW})")

    print("\nGive Spark ~30 seconds, then run:  make chaos-check")


if __name__ == "__main__":
    main()
