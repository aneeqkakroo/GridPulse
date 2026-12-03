"""Fetch FUELINST (generation by fuel type) from the Elexon BMRS API."""
from datetime import datetime, timedelta, timezone

import requests

ELEXON_URL = "https://data.elexon.co.uk/bmrs/api/v1/datasets/FUELINST"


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


if __name__ == "__main__":
    end = datetime.now(timezone.utc)
    start = end - timedelta(minutes=30)
    records = fetch_fuelinst(start, end)
    print(f"Fetched {len(records)} records")
    for r in records[:5]:
        print(r)
