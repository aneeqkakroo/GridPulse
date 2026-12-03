"""Tests for the producers' pure logic: no network, no Kafka."""
import carbon
from common import FileWatermark


def test_flatten_gives_one_record_per_period_and_region():
    periods = [
        {"from": "2026-12-03T13:30Z", "to": "2026-12-03T14:00Z", "regions": [
            {"regionid": 1, "shortname": "North Scotland", "intensity": {"forecast": 0, "index": "very low"}},
            {"regionid": 8, "shortname": "West Midlands", "intensity": {"forecast": 218, "index": "high"}},
        ]},
        {"from": "2026-12-03T14:00Z", "to": "2026-12-03T14:30Z", "regions": [
            {"regionid": 1, "shortname": "North Scotland", "intensity": {"forecast": 3, "index": "very low"}},
        ]},
    ]

    rows = carbon.flatten(periods)

    assert len(rows) == 3
    assert rows[1] == {"from": "2026-12-03T13:30Z", "to": "2026-12-03T14:00Z", "regionid": 8,
                       "shortname": "West Midlands", "forecast": 218, "index": "high"}


def test_watermark_is_empty_on_first_run_then_remembers_the_last_value(tmp_path, monkeypatch):
    monkeypatch.setattr("common.DATA_DIR", tmp_path)
    wm = FileWatermark("test")

    assert wm.load() is None
    wm.save("2026-12-03T15:25:00Z")
    assert FileWatermark("test").load() == "2026-12-03T15:25:00Z"   # a NEW instance = a restart
    assert not any(tmp_path.glob("*.tmp"))                            # atomic write left no temp file
