"""Tests for the pure Spark transformations. Streaming logic tested on small, static DataFrames:
the same DataFrame code runs in batch and streaming, which is what makes this possible."""
import json
from datetime import datetime

from transforms import (
    carbon_alerts,
    dead_letters,
    deduplicate_generation,
    generation_alerts,
    parse_carbon,
    parse_generation,
    valid_carbon,
    valid_generation,
)


def reading(fuel="WIND", start="2026-12-03T15:00:00Z", mw=9000, publish="2026-12-03T15:05:00Z"):
    return (fuel, json.dumps({"fuelType": fuel, "startTime": start, "publishTime": publish,
                              "settlementDate": "2026-12-03", "settlementPeriod": 31, "generation": mw}))


def carbon(region_id=11, name="South West England", forecast=382, start="2026-12-03T16:00Z", end="2026-12-03T16:30Z"):
    return (str(region_id), json.dumps({"from": start, "to": end, "regionid": region_id, "shortname": name,
                                        "forecast": forecast, "index": "very high"}))


# --- Parsing and validation (the data contract) --------------------------------------------------

def test_valid_reading_is_parsed_into_typed_columns(kafka_df):
    rows = valid_generation(parse_generation(kafka_df([reading()]))).collect()

    assert len(rows) == 1
    assert rows[0].fuelType == "WIND"
    assert rows[0].generation == 9000
    assert rows[0].startTime == datetime(2026, 12, 3, 15, 0)


def test_each_kind_of_bad_message_gets_the_right_error_reason(kafka_df):
    bad = [
        ("A", "hello"),                                                                  # not JSON at all
        ("B", '{"generation": 500, "startTime": "2026-12-03T15:00:00Z"}'),               # no fuelType
        ("C", '{"fuelType": "WIND", "startTime": "yesterday", "generation": 1}'),        # unreadable time
        ("D", '{"fuelType": "WIND", "startTime": "2026-12-03T15:00:00Z", '
              '"publishTime": "2026-12-03T15:05:00Z", "generation": "lots"}'),           # wrong type
    ]
    reasons = {r.key: r.error_reason for r in parse_generation(kafka_df(bad)).collect()}

    assert reasons == {"A": "malformed_json", "B": "invalid_fuelType",
                       "C": "invalid_startTime", "D": "invalid_generation"}


def test_dead_letters_keep_the_original_text_and_where_it_came_from(kafka_df):
    dlq = dead_letters(parse_generation(kafka_df([reading(), ("BAD", "hello")]))).collect()

    assert len(dlq) == 1                                   # the valid reading is NOT in the DLQ
    payload = json.loads(dlq[0].value)
    assert payload["raw_value"] == "hello"
    assert payload["error_reason"] == "malformed_json"
    assert (payload["topic"], payload["partition"], payload["offset"]) == ("grid.generation.raw", 0, 1)


def test_carbon_timestamps_without_seconds_are_parsed(kafka_df):
    rows = valid_carbon(parse_carbon(kafka_df([carbon()], topic="grid.carbon.regional.raw"))).collect()

    assert len(rows) == 1
    assert rows[0].period_from == datetime(2026, 12, 3, 16, 0)
    assert rows[0].period_to == datetime(2026, 12, 3, 16, 30)


# --- Deduplication -----------------------------------------------------------------------------

def test_duplicates_collapse_to_one_row_per_fuel_and_start_time(kafka_df):
    messages = [reading(), reading(), reading(),                     # same reading sent 3 times
                reading(start="2026-12-03T15:05:00Z"),               # different time -> kept
                reading(fuel="CCGT")]                                # different fuel -> kept
    deduped = deduplicate_generation(valid_generation(parse_generation(kafka_df(messages))))

    assert deduped.count() == 3


# --- Alerts ------------------------------------------------------------------------------------

def wind_series(values_mw, fuel="WIND"):
    """Readings every 5 minutes from 15:00, all inside one 30-minute window."""
    return [reading(fuel=fuel, start=f"2026-12-03T15:{5 * i:02d}:00Z", mw=mw) for i, mw in enumerate(values_mw)]


def alerts_for(kafka_df, messages):
    return generation_alerts(valid_generation(parse_generation(kafka_df(messages)))).collect()


def test_wind_drop_alert_fires_when_wind_falls_more_than_threshold(kafka_df):
    alerts = alerts_for(kafka_df, wind_series([9000, 8500, 7000]))

    assert [(a.alert_type, a.metric_value) for a in alerts] == [("WIND_DROP", -2000.0)]
    assert alerts[0].window_start == datetime(2026, 12, 3, 15, 0)
    assert "fell 2,000 MW" in alerts[0].message


def test_wind_drop_is_not_fooled_by_duplicate_readings(kafka_df):
    series = wind_series([9000, 8500, 7000])
    with_duplicates = series + [series[1], series[2]]   # 15:05 and 15:10 readings sent twice

    alerts = alerts_for(kafka_df, with_duplicates)

    assert [a.metric_value for a in alerts] == [-2000.0]


def test_small_wind_change_raises_no_alert(kafka_df):
    assert alerts_for(kafka_df, wind_series([9000, 8900, 8800])) == []


def test_wind_rise_raises_no_alert(kafka_df):
    assert alerts_for(kafka_df, wind_series([7000, 8500, 9000])) == []


def test_coal_alert_fires_when_coal_generates(kafka_df):
    alerts = alerts_for(kafka_df, wind_series([0, 0, 450], fuel="COAL"))

    assert [(a.alert_type, a.severity, a.metric_value) for a in alerts] == [("COAL_ONLINE", "critical", 450.0)]


def test_no_coal_alert_when_coal_stays_at_zero(kafka_df):
    assert alerts_for(kafka_df, wind_series([0, 0, 0], fuel="COAL")) == []


def test_high_carbon_alert_only_for_real_regions_above_threshold(kafka_df):
    messages = [
        carbon(region_id=11, name="South West England", forecast=382),   # above 350 -> alert
        carbon(region_id=1, name="North Scotland", forecast=0),          # below -> no alert
        carbon(region_id=18, name="GB", forecast=400),                   # 15-18 are national totals -> skip
    ]
    parsed = valid_carbon(parse_carbon(kafka_df(messages, topic="grid.carbon.regional.raw")))
    alerts = carbon_alerts(parsed).collect()

    assert [(a.alert_type, a.subject) for a in alerts] == [("HIGH_CARBON", "South West England")]
