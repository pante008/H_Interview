"""Producer + sample + poison/late event helpers."""

from __future__ import annotations

import random
from pathlib import Path

from skyflow.producers.flight_event_producer import flight_id, load_flights, make_event


ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "sample" / "bts_flights_sample.csv"


def test_sample_has_expected_columns():
    rows = load_flights(SAMPLE)
    assert len(rows) > 100
    assert {"fl_date", "origin", "dest", "op_unique_carrier"} <= set(rows[0])


def test_flight_id_and_event_shape():
    rows = load_flights(SAMPLE)
    rng = random.Random(0)
    event = make_event(rows[0], rng)
    assert isinstance(event, dict)
    assert event["flight_id"] == flight_id(rows[0])
    assert event["event_type"] in {
        "SCHEDULED",
        "DEPARTED",
        "LANDED",
        "DELAYED",
        "CANCELLED",
    }


def test_poison_and_late_events():
    rows = load_flights(SAMPLE)
    rng = random.Random(1)
    poison = make_event(rows[0], rng, force_poison=True)
    late = make_event(rows[0], rng, force_late=True)
    assert poison is not None
    assert isinstance(late, dict)
    assert "T" in late["event_ts"]  # isoformat
