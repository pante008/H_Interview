"""Kafka producer: replay / simulate near-real-time flight lifecycle events.

Intentionally injects a small % of poison + late events so DLQ / late quarantine
paths are demonstrable in interviews.
"""

from __future__ import annotations

import csv
import json
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping

EVENT_TYPES = ["SCHEDULED", "DEPARTED", "LANDED", "DELAYED", "CANCELLED"]


def _delivery(err, msg) -> None:
    if err is not None:
        print(f"Delivery failed: {err}", file=sys.stderr)


def _is_missing(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and value != value:  # NaN
        return True
    if isinstance(value, str) and value.strip() == "":
        return True
    return False


def load_flights(sample_path: Path) -> list[dict[str, str]]:
    with sample_path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    required = {
        "fl_date",
        "op_unique_carrier",
        "op_carrier_fl_num",
        "origin",
        "dest",
        "dep_delay",
        "arr_delay",
        "cancelled",
        "cancellation_code",
    }
    if not rows:
        raise SystemExit(f"Sample empty: {sample_path}")
    missing = required - set(rows[0].keys())
    if missing:
        raise SystemExit(f"Sample missing columns: {sorted(missing)}")
    return rows


def flight_id(row: Mapping[str, Any]) -> str:
    return (
        f"{row['fl_date']}|{row['op_unique_carrier']}|"
        f"{int(float(row['op_carrier_fl_num']))}|{row['origin']}|{row['dest']}"
    )


def make_event(
    row: Mapping[str, Any],
    rng: random.Random,
    *,
    force_late: bool = False,
    force_poison: bool = False,
) -> dict | str:
    now = datetime.now(timezone.utc)
    if force_poison:
        # Unparseable / contract-breaking payloads for DLQ demos
        kind = rng.choice(["bad_json", "null_key", "bad_type"])
        if kind == "bad_json":
            return "{not-json"
        if kind == "null_key":
            return {
                "event_id": str(uuid.uuid4()),
                "event_ts": now.isoformat(),
                "event_type": "DEPARTED",
                "flight_id": None,
                "fl_date": str(row["fl_date"]),
                "op_unique_carrier": str(row["op_unique_carrier"]),
                "op_carrier_fl_num": int(float(row["op_carrier_fl_num"])),
                "origin": str(row["origin"]),
                "dest": str(row["dest"]),
                "dep_delay_minutes": 0.0,
                "arr_delay_minutes": 0.0,
                "cancellation_code": None,
                "ingest_ts": now.isoformat(),
            }
        return {
            "event_id": str(uuid.uuid4()),
            "event_ts": now.isoformat(),
            "event_type": "NOT_A_REAL_TYPE",
            "flight_id": flight_id(row),
            "fl_date": str(row["fl_date"]),
            "op_unique_carrier": str(row["op_unique_carrier"]),
            "op_carrier_fl_num": int(float(row["op_carrier_fl_num"])),
            "origin": str(row["origin"]),
            "dest": str(row["dest"]),
            "dep_delay_minutes": 0.0,
            "arr_delay_minutes": 0.0,
            "cancellation_code": None,
            "ingest_ts": now.isoformat(),
        }

    cancelled_raw = row.get("cancelled")
    cancelled = (not _is_missing(cancelled_raw)) and float(cancelled_raw) >= 1
    if cancelled:
        event_type = "CANCELLED"
    else:
        event_type = rng.choices(
            ["SCHEDULED", "DEPARTED", "LANDED", "DELAYED"],
            weights=[0.15, 0.35, 0.35, 0.15],
            k=1,
        )[0]

    event_ts = now - timedelta(minutes=rng.randint(20, 90)) if force_late else now

    dep = row.get("dep_delay")
    arr = row.get("arr_delay")
    cancel_code = row.get("cancellation_code")

    return {
        "event_id": str(uuid.uuid4()),
        "event_ts": event_ts.isoformat(),
        "event_type": event_type,
        "flight_id": flight_id(row),
        "fl_date": str(row["fl_date"]),
        "op_unique_carrier": str(row["op_unique_carrier"]),
        "op_carrier_fl_num": int(float(row["op_carrier_fl_num"])),
        "origin": str(row["origin"]),
        "dest": str(row["dest"]),
        "dep_delay_minutes": None if _is_missing(dep) else float(dep),
        "arr_delay_minutes": None if _is_missing(arr) else float(arr),
        "cancellation_code": None if _is_missing(cancel_code) else str(cancel_code),
        "ingest_ts": now.isoformat(),
    }


def main() -> None:
    from confluent_kafka import Producer

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    topic = os.getenv("KAFKA_TOPIC_FLIGHT_EVENTS", "flight.events")
    sample_path = Path(
        os.getenv(
            "SAMPLE_PATH",
            str(Path(__file__).resolve().parents[3] / "data" / "sample" / "bts_flights_sample.csv"),
        )
    )
    rate = float(os.getenv("PRODUCER_EVENTS_PER_SEC", "5"))
    seed = int(os.getenv("PRODUCER_SEED", "42"))
    poison_pct = float(os.getenv("PRODUCER_POISON_PCT", "0.02"))
    late_pct = float(os.getenv("PRODUCER_LATE_PCT", "0.05"))

    if not sample_path.exists():
        raise SystemExit(
            f"Sample not found: {sample_path}. Run: python scripts/generate_sample_bts.py"
        )

    rows = load_flights(sample_path)
    rng = random.Random(seed)
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "linger.ms": 50,
            "acks": "all",
        }
    )

    running = True

    def _stop(*_args) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    print(
        f"Producing to {topic} @ {bootstrap} (~{rate}/s; "
        f"poison={poison_pct:.0%} late={late_pct:.0%})"
    )
    sleep_s = 1.0 / max(rate, 0.1)
    idx = 0
    n = len(rows)

    while running:
        row = rows[idx % n]
        roll = rng.random()
        force_poison = roll < poison_pct
        force_late = (not force_poison) and roll < poison_pct + late_pct
        event = make_event(row, rng, force_late=force_late, force_poison=force_poison)

        if isinstance(event, str):
            key = f"poison-{idx}"
            value = event.encode("utf-8")
        else:
            key = event.get("flight_id") or f"poison-{idx}"
            value = json.dumps(event).encode("utf-8")

        producer.produce(
            topic=topic,
            key=str(key).encode("utf-8"),
            value=value,
            callback=_delivery,
        )
        producer.poll(0)
        idx += 1
        if idx % 50 == 0:
            producer.flush(1)
            tag = "poison" if force_poison else ("late" if force_late else "ok")
            print(f"sent={idx} tag={tag} key={key}")
        time.sleep(sleep_s)

    producer.flush()
    print("Producer stopped.")


if __name__ == "__main__":
    main()
