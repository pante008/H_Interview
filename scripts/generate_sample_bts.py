#!/usr/bin/env python3
"""Generate a BTS-shaped sample flight CSV for offline pipeline development."""

from __future__ import annotations

import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

CARRIERS = ["AA", "DL", "UA", "WN", "B6", "AS", "NK"]
AIRPORTS = ["ATL", "ORD", "DFW", "DEN", "LAX", "JFK", "SFO", "SEA", "LAS", "MIA", "BOS", "PHX"]

FIELDNAMES = [
    "year",
    "month",
    "day_of_month",
    "fl_date",
    "op_unique_carrier",
    "op_carrier_fl_num",
    "origin",
    "dest",
    "crs_dep_time",
    "dep_time",
    "dep_delay",
    "taxi_out",
    "taxi_in",
    "crs_arr_time",
    "arr_time",
    "arr_delay",
    "cancelled",
    "cancellation_code",
    "diverted",
    "crs_elapsed_time",
    "actual_elapsed_time",
    "air_time",
    "distance",
    "carrier_delay",
    "weather_delay",
    "nas_delay",
    "security_delay",
    "late_aircraft_delay",
]


def hhmm(hour: int, minute: int) -> int:
    return hour * 100 + minute


def build_rows(n: int, seed: int, start: date) -> list[dict]:
    rng = random.Random(seed)
    rows: list[dict] = []
    for i in range(n):
        fl_date = start + timedelta(days=rng.randint(0, 30))
        origin, dest = rng.sample(AIRPORTS, 2)
        carrier = rng.choice(CARRIERS)
        cancelled = 1.0 if rng.random() < 0.03 else 0.0
        diverted = 0.0 if cancelled else (1.0 if rng.random() < 0.005 else 0.0)
        dep_delay = None if cancelled else round(rng.gauss(5, 25), 1)
        arr_delay = None if cancelled else round((dep_delay or 0) + rng.gauss(0, 10), 1)
        late = (arr_delay or 0) > 15 and cancelled == 0

        if late:
            causes = {
                "carrier_delay": max(0.0, round(rng.random() * max(arr_delay, 0), 1)),
                "weather_delay": 0.0,
                "nas_delay": 0.0,
                "security_delay": 0.0,
                "late_aircraft_delay": 0.0,
            }
            remain = max(arr_delay, 0) - causes["carrier_delay"]
            causes["weather_delay"] = max(0.0, round(rng.random() * remain, 1))
            remain -= causes["weather_delay"]
            causes["nas_delay"] = max(0.0, round(rng.random() * remain, 1))
            remain -= causes["nas_delay"]
            causes["late_aircraft_delay"] = max(0.0, round(remain, 1))
        else:
            causes = {
                "carrier_delay": 0.0,
                "weather_delay": 0.0,
                "nas_delay": 0.0,
                "security_delay": 0.0,
                "late_aircraft_delay": 0.0,
            }

        crs_dep_h = rng.randint(5, 22)
        crs_dep_m = rng.choice([0, 15, 30, 45])
        crs_elapsed = rng.randint(60, 360)
        dep_time = None
        arr_time = None
        if cancelled == 0:
            dep_minutes = crs_dep_h * 60 + crs_dep_m + int(dep_delay or 0)
            dep_time = hhmm((dep_minutes // 60) % 24, dep_minutes % 60)
            arr_minutes = dep_minutes + crs_elapsed + int((arr_delay or 0) - (dep_delay or 0))
            arr_time = hhmm((arr_minutes // 60) % 24, arr_minutes % 60)

        rows.append(
            {
                "year": fl_date.year,
                "month": fl_date.month,
                "day_of_month": fl_date.day,
                "fl_date": fl_date.isoformat(),
                "op_unique_carrier": carrier,
                "op_carrier_fl_num": 1000 + (i % 8000),
                "origin": origin,
                "dest": dest,
                "crs_dep_time": hhmm(crs_dep_h, crs_dep_m),
                "dep_time": dep_time,
                "dep_delay": dep_delay,
                "taxi_out": None if cancelled else round(rng.uniform(8, 30), 1),
                "taxi_in": None if cancelled else round(rng.uniform(4, 18), 1),
                "crs_arr_time": hhmm((crs_dep_h + crs_elapsed // 60) % 24, crs_dep_m),
                "arr_time": arr_time,
                "arr_delay": arr_delay,
                "cancelled": cancelled,
                "cancellation_code": rng.choice(["A", "B", "C"]) if cancelled else None,
                "diverted": diverted,
                "crs_elapsed_time": float(crs_elapsed),
                "actual_elapsed_time": None
                if cancelled
                else float(crs_elapsed + rng.randint(-15, 40)),
                "air_time": None if cancelled else float(crs_elapsed - rng.randint(15, 40)),
                "distance": float(rng.randint(200, 2700)),
                **causes,
            }
        )
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "data" / "sample" / "bts_flights_sample.csv",
    )
    args = parser.parse_args()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    rows = build_rows(args.rows, args.seed, date(2024, 1, 1))
    with args.out.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows):,} rows -> {args.out}")


if __name__ == "__main__":
    main()
