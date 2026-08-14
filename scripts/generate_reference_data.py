#!/usr/bin/env python3
"""Generate airport dim + synthetic hourly weather aligned to sample airports."""

from __future__ import annotations

import argparse
import csv
import math
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

AIRPORTS = [
    # iata, name, city, state, lat, lon, tz
    ("ATL", "Hartsfield-Jackson Atlanta International", "Atlanta", "GA", 33.6407, -84.4277, "America/New_York"),
    ("ORD", "Chicago O'Hare International", "Chicago", "IL", 41.9742, -87.9073, "America/Chicago"),
    ("DFW", "Dallas/Fort Worth International", "Dallas", "TX", 32.8998, -97.0403, "America/Chicago"),
    ("DEN", "Denver International", "Denver", "CO", 39.8561, -104.6737, "America/Denver"),
    ("LAX", "Los Angeles International", "Los Angeles", "CA", 33.9416, -118.4085, "America/Los_Angeles"),
    ("JFK", "John F Kennedy International", "New York", "NY", 40.6413, -73.7781, "America/New_York"),
    ("SFO", "San Francisco International", "San Francisco", "CA", 37.6213, -122.3790, "America/Los_Angeles"),
    ("SEA", "Seattle-Tacoma International", "Seattle", "WA", 47.4502, -122.3088, "America/Los_Angeles"),
    ("LAS", "Harry Reid International", "Las Vegas", "NV", 36.0840, -115.1537, "America/Los_Angeles"),
    ("MIA", "Miami International", "Miami", "FL", 25.7959, -80.2870, "America/New_York"),
    ("BOS", "Boston Logan International", "Boston", "MA", 42.3656, -71.0096, "America/New_York"),
    ("PHX", "Phoenix Sky Harbor International", "Phoenix", "AZ", 33.4373, -112.0078, "America/Phoenix"),
]

CARRIERS = [
    # code, name, alliance (mutable over time for SCD2 demo)
    ("AA", "American Airlines", "oneworld"),
    ("DL", "Delta Air Lines", "SkyTeam"),
    ("UA", "United Airlines", "Star Alliance"),
    ("WN", "Southwest Airlines", None),
    ("B6", "JetBlue Airways", None),
    ("AS", "Alaska Airlines", "oneworld"),
    ("NK", "Spirit Airlines", None),
]


def write_airports(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = ["airport_iata", "airport_name", "city", "state", "latitude", "longitude", "timezone"]
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for iata, name, city, state, lat, lon, tz in AIRPORTS:
            w.writerow(
                {
                    "airport_iata": iata,
                    "airport_name": name,
                    "city": city,
                    "state": state,
                    "latitude": lat,
                    "longitude": lon,
                    "timezone": tz,
                }
            )


def write_carriers_scd2(path: Path) -> None:
    """Two versions for AS to demonstrate SCD Type 2 (alliance change)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "carrier_code",
        "carrier_name",
        "alliance",
        "valid_from",
        "valid_to",
        "is_current",
    ]
    rows = []
    for code, name, alliance in CARRIERS:
        if code == "AS":
            rows.append(
                {
                    "carrier_code": code,
                    "carrier_name": name,
                    "alliance": None,
                    "valid_from": "2018-01-01",
                    "valid_to": "2020-12-31",
                    "is_current": 0,
                }
            )
            rows.append(
                {
                    "carrier_code": code,
                    "carrier_name": name,
                    "alliance": "oneworld",
                    "valid_from": "2021-01-01",
                    "valid_to": "9999-12-31",
                    "is_current": 1,
                }
            )
        else:
            rows.append(
                {
                    "carrier_code": code,
                    "carrier_name": name,
                    "alliance": alliance,
                    "valid_from": "2015-01-01",
                    "valid_to": "9999-12-31",
                    "is_current": 1,
                }
            )
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def write_weather(path: Path, start: date, days: int, seed: int) -> None:
    rng = random.Random(seed)
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "airport_iata",
        "obs_ts",
        "temp_c",
        "wind_kts",
        "visibility_miles",
        "precip_mm",
        "weather_severity",
    ]
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for day_offset in range(days):
            d = start + timedelta(days=day_offset)
            for iata, *_rest, lat, lon, _tz in AIRPORTS:
                for hour in range(24):
                    # crude seasonal/lat model + noise
                    base = 18 - abs(lat - 30) * 0.25 + 8 * math.sin((day_offset / 30) * math.pi)
                    temp = round(base + rng.gauss(0, 3) - (2 if hour < 6 else 0), 1)
                    wind = max(0.0, round(rng.gauss(8, 5), 1))
                    vis = round(max(0.2, min(10.0, rng.gauss(9, 1.5))), 1)
                    precip = round(max(0.0, rng.gauss(0.2, 1.2)), 2)
                    if precip > 2.5 or vis < 2:
                        bucket = "SEVERE"
                    elif precip > 0.5 or wind > 20:
                        bucket = "ADVERSE"
                    else:
                        bucket = "FAIR"
                    obs = datetime(d.year, d.month, d.day, hour, tzinfo=timezone.utc)
                    w.writerow(
                        {
                            "airport_iata": iata,
                            "obs_ts": obs.isoformat().replace("+00:00", "Z"),
                            "temp_c": temp,
                            "wind_kts": wind,
                            "visibility_miles": vis,
                            "precip_mm": precip,
                            "weather_severity": bucket,
                        }
                    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--days", type=int, default=31)
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "data" / "sample",
    )
    args = parser.parse_args()
    write_airports(args.out_dir / "dim_airport.csv")
    write_carriers_scd2(args.out_dir / "dim_carrier_scd2.csv")
    write_weather(args.out_dir / "weather_hourly.csv", date(2024, 1, 1), args.days, args.seed)
    print(f"Wrote dims + weather under {args.out_dir}")


if __name__ == "__main__":
    main()
