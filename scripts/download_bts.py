#!/usr/bin/env python3
"""Extract + normalize a BTS On-Time zip into SkyFlow-ready CSV.

BTS requires accepting terms in the browser. Workflow:
1. Visit https://www.transtats.bts.gov/DL_SelectFields.aspx?gnoyr_VQ=FGJ&QO_fu146_anzr=b0-gvzr
2. Select fields matching data/schemas/bts_columns.txt
3. Download zip for a month
4. Run: python scripts/download_bts.py --zip ~/Downloads/On_Time_*.zip --normalize
"""

from __future__ import annotations

import argparse
import csv
import zipfile
from pathlib import Path

# Keep in sync with skyflow.spark.utils.bts_normalize
BTS_COLUMN_MAP = {
    "YEAR": "year",
    "MONTH": "month",
    "DAY_OF_MONTH": "day_of_month",
    "FL_DATE": "fl_date",
    "OP_UNIQUE_CARRIER": "op_unique_carrier",
    "OP_CARRIER_FL_NUM": "op_carrier_fl_num",
    "ORIGIN": "origin",
    "DEST": "dest",
    "CRS_DEP_TIME": "crs_dep_time",
    "DEP_TIME": "dep_time",
    "DEP_DELAY": "dep_delay",
    "TAXI_OUT": "taxi_out",
    "TAXI_IN": "taxi_in",
    "CRS_ARR_TIME": "crs_arr_time",
    "ARR_TIME": "arr_time",
    "ARR_DELAY": "arr_delay",
    "CANCELLED": "cancelled",
    "CANCELLATION_CODE": "cancellation_code",
    "DIVERTED": "diverted",
    "CRS_ELAPSED_TIME": "crs_elapsed_time",
    "ACTUAL_ELAPSED_TIME": "actual_elapsed_time",
    "AIR_TIME": "air_time",
    "DISTANCE": "distance",
    "CARRIER_DELAY": "carrier_delay",
    "WEATHER_DELAY": "weather_delay",
    "NAS_DELAY": "nas_delay",
    "SECURITY_DELAY": "security_delay",
    "LATE_AIRCRAFT_DELAY": "late_aircraft_delay",
}


def extract_csv(zip_path: Path, out_dir: Path) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            raise SystemExit(f"No CSV found in {zip_path}")
        name = csv_names[0]
        target = out_dir / Path(name).name
        with zf.open(name) as src, target.open("wb") as dst:
            dst.write(src.read())
    print(f"Extracted {target}")
    return target


def normalize_csv(src: Path, dest: Path) -> Path:
    with src.open(newline="", encoding="utf-8", errors="replace") as fin:
        reader = csv.DictReader(fin)
        if not reader.fieldnames:
            raise SystemExit(f"No header in {src}")
        rename = {}
        for col in reader.fieldnames:
            key = col.strip().strip('"')
            upper = key.upper()
            if upper in BTS_COLUMN_MAP:
                rename[col] = BTS_COLUMN_MAP[upper]
            else:
                rename[col] = key.lower()
        out_fields = list(BTS_COLUMN_MAP.values())
        dest.parent.mkdir(parents=True, exist_ok=True)
        with dest.open("w", newline="", encoding="utf-8") as fout:
            writer = csv.DictWriter(fout, fieldnames=out_fields, extrasaction="ignore")
            writer.writeheader()
            for row in reader:
                mapped = {rename[k]: v for k, v in row.items() if k in rename}
                writer.writerow({c: mapped.get(c, "") for c in out_fields})
    print(f"Normalized -> {dest}")
    return dest


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--zip", type=Path, required=True)
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "data" / "raw" / "bts",
    )
    parser.add_argument(
        "--normalize",
        action="store_true",
        help="Write a SkyFlow-schema CSV alongside the extracted file",
    )
    args = parser.parse_args()
    extracted = extract_csv(args.zip, args.out_dir)
    if args.normalize:
        dest = args.out_dir / f"normalized_{extracted.stem}.csv"
        normalize_csv(extracted, dest)


if __name__ == "__main__":
    main()
