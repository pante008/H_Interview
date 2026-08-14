"""Normalize official BTS On-Time CSV headers (UPPERCASE) to SkyFlow schema."""

from __future__ import annotations

# Official Transtats names -> SkyFlow lowercase columns
BTS_COLUMN_MAP: dict[str, str] = {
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

SKYFLOW_COLUMNS = list(BTS_COLUMN_MAP.values())
