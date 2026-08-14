"""SkyFlow ops dashboard — answers the 3 interview product questions from gold marts."""

from __future__ import annotations

import os

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="SkyFlow Ops", page_icon="✈", layout="wide")


def _engine():
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "skyflow")
    user = os.getenv("POSTGRES_USER", "skyflow")
    password = os.getenv("POSTGRES_PASSWORD", "skyflow")
    return create_engine(f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db}")


@st.cache_data(ttl=30)
def q(sql: str) -> pd.DataFrame:
    eng = _engine()
    with eng.connect() as conn:
        return pd.read_sql(text(sql), conn)


st.title("SkyFlow — Flight Operations Intelligence")
st.caption("Delay root-cause · route reliability · near-real-time delay bursts")

tabs = st.tabs(
    [
        "On-time performance",
        "Delay causes",
        "Weather vs delay",
        "Live bursts",
        "Data quality",
    ]
)

with tabs[0]:
    st.subheader("Which routes/carriers are chronically late?")
    try:
        route = q(
            """
            SELECT fl_date, origin_airport, dest_airport, carrier_code,
                   flights, delayed_15_flights, cancelled_flights,
                   ROUND(pct_on_time::numeric, 3) AS pct_on_time,
                   ROUND(avg_arr_delay::numeric, 1) AS avg_arr_delay
            FROM gold.agg_route_reliability_daily
            ORDER BY pct_on_time ASC NULLS LAST
            LIMIT 50
            """
        )
        st.dataframe(route, use_container_width=True)
        if not route.empty:
            st.bar_chart(
                route.assign(route=route.origin_airport + "→" + route.dest_airport)
                .set_index("route")["pct_on_time"]
                .head(15)
            )
    except Exception as exc:
        st.warning(f"No route mart yet — run `make spark-batch`. ({exc})")

with tabs[1]:
    st.subheader("Delay cause mix (carrier / weather / NAS / late aircraft)")
    try:
        cause = q(
            """
            SELECT fl_date, carrier_code, delayed_flights,
                   ROUND(avg_carrier_delay::numeric, 1) AS avg_carrier,
                   ROUND(avg_weather_delay::numeric, 1) AS avg_weather,
                   ROUND(avg_nas_delay::numeric, 1) AS avg_nas,
                   ROUND(avg_late_aircraft_delay::numeric, 1) AS avg_late_aircraft
            FROM gold.agg_delay_cause_daily
            ORDER BY delayed_flights DESC
            LIMIT 50
            """
        )
        st.dataframe(cause, use_container_width=True)
        if not cause.empty:
            melt = cause.groupby("carrier_code")[
                ["avg_carrier", "avg_weather", "avg_nas", "avg_late_aircraft"]
            ].mean()
            st.bar_chart(melt)
    except Exception as exc:
        st.warning(f"No delay-cause mart yet. ({exc})")

with tabs[2]:
    st.subheader("Does adverse weather correlate with arrival delay?")
    try:
        wx = q(
            """
            SELECT weather_severity,
                   SUM(flights) AS flights,
                   ROUND(AVG(avg_arr_delay)::numeric, 1) AS avg_arr_delay,
                   SUM(delayed_15_flights) AS delayed_15
            FROM gold.agg_weather_delay_daily
            GROUP BY 1
            ORDER BY 1
            """
        )
        st.dataframe(wx, use_container_width=True)
        if not wx.empty:
            st.bar_chart(wx.set_index("weather_severity")["avg_arr_delay"])
    except Exception as exc:
        st.warning(f"No weather mart yet — run bootstrap + batch. ({exc})")

with tabs[3]:
    st.subheader("Near-real-time delay/cancellation bursts (5-min windows)")
    try:
        burst = q(
            """
            SELECT window_start, window_end, origin, event_type, count, computed_at
            FROM gold.agg_delay_burst_5m
            ORDER BY window_start DESC
            LIMIT 100
            """
        )
        st.dataframe(burst, use_container_width=True)
        latest = q(
            """
            SELECT event_type, COUNT(*) AS flights
            FROM gold.flight_events_latest
            GROUP BY 1 ORDER BY 2 DESC
            """
        )
        st.markdown("#### Latest flight state snapshot")
        st.dataframe(latest, use_container_width=True)
    except Exception as exc:
        st.warning(f"No streaming metrics yet — `make produce` + `make spark-stream`. ({exc})")

with tabs[4]:
    st.subheader("Pipeline quality gates")
    try:
        dq = q(
            """
            SELECT checked_at, run_id, layer, check_name, status,
                   metric_value, threshold, details
            FROM quality.pipeline_checks
            ORDER BY checked_at DESC
            LIMIT 100
            """
        )
        st.dataframe(dq, use_container_width=True)
    except Exception as exc:
        st.warning(f"No DQ rows yet. ({exc})")
