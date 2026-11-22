"""Air Ledger demo, Phase 1: one sensor, one chart, the real pipeline behind it"""

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st

from airledger.config import Settings
from airledger.warehouse import ReadingRepo, build_warehouse

WARSAW = ZoneInfo("Europe/Warsaw")
WINDOW_HOURS = 72
CACHE_TTL_S = 600  # one warehouse query sensor per 10 minutes however many visitors

settings = Settings()


@st.cache_resource
def repo() -> ReadingRepo:
    return build_warehouse(settings)


@st.cache_data(ttl=CACHE_TTL_S, show_spinner=False)
def load_readings(sensor_id: int) -> pd.DataFrame:
    since = datetime.now(UTC) - timedelta(hours=WINDOW_HOURS)
    rows = repo().latest_readings(sensor_id, since)
    frame = pd.DataFrame(
        {
            "hour": [r.measured_at_utc.astimezone(WARSAW).replace(tzinfo=None) for r in rows],
            "value": [r.value for r in rows],
            "last_fetched_at": [r.last_fetched_at for r in rows],
        }
    )
    return frame


st.set_page_config(page_title="Air Ledger", page_icon=None, layout="centered")
st.title("Air Ledger")
st.caption("Kraków air quality, hour by hour. Phase 1: a walking skeleton.")

if settings.demo_sensor_id is None:
    st.error("AIRLEDGER_DEMO_SENSOR_ID not set")
    st.stop()

readings = load_readings(settings.demo_sensor_id)

if readings.empty:
    st.warning("No readings in the last 72 hours. The pipeline may not have run yet")
    st.stop()

newest_hour = readings["hour"].max()
last_fetch = readings["last_fetched_at"].max().astimezone(WARSAW)
measured = readings.dropna(subset=["value"])

left, right = st.columns(2)
left.metric("Newest hour (Warsaw time)", f"{newest_hour:%d %b %H:%M}")
right.metric("Latest value", "n/a" if measured.empty else f"{measured['value'].iloc[-1]:.1f} µg/m³")

st.line_chart(readings, x="hour", y="value", y_label="µg/m³", x_label="hour (Warsaw time)")

missing = int(readings["value"].isna().sum())
st.caption(
    f"Sensor {settings.demo_sensor_id} · {len(readings)} hours shown, {missing} without a value · "
    f"last fetched {last_fetch:%d %b %H:%M} · "
    f"Source: GIOŚ, Państwowy Monitoring Środowiska. Units µg/m³ for every pollutant, CO included. Values are not verified and may change."
)
