# Modified from the Databricks Apps 'Hello world' Streamlit template. Template license: LICENSE_DATABRICKS_TEMPLATE in this folder.
# To install: create the app from that template, then overwrite app.py, app.yaml and requirements.txt with these files.

# --- diagnostics bootstrap: install crash/exception logging before app code ---
import os as _diag_os
import sys as _diag_sys

_diag_dir = _diag_os.path.dirname(_diag_os.path.abspath(__file__))
if _diag_dir not in _diag_sys.path:
    _diag_sys.path.insert(0, _diag_dir)
import app_diagnostics  # noqa: E402

app_diagnostics.install_diagnostics()
# --- end diagnostics bootstrap ---

import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import requests
import altair as alt
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

st.set_page_config(layout="wide")

METRIC_VIEW = "portfolio.uk_carbon_gold.metrics_carbon_intensity"
FORECAST_URL = "https://api.carbonintensity.org.uk/regional/intensity/{start}/fw48h"
LONDON = ZoneInfo("Europe/London")
DURATIONS = [1, 2, 3]  # hours

cfg = Config()  # reads DATABRICKS_HOST, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET
warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID")


# ---------- Data access ----------

@st.cache_data(ttl=3600)
def load_cells() -> pd.DataFrame:
    """Average week of every region: 14 regions x 7 days x 24 hours, from the metric view."""
    query = f"""
        SELECT region, day_of_week, day_name, hour_uk,
               MEASURE(half_hours)      AS half_hours,
               MEASURE(total_intensity) AS total_intensity
        FROM {METRIC_VIEW}
        GROUP BY ALL
    """
    with sql.connect(
        server_hostname=cfg.host,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        credentials_provider=lambda: cfg.authenticate,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            columns = [c[0] for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=columns)


@st.cache_data(ttl=900)
def fetch_forecast(start: str) -> list:
    """48-hour regional forecast from the Carbon Intensity API (outside the lakehouse)."""
    resp = requests.get(FORECAST_URL.format(start=start),
                        headers={"Accept": "application/json"}, timeout=15)
    resp.raise_for_status()
    return resp.json()["data"]


# ---------- Calculations ----------

def week_windows(week: pd.DataFrame, n: int) -> pd.DataFrame:
    """Weighted average of every n-hour window in the average week; the week is a ring."""
    week = week.sort_values(["day_of_week", "hour_uk"]).reset_index(drop=True)
    ring = pd.concat([week, week.iloc[: n - 1]], ignore_index=True)  # Sunday night joins Monday morning
    total = ring["total_intensity"].astype(float).rolling(n).sum()
    halves = ring["half_hours"].astype(float).rolling(n).sum()
    avg = (total / halves).iloc[n - 1 : n - 1 + len(week)].reset_index(drop=True)
    return week.assign(window_avg=avg)


def per_day(windows: pd.DataFrame, greenest: bool) -> pd.DataFrame:
    """Best (or worst) window starting on each day."""
    grouped = windows.groupby("day_of_week")["window_avg"]
    idx = grouped.idxmin() if greenest else grouped.idxmax()
    return windows.loc[idx].set_index("day_of_week")


def window_label(start_hour: int, n: int) -> str:
    end = start_hour + n
    if end < 24:
        return f"{start_hour:02d}:00 to {end:02d}:00"
    return f"{start_hour:02d}:00 to {end - 24:02d}:00 (next day)"


# ---------- Page ----------

st.header("When is the greenest time to use electricity?")
st.caption("Based on the average carbon intensity of the regional grid (gCO2/kWh), London time.")

cells = load_cells()
regions = sorted(cells["region"].unique())
days = (cells[["day_of_week", "day_name"]].drop_duplicates()
        .sort_values("day_of_week").set_index("day_of_week")["day_name"])
today = datetime.now(LONDON).isoweekday()  # ISO: Monday 1 ... Sunday 7

c1, c2, c3 = st.columns(3)
region = c1.selectbox("Region", regions, index=regions.index("London") if "London" in regions else 0)
hours = c2.selectbox("Duration", DURATIONS, index=1, format_func=lambda h: f"{h} hour{'s' if h > 1 else ''}")
day = c3.selectbox("Day", list(days.index), index=today - 1, format_func=lambda d: days[d])

windows = week_windows(cells[cells["region"] == region], hours)
best = per_day(windows, greenest=True)
worst = per_day(windows, greenest=False)

left, right = st.columns(2)

with left:
    st.subheader(f"{days[day]}, {hours}-hour window")
    b = best.loc[day]
    w = worst.loc[day]
    st.metric("Greenest window", window_label(int(b["hour_uk"]), hours))
    st.caption(f"{b['window_avg']:.0f} gCO2/kWh on average")
    st.metric("Least green window", window_label(int(w["hour_uk"]), hours))
    st.caption(f"{w['window_avg']:.0f} gCO2/kWh on average")

with right:
    st.subheader("Greenest window for each day")
    table = pd.DataFrame({
        "Day": [days[d] for d in best.index],
        "Greenest window": [window_label(int(h), hours) for h in best["hour_uk"]],
        "gCO2/kWh": best["window_avg"].round(0).astype(int).values,
    }, index=best.index)
    styled = table.style.apply(
        lambda row: ["font-weight: bold; background-color: rgba(46, 160, 67, 0.25)"] * len(row)
        if row.name == day else [""] * len(row), axis=1)
    st.dataframe(styled, hide_index=True, use_container_width=True)
    st.caption("Historical windows start on the hour.")

st.divider()
st.subheader("Next 48 hours (forecast)")

now_utc = datetime.now(timezone.utc)
start = now_utc.replace(minute=0 if now_utc.minute < 30 else 30, second=0, microsecond=0)

try:
    periods = fetch_forecast(start.strftime("%Y-%m-%dT%H:%MZ"))
except Exception:
    periods = None
    st.warning("Forecast service not reachable right now. The historical answer above is still valid.")

if periods is not None:
    rows = []
    for p in periods:
        r = next((x for x in p.get("regions", []) if x.get("shortname") == region), None)
        if r is not None:
            rows.append({"start_utc": pd.to_datetime(p["from"], utc=True),
                         "intensity": r["intensity"]["forecast"]})
    fc = pd.DataFrame(rows)
    k = hours * 2  # half hours in the window
    if not fc.empty:
        fc = fc[fc["start_utc"] >= now_utc].reset_index(drop=True)  # only windows from now on

    if fc.empty or len(fc) < k:
        st.info("Forecast not available for this region")
    else:
        rolling = fc["intensity"].astype(float).rolling(k).mean()
        i = int(rolling.idxmin())
        w_start = fc.loc[i - k + 1, "start_utc"].tz_convert(LONDON)
        w_end = (fc.loc[i, "start_utc"] + timedelta(minutes=30)).tz_convert(LONDON)
        end_txt = w_end.strftime("%H:%M") + (" (next day)" if w_end.date() > w_start.date() else "")

        fl, fr = st.columns([1, 2])
        with fl:
            st.caption("Greenest window in the next 48 hours")
            st.markdown(f"**{w_start.strftime('%a %d %b')}**")
            st.markdown(f"## {w_start.strftime('%H:%M')} to {end_txt}")
            st.caption(f"{rolling[i]:.0f} gCO2/kWh on average. "
                       "Forecast windows start on the hour or half hour.")
        with fr:
            chart_df = fc.assign(time_london=fc["start_utc"].dt.tz_convert(LONDON).dt.tz_localize(None))
            band_df = pd.DataFrame({"start": [w_start.tz_localize(None)],
                                    "end": [w_end.tz_localize(None)]})
            band = alt.Chart(band_df).mark_rect(opacity=0.25, color="#2ea043").encode(
                x="start:T", x2="end:T")
            line = alt.Chart(chart_df).mark_line().encode(
                x=alt.X("time_london:T", title=None,
                        axis=alt.Axis(format="%a %H:%M", labelAngle=0)),
                y=alt.Y("intensity:Q", title="gCO2/kWh"),
                tooltip=[alt.Tooltip("time_london:T", title="London time", format="%a %d %b %H:%M"),
                         alt.Tooltip("intensity:Q", title="gCO2/kWh")])
            st.altair_chart((band + line).properties(height=220), use_container_width=True)

st.divider()
st.caption("Data: Carbon Intensity API, National Energy System Operator (NESO), CC BY 4.0.")