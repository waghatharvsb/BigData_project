import os

import pandas as pd
import plotly.express as px
import pymysql
import streamlit as st
import streamlit.components.v1 as components
from dotenv import load_dotenv


load_dotenv()

MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "earthquake_db")
MYSQL_USER = os.getenv("MYSQL_USER", "earthquake_user")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "earthquake_pass")
MYSQL_TABLE = os.getenv("MYSQL_TABLE", "earthquakes")


@st.cache_resource
def get_connection():
    return pymysql.connect(
        host=MYSQL_HOST,
        port=int(MYSQL_PORT),
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
    )


@st.cache_data(ttl=15)
def load_data(limit: int = 1000) -> pd.DataFrame:
    query = f"""
        SELECT id, place, magnitude, event_time, updated_time, longitude,
               latitude, depth, alert, tsunami, source
        FROM {MYSQL_TABLE}
        ORDER BY event_time DESC
        LIMIT %s
        """
    return pd.read_sql_query(query, get_connection(), params=(limit,))


st.set_page_config(
    page_title="USGS Earthquake Dashboard",
    page_icon="",
    layout="wide",
)

st.title("USGS Real-Time Earthquake Dashboard")

control_cols = st.columns([1, 4])
with control_cols[0]:
    if st.button("Refresh"):
        st.cache_data.clear()
        st.rerun()

with control_cols[1]:
    auto_refresh = st.toggle("Auto refresh", value=True)

if auto_refresh:
    components.html(
        """
        <script>
        setTimeout(function() {
            window.parent.location.reload();
        }, 15000);
        </script>
        """,
        height=0,
    )

try:
    data = load_data()
except Exception as exc:
    st.error(f"Could not load data from MySQL: {exc}")
    st.stop()

if data.empty:
    st.warning("No earthquake records found yet. Start the producer and Spark streaming job.")
    st.stop()

data["event_time"] = pd.to_datetime(data["event_time"], errors="coerce")
data["alert"] = data["alert"].fillna("none")

for numeric_column in ["magnitude", "longitude", "latitude", "depth", "tsunami"]:
    data[numeric_column] = pd.to_numeric(data[numeric_column], errors="coerce")

data = data.dropna(subset=["magnitude"])

if data.empty:
    st.warning("Earthquake records exist, but no valid numeric magnitude values were found.")
    st.stop()

total_events = len(data)
max_magnitude = data["magnitude"].max()
avg_magnitude = data["magnitude"].mean()
latest_time = data["event_time"].max()

metric_cols = st.columns(4)
metric_cols[0].metric("Total Events", f"{total_events:,}")
metric_cols[1].metric("Max Magnitude", f"{max_magnitude:.1f}")
metric_cols[2].metric("Average Magnitude", f"{avg_magnitude:.2f}")
metric_cols[3].metric("Latest Event", str(latest_time)[:19])

min_mag, max_mag = st.slider(
    "Magnitude range",
    min_value=float(data["magnitude"].min()),
    max_value=float(data["magnitude"].max()),
    value=(float(data["magnitude"].min()), float(data["magnitude"].max())),
    step=0.1,
)

filtered = data[data["magnitude"].between(min_mag, max_mag)]

left, right = st.columns(2)

with left:
    mag_fig = px.histogram(
        filtered,
        x="magnitude",
        nbins=20,
        title="Magnitude Distribution",
        color_discrete_sequence=["#2f80ed"],
    )
    st.plotly_chart(mag_fig, use_container_width=True)

with right:
    alert_counts = filtered["alert"].value_counts().reset_index()
    alert_counts.columns = ["alert", "count"]
    alert_fig = px.bar(
        alert_counts,
        x="alert",
        y="count",
        title="Events by Alert Level",
        color="alert",
    )
    st.plotly_chart(alert_fig, use_container_width=True)

map_data = filtered.dropna(subset=["latitude", "longitude", "magnitude"])

map_fig = px.scatter_mapbox(
    map_data,
    lat="latitude",
    lon="longitude",
    color="magnitude",
    size="magnitude",
    hover_name="place",
    hover_data=["event_time", "depth", "alert"],
    color_continuous_scale="Turbo",
    zoom=1,
    height=520,
    title="Earthquake Map",
)
map_fig.update_layout(mapbox_style="open-street-map", margin={"r": 0, "t": 40, "l": 0, "b": 0})
st.plotly_chart(map_fig, use_container_width=True)

top_places = (
    filtered["place"]
    .fillna("Unknown")
    .value_counts()
    .head(10)
    .reset_index()
)
top_places.columns = ["place", "count"]

places_fig = px.bar(
    top_places,
    x="count",
    y="place",
    orientation="h",
    title="Top Locations",
    color_discrete_sequence=["#27ae60"],
)
places_fig.update_layout(yaxis={"categoryorder": "total ascending"})
st.plotly_chart(places_fig, use_container_width=True)

st.subheader("Recent Earthquakes")
st.dataframe(
    filtered[
        [
            "id",
            "place",
            "magnitude",
            "event_time",
            "depth",
            "alert",
            "tsunami",
            "source",
        ]
    ],
    use_container_width=True,
    hide_index=True,
)
