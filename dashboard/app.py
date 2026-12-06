import json
import threading
import time
from datetime import timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from kafka import KafkaConsumer

ANALYTICS_TOPIC = "sensor-analytics"
ALERTS_TOPIC = "sensor-alerts"

TEXT_PRIMARY = "#191919"
TEXT_SECONDARY = "#666666"
GRID = "#e6e6e6"
SERIES = ["#257de0", "#f47230", "#00b894"]
SEQUENTIAL = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
AQI_ORDER = ["GOOD", "MODERATE", "UNHEALTHY_FOR_SENSITIVE_GROUPS", "UNHEALTHY", "VERY_UNHEALTHY", "HAZARDOUS"]
AQI_COLORS = dict(zip(AQI_ORDER, ["#84b9f3", "#519ced", "#257de0", "#1b64be", "#0f4a96", "#0e3d7e"]))
ALERT_COLORS = {"HIGH_POLLUTION_SUSTAINED": SERIES[1], "SENSOR_OFFLINE": SERIES[0], "RECOVERED": SERIES[2]}
ALERT_ICONS = {"HIGH_POLLUTION_SUSTAINED": "🔥", "SENSOR_OFFLINE": "⛔", "RECOVERED": "✅"}

st.set_page_config(page_title="RNMP HW1 - Air quality stream", layout="wide")


class TopicCollector:
    def __init__(self, bootstrap):
        self.bootstrap = bootstrap
        self.lock = threading.Lock()
        self.rows = {ANALYTICS_TOPIC: [], ALERTS_TOPIC: []}
        self.error = None
        self.last_message = None
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self):
        while True:
            try:
                consumer = KafkaConsumer(
                    ANALYTICS_TOPIC, ALERTS_TOPIC,
                    bootstrap_servers=self.bootstrap,
                    auto_offset_reset="earliest",
                    enable_auto_commit=False,
                    group_id=None,
                )
                self.error = None
                for msg in consumer:
                    try:
                        rec = json.loads(msg.value)
                    except (ValueError, TypeError):
                        continue
                    with self.lock:
                        self.rows[msg.topic].append(rec)
                        self.last_message = time.time()
            except Exception as e:
                self.error = str(e)
                time.sleep(3)

    def snapshot(self):
        with self.lock:
            return list(self.rows[ANALYTICS_TOPIC]), list(self.rows[ALERTS_TOPIC])


@st.cache_resource
def get_collector(bootstrap):
    return TopicCollector(bootstrap)


def style(fig, height=360):
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=8, t=36, b=8),
        plot_bgcolor="white",
        paper_bgcolor="white",
        font=dict(color=TEXT_PRIMARY, size=13),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, title_text=""),
        hovermode="x unified",
    )
    fig.update_xaxes(showgrid=False, linecolor=GRID, tickfont=dict(color=TEXT_SECONDARY))
    fig.update_yaxes(gridcolor=GRID, zeroline=False, tickfont=dict(color=TEXT_SECONDARY))
    return fig


def to_frames(analytics_rows, alert_rows, run_filter):
    a = pd.DataFrame(analytics_rows)
    b = pd.DataFrame(alert_rows)
    if not a.empty:
        if run_filter != "all" and "run_id" in a:
            a = a[a["run_id"] == run_filter]
        a["window_start_dt"] = pd.to_datetime(a["window_start"], unit="ms", utc=True)
        a["window_end_dt"] = pd.to_datetime(a["window_end"], unit="ms", utc=True)
    if not b.empty:
        if run_filter != "all" and "run_id" in b:
            b = b[b["run_id"] == run_filter]
        b["event_time"] = pd.to_datetime(b["ts"], unit="ms", utc=True)
    return a, b


with st.sidebar:
    st.header("Source")
    bootstrap = st.text_input("Kafka bootstrap", "localhost:9092")
    refresh = st.slider("Refresh every (s)", 2, 30, 5)
    st.caption(f"Topics: `{ANALYTICS_TOPIC}`, `{ALERTS_TOPIC}`")

collector = get_collector(bootstrap)
st.title("Air quality stream: Sensor.Community PMS5003")


@st.fragment(run_every=timedelta(seconds=refresh))
def render():
    analytics_rows, alert_rows = collector.snapshot()
    if collector.error:
        st.error(f"Kafka: {collector.error}")

    runs = sorted({r.get("run_id") for r in analytics_rows + alert_rows if r.get("run_id")})
    run_filter = st.radio("Run", ["all"] + runs, index=1 if runs else 0, key="run_filter", horizontal=True)
    a, b = to_frames(analytics_rows, alert_rows, run_filter)

    if a.empty and b.empty:
        st.info("Waiting for data on the output topics. Start the Flink job and the producer.")
        return

    sensors = a["sensor_id"].nunique() if not a.empty else 0
    event_end = a["window_end_dt"].max() if not a.empty else None
    alert_counts = b["alert_type"].value_counts() if not b.empty else pd.Series(dtype=int)
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Sensors", f"{sensors:,}")
    c2.metric("10-min windows", f"{len(a):,}")
    c3.metric("🔥 High pollution", f"{int(alert_counts.get('HIGH_POLLUTION_SUSTAINED', 0)):,}")
    c4.metric("⛔ Offline", f"{int(alert_counts.get('SENSOR_OFFLINE', 0)):,}")
    c5.metric("✅ Recovered", f"{int(alert_counts.get('RECOVERED', 0)):,}")
    if event_end is not None:
        st.caption(f"Event time reached: {event_end:%Y-%m-%d %H:%M} UTC")

    if not a.empty:
        latest = a.sort_values("window_start").groupby("sensor_id").tail(1)
        left, right = st.columns([3, 2])
        with left:
            geo = latest.dropna(subset=["lat", "lon"])
            if not geo.empty:
                fig = px.scatter_map(
                    geo, lat="lat", lon="lon", color="avg_pm25",
                    color_continuous_scale=SEQUENTIAL, range_color=(0, max(55.0, geo["avg_pm25"].quantile(0.98))),
                    hover_name="sensor_id",
                    hover_data={"avg_pm25": ":.1f", "max_pm25": ":.1f", "aqi_category": True,
                                "window_start_dt": "|%Y-%m-%d %H:%M", "lat": False, "lon": False},
                    zoom=2.5, center={"lat": 48.5, "lon": 12.0}, map_style="carto-positron",
                    labels={"avg_pm25": "Avg PM2.5", "window_start_dt": "Window"},
                )
                fig.update_traces(marker=dict(size=10))
                fig.update_layout(height=430, margin=dict(l=0, r=0, t=36, b=0),
                                  title=dict(text="Latest 10-min average PM2.5 per sensor (µg/m³)", font=dict(size=15)),
                                  coloraxis_colorbar=dict(title="", thickness=10))
                st.plotly_chart(fig, use_container_width=True)
        with right:
            hourly = a.assign(hour=a["window_start_dt"].dt.floor("h"))
            dist = hourly.groupby(["hour", "aqi_category"]).size().reset_index(name="windows")
            fig = px.bar(dist, x="hour", y="windows", color="aqi_category",
                         category_orders={"aqi_category": AQI_ORDER}, color_discrete_map=AQI_COLORS,
                         labels={"hour": "", "windows": "Windows", "aqi_category": "AQI"})
            fig.update_traces(marker_line_color="white", marker_line_width=1)
            fig.update_layout(title=dict(text="Windows per hour by AQI category (avg PM2.5)", font=dict(size=15)),
                              bargap=0.15)
            st.plotly_chart(style(fig, 430), use_container_width=True)

        st.subheader("Sensor detail")
        busiest = a.groupby("sensor_id")["max_pm25"].max().sort_values(ascending=False)
        sensor = st.selectbox("Sensor (sorted by highest PM2.5 peak)", busiest.index.tolist(), key="sensor_pick")
        s = a[a["sensor_id"] == sensor].sort_values("window_start").drop_duplicates("window_start", keep="last")
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=s["window_start_dt"], y=s["max_pm25"], line=dict(width=0),
                                 showlegend=False, hoverinfo="skip"))
        fig.add_trace(go.Scatter(x=s["window_start_dt"], y=s["min_pm25"], fill="tonexty",
                                 fillcolor="rgba(37,125,224,0.15)", line=dict(width=0),
                                 name="Min-max range", hoverinfo="skip"))
        fig.add_trace(go.Scatter(x=s["window_start_dt"], y=s["avg_pm25"], mode="lines",
                                 line=dict(color=SERIES[0], width=2), name="Avg PM2.5",
                                 customdata=s[["min_pm25", "max_pm25", "count", "aqi_category"]],
                                 hovertemplate="avg %{y:.1f} · min %{customdata[0]:.1f} · max %{customdata[1]:.1f}"
                                               "<br>n=%{customdata[2]} · %{customdata[3]}<extra></extra>"))
        fig.add_hline(y=35, line=dict(color=TEXT_SECONDARY, width=1, dash="dot"),
                      annotation_text="35 µg/m³ alert threshold", annotation_font_color=TEXT_SECONDARY)
        if not b.empty:
            sb = b[(b["sensor_id"] == sensor) & (b["alert_type"] == "HIGH_POLLUTION_SUSTAINED")].drop_duplicates("ts")
            if not sb.empty:
                y = s.set_index("window_start_dt")["avg_pm25"].reindex(sb["event_time"].dt.floor("10min")).fillna(35).values
                fig.add_trace(go.Scatter(x=sb["event_time"], y=y, mode="markers", name="🔥 High pollution alert",
                                         marker=dict(symbol="triangle-up", size=11, color=SERIES[1],
                                                     line=dict(color="white", width=2))))
        fig.update_layout(title=dict(text=f"Sensor {sensor}: PM2.5 per 10-min window (µg/m³)", font=dict(size=15)))
        st.plotly_chart(style(fig, 380), use_container_width=True)

    if not b.empty:
        st.subheader("Alerts")
        left, right = st.columns([2, 3])
        with left:
            per_hour = (b.assign(hour=b["event_time"].dt.floor("h"))
                        .groupby(["hour", "alert_type"]).size().reset_index(name="alerts"))
            fig = px.bar(per_hour, x="hour", y="alerts", color="alert_type", color_discrete_map=ALERT_COLORS,
                         category_orders={"alert_type": list(ALERT_COLORS)},
                         labels={"hour": "", "alerts": "Alerts", "alert_type": ""})
            fig.update_traces(marker_line_color="white", marker_line_width=1)
            fig.update_layout(title=dict(text="Alerts per hour (event time)", font=dict(size=15)), bargap=0.15)
            st.plotly_chart(style(fig, 380), use_container_width=True)
        with right:
            types = st.multiselect("Types", list(ALERT_COLORS), default=list(ALERT_COLORS), key="alert_types")
            view = b[b["alert_type"].isin(types)].sort_values("ts", ascending=False).head(500)
            view = view.assign(type=view["alert_type"].map(lambda t: f"{ALERT_ICONS.get(t, '')} {t}"))
            cols = [c for c in ["event_time", "type", "sensor_id", "pm25", "max_pm25", "duration_min", "message", "run_id"]
                    if c in view]
            st.dataframe(view[cols], use_container_width=True, height=340, hide_index=True)

    with st.expander("Table view: window analytics"):
        if not a.empty:
            cols = ["window_start_dt", "window_end_dt", "sensor_id", "count", "avg_pm25", "min_pm25", "max_pm25",
                    "avg_pm10", "aqi_category", "run_id"]
            st.dataframe(a.sort_values("window_start", ascending=False)[[c for c in cols if c in a]].head(2000),
                         use_container_width=True, hide_index=True)


render()
