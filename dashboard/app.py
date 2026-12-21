import time
from datetime import timedelta

import pandas as pd
import streamlit as st
from pymongo import MongoClient

# ---------- 1. settings and connection ----------
MONGO_URI = "mongodb://localhost:27018"   # Mongo host port (the Docker container pro-mongo)
DB_NAME = "weblogs"                       # the same name as dbName in WindowApp.scala
LOCAL_TZ = "Asia/Hebron"                  # Spark and MongoDB use UTC; we show local time
EPSILONS = [0.01, 0.003, 0.001, 0.0003]   # the 4 sketch sizes made by SketchApp
REFRESH_SECONDS = 5

st.set_page_config(page_title="Web log anomaly detector", layout="wide")
st.title("Web server log anomaly detector")


@st.cache_resource                        # connect once, reuse on every refresh
def get_db():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)[DB_NAME]


db = get_db()
try:
    db.command("ping")                    # fails fast if MongoDB is not running
except Exception as e:
    st.error(f"Cannot reach MongoDB at {MONGO_URI}. Is the pro-mongo container running?\n\n{e}")
    st.stop()

# ---------- 2. controls (sidebar) ----------
st.sidebar.header("Controls")

# control 1: ask the producer for an attack burst (the producer reads this document)
if st.sidebar.button("Inject attack burst"):
    db.control.update_one({"_id": "control"},
                          {"$set": {"burst_id": int(time.time() * 1000)}},
                          upsert=True)
    st.sidebar.success("Burst requested. The producer starts it within 1 second.")

# control 2: alert threshold (the dashboard recomputes the alerts, nothing is written)
threshold = st.sidebar.slider("Alert threshold (requests per IP per 10 s)",
                              50, 20000, 1000, step=50)

# control 3: which sketch size to show
epsilon = st.sidebar.selectbox("Sketch size (epsilon)", EPSILONS, index=2)

minutes = st.sidebar.slider("Time range (minutes)", 1, 30, 5)
paused = st.sidebar.checkbox("Pause auto-refresh")

# control 4: delete all results and start again (indexes are kept)
st.sidebar.divider()
st.sidebar.subheader("Reset")
sure = st.sidebar.checkbox("I am sure, delete all results")
if st.sidebar.button("Reset all data"):
    if sure:
        for name in ["window_counts", "alerts", "sketch_results"]:
            db[name].delete_many({})
        st.sidebar.success("All results deleted. Indexes are kept.")
    else:
        st.sidebar.warning("Tick the box first.")


# ---------- 3. reading data from MongoDB ----------
def to_local(series):
    """UTC datetimes from MongoDB -> local time (no time zone attached)."""
    return (pd.to_datetime(series).dt.tz_localize("UTC")
            .dt.tz_convert(LOCAL_TZ).dt.tz_localize(None))


def get_range(minutes):
    """The newest window in the database, and the start of the time range we show."""
    newest = db.window_counts.find_one({}, {"window_start": 1}, sort=[("window_start", -1)])
    if newest is None:
        return None, None
    latest = newest["window_start"]
    return latest, latest - timedelta(minutes=minutes)


def load_per_window(since):
    """One row per window: totals over all IPs."""
    rows = list(db.window_counts.aggregate([
        {"$match": {"window_start": {"$gte": since}}},
        {"$group": {"_id": "$window_start",
                    "requests": {"$sum": "$requests"},
                    "ips": {"$sum": 1},
                    "attack_count": {"$sum": "$attack_count"},
                    "error_count": {"$sum": "$error_count"},
                    "bytes_sum": {"$sum": "$bytes_sum"}}},
        {"$sort": {"_id": 1}},
    ]))
    df = pd.DataFrame(rows)
    if not df.empty:
        df["window"] = to_local(df["_id"])
        df["error_rate_pct"] = df["error_count"] / df["requests"] * 100
    return df


def load_alerts(since, threshold):
    """Every (window, IP) with at least `threshold` requests."""
    query = {"window_start": {"$gte": since}, "requests": {"$gte": threshold}}
    total = db.window_counts.count_documents(query)
    rows = list(db.window_counts.find(
        query, {"_id": 0, "window_start": 1, "ip": 1, "requests": 1,
                "attack_count": 1, "error_count": 1})
        .sort([("window_start", -1), ("requests", -1)]).limit(50))
    df = pd.DataFrame(rows)
    if not df.empty:
        df["window_start"] = to_local(df["window_start"]).dt.strftime("%H:%M:%S")
    return total, df


def load_top_ips(window_start):
    rows = list(db.window_counts.find(
        {"window_start": window_start},
        {"_id": 0, "ip": 1, "requests": 1, "error_count": 1, "bytes_sum": 1, "attack_count": 1})
        .sort("requests", -1).limit(10))
    return pd.DataFrame(rows)


def load_top_by_traffic(since):
    rows = list(db.window_counts.aggregate([
        {"$match": {"window_start": {"$gte": since}}},
        {"$group": {"_id": "$ip", "requests": {"$sum": "$requests"},
                    "error_count": {"$sum": "$error_count"},
                    "bytes_sum": {"$sum": "$bytes_sum"}}},
        {"$sort": {"requests": -1}},
        {"$limit": 5},
    ]))
    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.rename(columns={"_id": "ip"})[["ip", "requests", "error_count", "bytes_sum"]]
    return df


def load_sketch_windows(since, epsilon):
    rows = list(db.sketch_results.find({"epsilon": epsilon, "window_start": {"$gte": since}})
                .sort("window_start", 1))
    return rows


def load_sketch_summary(since):
    rows = list(db.sketch_results.aggregate([
        {"$match": {"window_start": {"$gte": since}}},
        {"$group": {"_id": "$epsilon",
                    "width": {"$first": "$width"},
                    "depth": {"$first": "$depth"},
                    "memory_bytes": {"$first": "$memory_bytes"},
                    "avg_rel_error": {"$avg": "$avg_rel_error"},
                    "avg_rel_error_top10": {"$avg": "$avg_rel_error_top10"},
                    "max_abs_error": {"$max": "$max_abs_error"},
                    "add_ms": {"$avg": "$add_ms"},
                    "exact_ms": {"$avg": "$exact_ms"},
                    "windows": {"$sum": 1}}},
        {"$sort": {"_id": -1}},
    ]))
    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.rename(columns={"_id": "epsilon"})[
            ["epsilon", "width", "depth", "memory_bytes", "avg_rel_error", "avg_rel_error_top10",
             "max_abs_error", "add_ms", "exact_ms", "windows"]]
    return df


# ---------- 4. the page (redrawn every few seconds) ----------
def render(threshold, epsilon, minutes):
    latest, since = get_range(minutes)
    if latest is None:
        st.info("No data yet. Start WindowApp and the producer, then wait about 20 seconds.")
        return

    pw = load_per_window(since)
    last = pw.iloc[-1]
    alert_total, alerts = load_alerts(since, threshold)
    window_label = to_local(pd.Series([latest])).iloc[0].strftime("%H:%M:%S")

    # numbers at the top
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Latest window (local time)", window_label)
    c2.metric("Requests in latest window", f"{int(last['requests']):,}")
    c3.metric("Different IPs in latest window", f"{int(last['ips']):,}")
    c4.metric(f"Alerts at threshold {threshold:,}", f"{alert_total:,}")
    c5.metric("Error rate (status 400+)", f"{pw['error_count'].sum() / pw['requests'].sum() * 100:.1f}%")

    # requests over time
    st.subheader("Requests per window")
    st.line_chart(pw.set_index("window")[["requests", "attack_count"]])
    st.caption("attack_count counts the requests the generator marked as attacks. "
               "It is only used to check the detector. The alerts never use it.")

    # alerts
    st.subheader(f"Alerts: IPs with {threshold:,} or more requests in one window")
    if alerts.empty:
        st.success("No IP is above the threshold in this time range.")
    else:
        st.dataframe(alerts, hide_index=True, width="stretch")
        st.caption(f"Showing the first {len(alerts)} of {alert_total:,}. "
                   f"Spark stored {db.alerts.count_documents({'window_start': {'$gte': since}}):,} "
                   "alerts in this time range (at its own threshold, 1,000).")

    # top IPs
    left, right = st.columns(2)
    with left:
        st.subheader("Top 10 IPs in the latest window")
        st.dataframe(load_top_ips(latest), hide_index=True, width="stretch")
    with right:
        st.subheader("Insights: busiest IPs")
        top = load_top_by_traffic(since)
        st.dataframe(top, hide_index=True, width="stretch")
        mb = pw["bytes_sum"].sum() / 1_000_000
        st.caption(f"{mb:,.1f} MB sent in this time range.")
    st.markdown("**Error rate per window (% of requests with status 400 or more)**")
    st.line_chart(pw.set_index("window")[["error_rate_pct"]], height=160)

    # sketch against exact
    st.subheader(f"Count-Min Sketch against exact counts (epsilon = {epsilon})")
    sk = load_sketch_windows(since, epsilon)
    if not sk:
        st.info("No sketch results yet. Start SketchApp. The first result comes about "
                "45 to 60 seconds after the first window ends.")
        return
    sdf = pd.DataFrame(sk)
    sdf["window"] = to_local(sdf["window_start"])
    a, b, c = st.columns(3)
    a.metric("Sketch memory", f"{int(sdf['memory_bytes'].iloc[-1]):,} bytes")
    b.metric("Width x depth", f"{int(sdf['width'].iloc[-1]):,} x {int(sdf['depth'].iloc[-1])}")
    c.metric("Average error (latest window)", f"{sdf['avg_rel_error'].iloc[-1]:.4f}")
    st.line_chart(sdf.set_index("window")[["avg_rel_error", "avg_rel_error_top10"]], height=200)

    top_ips = pd.DataFrame(sk[-1]["top_ips"])
    if not top_ips.empty:
        st.markdown("**Top 10 IPs of the latest finished window: exact count against sketch estimate**")
        st.bar_chart(top_ips.set_index("ip")[["exact", "estimate"]], height=240, stack=False)

    st.markdown("**All four sizes in this time range**")
    st.dataframe(load_sketch_summary(since), hide_index=True, width="stretch")


# ---------- 5. start the page ----------
refresh = None if paused else REFRESH_SECONDS
st.fragment(run_every=refresh)(render)(threshold, epsilon, minutes)