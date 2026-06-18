"""
dashboard.py — Streamlit application with two auto-refreshing views:

1. *Live Feed* — polls Redis every 5 s, shows sparkline + gauge + raw table
2. *Historical* — queries PostgreSQL every 10 s, full trend analysis

Usage:
    streamlit run dashboard.py --server.port=8501 --server.address=0.0.0.0
"""

import json
import os
import time
from collections import deque
from datetime import datetime, timezone
from functools import lru_cache

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import redis
import streamlit as st

# ---------------------------------------------------------------------------
# Page config
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="Sentiment Analysis Dashboard",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ---------------------------------------------------------------------------
# Configuration (overridable via environment)
# ---------------------------------------------------------------------------
POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN",
    "host=localhost port=5432 dbname=analysis_db user=analyst password=password",
)
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_KEY = os.getenv("REDIS_FEED_KEY", "live:feed")
STATS_PATH = os.getenv("STATS_PATH", "stats.json")


# ---------------------------------------------------------------------------
# Connection helpers (cached)
# ---------------------------------------------------------------------------

@st.cache_resource
def get_redis_client():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


@st.cache_resource
def get_db_connection():
    try:
        return psycopg2.connect(POSTGRES_DSN)
    except psycopg2.Error as exc:
        st.error(f"PostgreSQL connection failed: {exc}")
        return None


# ---------------------------------------------------------------------------
# Load functions (ttl controls refresh rate)
# ---------------------------------------------------------------------------

@st.cache_data(ttl=5)
def load_live_feed(_r, limit: int = 50) -> list[dict]:
    """Fetch the *limit* most recent messages from Redis (LIFO)."""
    raw = _r.lrange(REDIS_KEY, 0, limit - 1)
    msgs = []
    for item in raw:
        try:
            msgs.append(json.loads(item))
        except json.JSONDecodeError:
            continue
    return msgs


@st.cache_data(ttl=10)
def load_history(limit: int = 2000) -> pd.DataFrame:
    """Query PostgreSQL for historical messages, newest first."""
    conn = get_db_connection()
    if conn is None:
        return pd.DataFrame()
    try:
        query = """
            SELECT id, raw_text, polarity_score, z_score, timestamp
            FROM messages
            ORDER BY timestamp DESC
            LIMIT %s
        """
        df = pd.read_sql_query(query, conn, params=(limit,))
        if not df.empty:
            df["timestamp"] = pd.to_datetime(df["timestamp"])
        return df
    except psycopg2.Error as exc:
        st.error(f"Query failed: {exc}")
        return pd.DataFrame()
    finally:
        pass  # cached connection — don't close


# ── Helpers ────────────────────────────────────────────────────────────────

def _classify(score: float) -> str:
    if score > 0.05:
        return "positive"
    if score < -0.05:
        return "negative"
    return "neutral"


def _build_sparkline(messages: list[dict], window: int = 20) -> go.Figure:
    """Mini line chart of the last *window* polarity values."""
    scores = [m["polarity_score"] for m in messages[:window]]
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        y=list(reversed(scores)),
        mode="lines+markers",
        line=dict(color="#636EFA", width=2),
        marker=dict(size=4, color=["#2ECC71" if s > 0.05 else "#E74C3C" if s < -0.05 else "#95A5A6" for s in scores]),
        name="Polarity",
    ))
    fig.add_hline(y=0, line_dash="dash", line_color="grey", opacity=0.4)
    fig.update_layout(
        height=200, margin=dict(l=20, r=20, t=10, b=20),
        xaxis=dict(showticklabels=False, title=None),
        yaxis=dict(title="compound", range=[-1.1, 1.1]),
        showlegend=False,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    return fig


# ═══════════════════════════════════════════════════════════════════════════
# APP LAYOUT
# ═══════════════════════════════════════════════════════════════════════════

# ── Sidebar ────────────────────────────────────────────────────────────────
st.sidebar.title("📊 Sentiment Dashboard")

try:
    with open(STATS_PATH) as f:
        stats = json.load(f)
    st.sidebar.metric("Population μ", f"{stats['mean']:.4f}")
    st.sidebar.metric("Population σ", f"{stats['std']:.4f}")
    st.sidebar.caption(f"Based on {stats['count']} samples")
except FileNotFoundError:
    st.sidebar.warning("stats.json not found")

refresh_speed = st.sidebar.selectbox(
    "Refresh rate",
    options=[5, 10, 30, 60],
    index=0,
    help="How often to poll data sources (seconds).",
)

view = st.sidebar.radio("View", ["Live Feed", "Historical"])

# ── Placeholder for auto-refresh ──────────────────────────────────────────
placeholder = st.empty()

# ═══════════════════════════════════════════════════════════════════════════
# LIVE FEED VIEW — auto-refreshing loop
# ═══════════════════════════════════════════════════════════════════════════

if view == "Live Feed":

    while True:
        with placeholder.container():
            st.header("⚡ Live Sentiment Feed")
            st.caption(f"Newest messages from Redis — updates every {refresh_speed}s.")

            r = get_redis_client()
            feed = load_live_feed(r, limit=50)

            if not feed:
                st.info("No messages in Redis yet. Run the dump container or start the producer & worker.")
            else:
                # ── Row 1: KPI cards ────────────────────────────────────────
                kpi1, kpi2, kpi3, kpi4 = st.columns(4)
                pols = [m["polarity_score"] for m in feed]
                kpi1.metric("Messages in view", len(feed))
                kpi2.metric("Avg polarity", f"{sum(pols)/len(pols):+.4f}")
                kpi3.metric(
                    "Sentiment split",
                    f"{sum(1 for p in pols if p > 0.05)} 👍 / "
                    f"{sum(1 for p in pols if p < -0.05)} 👎 / "
                    f"{sum(1 for p in pols if -0.05 <= p <= 0.05)} ➖",
                )
                kpi4.metric("Latest", f"{pols[0]:+.4f}")

                st.divider()

                # ── Row 2: Sparkline + Donut side by side ──────────────────
                col_left, col_right = st.columns(2)

                with col_left:
                    st.subheader("📈 Polarity sparkline")
                    fig_spark = _build_sparkline(feed, window=30)
                    st.plotly_chart(fig_spark, use_container_width=True)

                with col_right:
                    st.subheader("🧩 Sentiment distribution")
                    pos = sum(1 for p in pols if p > 0.05)
                    neg = sum(1 for p in pols if p < -0.05)
                    neu = len(pols) - pos - neg
                    fig_donut = go.Figure(data=[
                        go.Pie(
                            labels=["Positive", "Negative", "Neutral"],
                            values=[pos, neg, neu],
                            marker_colors=["#2ECC71", "#E74C3C", "#95A5A6"],
                            hole=0.5,
                            textinfo="label+percent",
                        )
                    ])
                    fig_donut.update_layout(
                        height=220, margin=dict(l=20, r=20, t=10, b=20),
                        showlegend=False,
                        paper_bgcolor="rgba(0,0,0,0)",
                    )
                    st.plotly_chart(fig_donut, use_container_width=True)

                st.divider()

                # ── Row 3: Polarity gauge cards ────────────────────────────
                st.subheader("🔢 Latest individual scores")
                gauge_cols = st.columns(min(8, len(feed)))
                for i, msg in enumerate(feed[:8]):
                    score = msg.get("polarity_score", 0)
                    z = msg.get("z_score", 0)
                    cls = _classify(score)
                    emoji = "🟢" if cls == "positive" else "🔴" if cls == "negative" else "⚪"
                    with gauge_cols[i]:
                        st.metric(
                            label=f"{emoji} {cls}",
                            value=f"{score:+.4f}",
                            delta=f"z={z:+.2f}",
                        )

                # ── Row 4: Raw feed table ──────────────────────────────────
                st.subheader("📋 Recent messages")
                rows = []
                for msg in feed:
                    rows.append({
                        "id": msg["id"][:8],
                        "text": msg["raw_text"][:60] + ("…" if len(msg["raw_text"]) > 60 else ""),
                        "polarity": f"{msg['polarity_score']:+.4f}",
                        "z_score": f"{msg['z_score']:+.2f}",
                        "time": msg["timestamp"][:19] if msg.get("timestamp") else "",
                    })
                st.dataframe(rows, use_container_width=True)

        time.sleep(refresh_speed)


# ═══════════════════════════════════════════════════════════════════════════
# HISTORICAL VIEW — auto-refreshing loop
# ═══════════════════════════════════════════════════════════════════════════

else:

    while True:
        with placeholder.container():
            st.header("📈 Historical Trend Analysis")
            st.caption(f"Data from PostgreSQL — updates every {refresh_speed}s.")

            df = load_history(limit=2000)

            if df.empty:
                st.warning("No historical data yet. Run the producer and worker.")
            else:
                # ── Date range filter ──────────────────────────────────────
                min_date = df["timestamp"].min().date()
                max_date = df["timestamp"].max().date()
                date_range = st.sidebar.date_input(
                    "Date range",
                    value=(min_date, max_date),
                    min_value=min_date,
                    max_value=max_date,
                )
                if len(date_range) == 2:
                    start, end = date_range
                    df = df[
                        (df["timestamp"].dt.date >= start)
                        & (df["timestamp"].dt.date <= end)
                    ].copy()

                df = df.sort_values("timestamp")

                # ── Row 1: KPI cards ───────────────────────────────────────
                kpi1, kpi2, kpi3, kpi4, kpi5 = st.columns(5)
                df_pos = df[df["polarity_score"] > 0.05]
                df_neg = df[df["polarity_score"] < -0.05]
                df_neu = df[(df["polarity_score"] >= -0.05) & (df["polarity_score"] <= 0.05)]

                kpi1.metric("Total messages", len(df))
                kpi2.metric("Mean polarity", f"{df['polarity_score'].mean():+.4f}")
                kpi3.metric("Std polarity", f"{df['polarity_score'].std():.4f}")
                kpi4.metric("Pos / Neg / Neu",
                            f"{len(df_pos)} / {len(df_neg)} / {len(df_neu)}")
                kpi5.metric("Z‑score mean", f"{df['z_score'].mean():+.4f}")

                st.divider()

                # ── Row 2: Polarity over time (scatter + rolling avg) ──────
                st.subheader("📉 Polarity over time")
                fig1 = px.scatter(
                    df,
                    x="timestamp",
                    y="polarity_score",
                    color=df["polarity_score"].apply(_classify),
                    hover_data=["raw_text", "z_score"],
                    title="VADER compound score per message",
                    labels={"polarity_score": "Polarity", "timestamp": "Time"},
                    color_discrete_map={
                        "positive": "#2ECC71",
                        "negative": "#E74C3C",
                        "neutral": "#95A5A6",
                    },
                )
                # Rolling average (window = 10)
                df["polarity_ma10"] = df["polarity_score"].rolling(10).mean()
                fig1.add_trace(go.Scatter(
                    x=df["timestamp"],
                    y=df["polarity_ma10"],
                    mode="lines",
                    name="MA(10)",
                    line=dict(color="gold", width=2),
                ))
                fig1.add_hline(y=0, line_dash="dash", line_color="grey", opacity=0.5)
                st.plotly_chart(fig1, use_container_width=True)

                col_left, col_right = st.columns(2)

                # ── Z‑score distribution ───────────────────────────────────
                with col_left:
                    st.subheader("🎯 Z‑score distribution")
                    fig2 = px.histogram(
                        df,
                        x="z_score",
                        nbins=40,
                        marginal="box",
                        title="Z‑score histogram (population‑normalised)",
                        labels={"z_score": "Z‑score"},
                        color_discrete_sequence=["#636EFA"],
                    )
                    fig2.add_vline(x=0, line_dash="dash", line_color="grey", opacity=0.5)
                    st.plotly_chart(fig2, use_container_width=True)

                # ── Polarity histogram ──────────────────────────────────────
                with col_right:
                    st.subheader("📊 Polarity distribution")
                    fig3 = px.histogram(
                        df,
                        x="polarity_score",
                        nbins=40,
                        marginal="box",
                        title="Raw VADER compound scores",
                        labels={"polarity_score": "Compound score"},
                        color_discrete_sequence=["#AB63FA"],
                    )
                    fig3.add_vline(x=0, line_dash="dash", line_color="grey", opacity=0.5)
                    st.plotly_chart(fig3, use_container_width=True)

                st.divider()

                # ── Row 4: Sentiment over time (stacked area) ──────────────
                st.subheader("📊 Sentiment composition over time")
                df_sent = df.copy()
                df_sent["sentiment"] = df_sent["polarity_score"].apply(_classify)
                # Resample by minute (or hour if dataset is large)
                rule = "1min" if len(df_sent) < 500 else "1h"
                count_over_time = (
                    df_sent.set_index("timestamp")
                    .resample(rule)["sentiment"]
                    .value_counts()
                    .unstack(fill_value=0)
                )
                # Ensure all three columns exist
                for col in ["positive", "negative", "neutral"]:
                    if col not in count_over_time.columns:
                        count_over_time[col] = 0
                count_over_time = count_over_time[["positive", "negative", "neutral"]]

                fig_area = px.area(
                    count_over_time,
                    color_discrete_map={
                        "positive": "#2ECC71",
                        "negative": "#E74C3C",
                        "neutral": "#95A5A6",
                    },
                    title=f"Messages per sentiment bucket (resampled: {rule})",
                    labels={"value": "Count", "timestamp": "Time", "sentiment": "Sentiment"},
                )
                st.plotly_chart(fig_area, use_container_width=True)

                st.divider()

                # ── Row 5: Raw data browser ────────────────────────────────
                st.subheader("🔍 Message browser")
                with st.expander("Filter & browse messages", expanded=False):
                    min_pol, max_pol = st.slider(
                        "Polarity range", -1.0, 1.0, (-1.0, 1.0),
                    )
                    search = st.text_input("Search raw text (case‑insensitive substring)")
                    subset = df[
                        (df["polarity_score"] >= min_pol)
                        & (df["polarity_score"] <= max_pol)
                    ]
                    if search:
                        subset = subset[subset["raw_text"].str.contains(search, case=False, na=False)]
                    st.dataframe(
                        subset.sort_values("timestamp", ascending=False)[
                            ["timestamp", "raw_text", "polarity_score", "z_score"]
                        ].head(200),
                        use_container_width=True,
                    )

        time.sleep(refresh_speed)
