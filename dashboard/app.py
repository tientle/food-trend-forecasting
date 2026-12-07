
import os
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st
from dotenv import load_dotenv


# ========================================
# Configuration
# ========================================

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

DATA_DIR = ROOT / "data" / "dashboard"

LIVE_MODE = os.getenv("DASHBOARD_MODE", "snapshot").lower() == "live"
REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))

GREEN = "#245C46"
PINK = "#C98291"
BEIGE = "#91BCA5"
DARK = "#26332D"
GRAY = "#A7B2AC"
THRESHOLD = 0.26

WHOLE_FOODS_2027 = [
    "single origin coffee",
    "single origin chocolate",
    "collagen water",
    "sea moss gel",
    "olive oil shots",
    "omurice",
    "shio pan",
    "Japanese milk bread",
    "Japanese curry",
    "birria ramen",
    "smash burger tacos",
    "crab rangoon dip",
    "ultra processed foods",
    "bitter melon",
    "radicchio",
    "dandelion greens",
    "upcycled food",
    "cascara",
    "butter beans",
    "dense bean salad",
    "lupini beans",
    "crispy chickpeas",
]

st.set_page_config(
    page_title="Forecasting food trends",
    page_icon="🍽️",
    layout="wide",
)

st.markdown(
    """
    <style>
        .block-container {
            max-width: 1150px;
            padding-top: 3rem;
            padding-bottom: 4rem;
        }

        h1, h2, h3 {
            color: #26332D;
            letter-spacing: -0.025em;
        }

        h1 {
            font-size: 3rem;
        }

        div[data-testid="stMetric"] {
            background: transparent;
            border: none;
            border-radius: 0;
            padding: 12px 0;
        }

        div[data-testid="stMetricValue"] {
            color: #245C46;
        }

        div[data-testid="stMetricLabel"] {
            white-space: normal;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


# ========================================
# Data loading
# ========================================

def prepare_data(observations, predictions):
    observations["event_timestamp"] = pd.to_datetime(
        observations["event_timestamp"], utc=True
    )

    predictions["forecast_date"] = pd.to_datetime(
        predictions["forecast_date"], utc=True
    )

    predictions["forecast_end_date"] = pd.to_datetime(
        predictions["forecast_end_date"], utc=True
    )

    predictions["growth_alert"] = (
        predictions["growth_alert"]
        .astype(str)
        .str.lower()
        .isin(["true", "t", "1"])
    )

    return observations, predictions


@st.cache_data
def load_snapshot():
    observations = pd.read_csv(
        DATA_DIR / "observations.csv"
    )

    predictions = pd.read_csv(
        DATA_DIR / "predictions.csv"
    )

    return prepare_data(observations, predictions)


def load_live_data():
    connection = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        dbname=os.getenv("POSTGRES_DB", "food_trends"),
        user=os.getenv("POSTGRES_USER", "food_trends_user"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=5,
    )

    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"
                )

            observations = pd.read_sql_query(
                """
                SELECT *
                FROM food_search_observations
                ORDER BY event_timestamp, search_term
                """,
                connection,
            )

            predictions = pd.read_sql_query(
                """
                SELECT *
                FROM food_trend_predictions
                ORDER BY forecast_date, search_term
                """,
                connection,
            )
    finally:
        connection.close()

    return prepare_data(observations, predictions)


# ========================================
# Chart styling
# ========================================

def style_chart(fig, height=400):
    fig.update_layout(
        height=height,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(
            family="Arial, sans-serif",
            color=DARK,
            size=13,
        ),
        margin=dict(l=10, r=20, t=25, b=35),
        hoverlabel=dict(
            bgcolor="#FFFFFF",
            font_color=DARK,
        ),
        legend_title_text="",
    )

    fig.update_xaxes(
        showgrid=False,
        zeroline=False,
    )

    fig.update_yaxes(
        gridcolor="#E5EBE7",
        zeroline=False,
    )

    return fig


def display_chart(fig, height=400):
    st.plotly_chart(
        style_chart(fig, height),
        use_container_width=True,
        config={"displayModeBar": False},
    )


def food_label(value):
    return str(value)[0].upper() + str(value)[1:]


# ========================================
# Dashboard
# ========================================

st.title("Forecasting food trends")

st.markdown(
    "Predicting emerging food trends using machine "
    "learning and Google Trends data."
)

st.header("Why track food trends?")

st.markdown(
    """
    Food trends reflect changing consumer preferences,
    cultural influences, health priorities and the
    growing influence of social media. For grocery
    retailers, restaurants and food brands, understanding
    these shifts can inform product development,
    inventory planning and marketing strategies.

    But with new food trends emerging constantly, how
    can businesses distinguish short-lived viral moments
    from sustained consumer interest?

    This project uses five years of Google Trends data
    and machine learning to identify foods that are
    likely to experience sustained growth in search
    interest over a 12-week period. It also explores
    how data-driven forecasts align with Whole Foods
    Market's 2027 trend predictions.
    """
)

st.divider()


# Public playback uses the actual exported Kafka results.
# Each browser session has its own independent replay cursor.
REPLAY_MODE = False
if not LIVE_MODE:
    REPLAY_MODE = st.radio(
        "Dashboard mode",
        ["Explore full results", "Stream historical data"],
        horizontal=True,
    ) == "Stream historical data"

    if "replay_cursor" not in st.session_state:
        st.session_state.replay_cursor = 0.0
        st.session_state.replay_running = False
        st.session_state.replay_clock = time.monotonic()
        st.session_state.replay_speed = 10

    if not REPLAY_MODE:
        st.session_state.replay_running = False


def advance_replay(total):
    now = time.monotonic()
    if st.session_state.replay_running:
        elapsed = max(0, now - st.session_state.replay_clock)
        st.session_state.replay_cursor = min(
            total, st.session_state.replay_cursor
            + elapsed * 20 * st.session_state.replay_speed
        )
        if st.session_state.replay_cursor >= total:
            st.session_state.replay_running = False
    st.session_state.replay_clock = now


def replay_controls(observations, predictions):
    observations = observations.sort_values(
        ["event_timestamp", "search_term"]
    ).reset_index(drop=True)
    total = len(observations)
    advance_replay(total)
    st.subheader("Stream historical food trends")
    st.caption(
        "Interactive playback of recorded Kafka pipeline outputs. "
        "No new Kafka messages, database writes or model inference "
        "are performed in this public mode."
    )
    a, b, c, d = st.columns(4)
    if a.button("Start streaming", disabled=st.session_state.replay_running or st.session_state.replay_cursor >= total, key="replay_play"):
        st.session_state.replay_running = True
        st.session_state.replay_clock = time.monotonic()
    if b.button("Pause", disabled=not st.session_state.replay_running, key="replay_pause"):
        st.session_state.replay_running = False
    if c.button("Reset", key="replay_reset"):
        st.session_state.replay_running = False
        st.session_state.replay_cursor = 0.0
        st.session_state.replay_clock = time.monotonic()
    d.selectbox("Playback speed", [1, 5, 10, 50], format_func=lambda x: f"{x}×", key="replay_speed")
    count = int(st.session_state.replay_cursor)
    visible = observations.iloc[:count].copy()
    # Match by event ID, not merely by week, to avoid revealing
    # forecasts for events that have not arrived yet.
    forecasts = predictions[predictions["event_id"].isin(visible["event_id"])].copy()
    status = "Complete" if count == total else ("Playing" if st.session_state.replay_running else "Paused" if count else "Ready")
    st.progress(count / total if total else 0.0, text=f"{status} · {count:,} / {total:,} observations")
    st.caption("Replay date: " + (visible["event_timestamp"].max().strftime("%B %d, %Y") if count else "Waiting to start"))
    st.caption("1× matches the producer's nominal 20 events per second. Playback refreshes every 2 seconds.")
    return visible, forecasts


@st.fragment(
    run_every=REFRESH_SECONDS if LIVE_MODE else (2 if REPLAY_MODE else None)
)
def render_dashboard():

    # ------------------------------------
    # Load data
    # ------------------------------------

    try:
        if LIVE_MODE:
            observations, predictions = load_live_data()
        else:
            observations, predictions = load_snapshot()
            if REPLAY_MODE:
                observations, predictions = replay_controls(observations, predictions)

    except Exception as error:
        st.error(
            "Unable to load dashboard data. "
            "Check the database connection or exported files."
        )
        st.caption(str(error))
        return

    if LIVE_MODE:
        refreshed_at = (
            pd.Timestamp.now(tz="America/New_York")
            .strftime("%I:%M:%S %p")
            .lstrip("0")
        )

        st.markdown(
            f"""
            <div style="
                background: #F1F6F3;
                border: 1px solid #D5E5DB;
                border-left: 4px solid #245C46;
                border-radius: 8px;
                padding: 18px 22px;
                margin-bottom: 20px;
            ">
                <div style="
                    color: #245C46;
                    font-size: 18px;
                    font-weight: 600;
                    margin-bottom: 6px;
                ">
                    ● Live data pipeline
                </div>
                <div style="
                    color: #26332D;
                    font-size: 14px;
                ">
                    Connected to PostgreSQL ·
                    Automatically refreshes every
                    {REFRESH_SECONDS} seconds
                </div>
                <div style="
                    color: #52635A;
                    font-size: 13px;
                    margin-top: 8px;
                ">
                    Last refreshed: {refreshed_at} ET
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    elif not REPLAY_MODE:
        data_through = (
            observations["event_timestamp"]
            .max()
            .strftime("%B %d, %Y")
            if not observations.empty
            else "Unavailable"
        )

        st.markdown(
            f"""
            <div style="
                background: #F7F8F7;
                border: 1px solid #E5EBE7;
                border-left: 4px solid #91BCA5;
                border-radius: 8px;
                padding: 18px 22px;
                margin-bottom: 20px;
            ">
                <div style="
                    color: #26332D;
                    font-size: 18px;
                    font-weight: 600;
                    margin-bottom: 6px;
                ">
                    Historical replay results
                </div>
                <div style="
                    color: #52635A;
                    font-size: 14px;
                ">
                    Displaying results from the completed
                    Kafka streaming pipeline.
                </div>
                <div style="
                    color: #52635A;
                    font-size: 13px;
                    margin-top: 8px;
                ">
                    Data through {data_through}
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    if observations.empty:
        if REPLAY_MODE:
            for col, label in zip(st.columns(4), ["Search observations", "Foods tracked", "Forecasts generated", "Latest growth alerts"]):
                col.metric(label, 0)
        st.info("Waiting for the first search observations.")
        return

    latest_observation = observations[
        "event_timestamp"
    ].max()

    latest_predictions = predictions.copy()

    if not predictions.empty:
        latest_date = predictions["forecast_date"].max()

        latest_predictions = (
            predictions[
                predictions["forecast_date"] == latest_date
            ]
            .sort_values(
                "predicted_probability",
                ascending=False,
            )
            .copy()
        )

    else:
        latest_date = None

    alert_count = int(
        latest_predictions["growth_alert"].sum()
    )

    # ------------------------------------
    # Overview
    # ------------------------------------

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Search observations",
        f"{len(observations):,}",
    )

    c2.metric(
        "Foods tracked",
        observations["search_term"].nunique(),
    )

    c3.metric(
        "Forecasts generated",
        f"{len(predictions):,}",
    )

    c4.metric(
        "Latest growth alerts",
        alert_count,
    )

    st.caption(
        "Latest observation: "
        f"{latest_observation.strftime('%B %d, %Y')}"
    )

    if predictions.empty:
        st.info(
            "The model is accumulating historical data. "
            "Predictions will appear when eligible "
            "observations reach January 2026."
        )
        st.header("Explore a food")
        options = sorted(observations["search_term"].unique(), key=str.lower)
        food = st.selectbox("Choose a food or search term", options, format_func=food_label, key="warmup_food")
        history = observations[observations["search_term"] == food].sort_values("event_timestamp").copy()
        history["12-week average"] = history["search_interest"].rolling(12, min_periods=12).mean()
        fig = go.Figure()
        fig.add_scatter(x=history["event_timestamp"], y=history["search_interest"], name="Weekly search interest", mode="lines+markers", line=dict(color=BEIGE))
        fig.add_scatter(x=history["event_timestamp"], y=history["12-week average"], name="12-week average", line=dict(color=GREEN, width=3))
        fig.update_yaxes(range=[0, 105], title="Relative search interest")
        display_chart(fig)
        return

    if latest_date < latest_observation:
        st.info(
            "Forecasts are currently available through "
            f"{latest_date.strftime('%B %d, %Y')}. "
            "More recent observations may still be "
            "processing or may be ineligible."
        )

    if LIVE_MODE or REPLAY_MODE:
        st.caption(
            "During replay, the latest forecast week "
            "may be incomplete while events arrive."
        )

    forecast_end = latest_predictions[
        "forecast_end_date"
    ].max()

    st.divider()

    # ------------------------------------
    # Ranked predictions
    # ------------------------------------

    st.header("What might trend next?")

    st.markdown(
        "The model estimates which search terms are "
        "most likely to experience sustained growth "
        "over the following 12 weeks."
    )

    st.caption(
        f"Forecast period: "
        f"{latest_date.strftime('%B %d, %Y')} – "
        f"{forecast_end.strftime('%B %d, %Y')}"
    )

    left, right = st.columns(2)

    number_of_foods = left.selectbox(
        "Number of foods",
        [10, 15, 20, 30, 50],
        index=1,
    )

    filter_option = right.selectbox(
        "Show predictions",
        [
            "All eligible foods",
            "Growth alerts only",
            "Whole Foods 2027 candidates",
        ],
    )

    ranked = latest_predictions.copy()

    if filter_option == "Growth alerts only":
        ranked = ranked[ranked["growth_alert"]]

    elif filter_option == "Whole Foods 2027 candidates":
        ranked = ranked[
            ranked["search_term"].isin(WHOLE_FOODS_2027)
        ]

    ranked = ranked.head(number_of_foods).copy()

    ranked["Food"] = ranked["search_term"].map(
        food_label
    )

    ranked["Status"] = ranked["growth_alert"].map(
        {
            True: "Growth alert",
            False: "No growth alert",
        }
    )

    if ranked.empty:
        st.info("No predictions match this selection.")

    else:
        fig = px.bar(
            ranked.sort_values("predicted_probability"),
            x="predicted_probability",
            y="Food",
            color="Status",
            orientation="h",
            color_discrete_map={
                "Growth alert": GREEN,
                "No growth alert": GRAY,
            },
            labels={
                "predicted_probability": "Growth probability",
                "Food": "",
            },
            text_auto=".1%",
        )

        fig.add_vline(
            x=THRESHOLD,
            line_dash="dot",
            line_color=PINK,
            annotation_text="26% alert threshold",
            annotation_position="top right",
        )

        fig.update_xaxes(
            tickformat=".0%",
            range=[0, 1],
        )

        fig.update_traces(
            textposition="outside",
            cliponaxis=False,
        )

        display_chart(
            fig,
            height=max(350, len(ranked) * 32 + 90),
        )

    st.caption(
        "Probabilities are model estimates and have not "
        "been independently calibrated. A growth alert "
        "is triggered at the validation-selected "
        "threshold of 26%."
    )

    st.divider()

    # ------------------------------------
    # Historical search interest
    # ------------------------------------

    st.header("Explore a food")

    food_options = sorted(
        observations["search_term"].unique(),
        key=str.lower,
    )

    default_food = (
        latest_predictions.iloc[0]["search_term"]
    )

    selected_food = st.selectbox(
        "Choose a food or search term",
        food_options,
        index=food_options.index(default_food)
        if default_food in food_options else 0,
        format_func=food_label,
    )

    food_history = (
        observations[
            observations["search_term"] == selected_food
        ]
        .sort_values("event_timestamp")
        .copy()
    )

    food_history["12-week average"] = (
        food_history["search_interest"]
        .rolling(12, min_periods=12)
        .mean()
    )

    food_forecast = latest_predictions[
        latest_predictions["search_term"] == selected_food
    ]

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Latest search interest",
        int(food_history.iloc[-1]["search_interest"]),
    )

    rolling_average = food_history.iloc[-1][
        "12-week average"
    ]

    c2.metric(
        "12-week average",
        f"{rolling_average:.1f}"
        if pd.notna(rolling_average) else "—",
    )

    c3.metric(
        "Growth probability",
        f"{food_forecast.iloc[0]['predicted_probability']:.1%}"
        if not food_forecast.empty else "Unavailable",
    )

    fig = go.Figure()

    fig.add_trace(
        go.Scatter(
            x=food_history["event_timestamp"],
            y=food_history["search_interest"],
            name="Weekly search interest",
            line=dict(color=BEIGE, width=1.5),
        )
    )

    fig.add_trace(
        go.Scatter(
            x=food_history["event_timestamp"],
            y=food_history["12-week average"],
            name="12-week average",
            line=dict(color=GREEN, width=3),
        )
    )

    fig.update_layout(
        yaxis_title="Relative search interest",
        xaxis_title=None,
        legend=dict(orientation="h", y=1.12),
    )

    fig.update_yaxes(range=[0, 105])

    display_chart(fig)

    st.caption(
        "Google Trends measures relative search interest "
        "on a scale from 0 to 100. Each term is normalized "
        "independently, so scores should not be interpreted "
        "as comparable absolute search volumes."
    )

    # ------------------------------------
    # Historical model predictions
    # ------------------------------------

    st.header("How predictions evolve")

    st.markdown(
        "As new search observations arrive, the model "
        "updates its outlook using the most recent "
        "historical information."
    )

    food_predictions = (
        predictions[
            predictions["search_term"] == selected_food
        ]
        .sort_values("forecast_date")
    )

    if food_predictions.empty:
        st.info(
            "There are no eligible historical forecasts "
            "for this search term yet."
        )

    else:
        fig = px.line(
            food_predictions,
            x="forecast_date",
            y="predicted_probability",
            markers=True,
            color_discrete_sequence=[GREEN],
            labels={
                "forecast_date": "",
                "predicted_probability": "Growth probability",
            },
        )

        fig.add_hline(
            y=THRESHOLD,
            line_dash="dot",
            line_color=PINK,
            annotation_text="Growth alert threshold",
        )

        fig.update_yaxes(
            tickformat=".0%",
            range=[0, 1],
        )

        display_chart(fig, height=340)

    # ------------------------------------
    # Weekly growth alerts
    # ------------------------------------

    st.subheader("Weekly growth alerts")

    weekly = (
        predictions.groupby("forecast_date")
        .agg(
            growth_alerts=("growth_alert", "sum"),
            eligible_foods=("search_term", "nunique"),
        )
        .reset_index()
        .sort_values("forecast_date")
    )

    fig = go.Figure()

    fig.add_trace(
        go.Scatter(
            x=weekly["forecast_date"],
            y=weekly["eligible_foods"],
            name="Eligible foods",
            line=dict(color=GRAY, dash="dot"),
        )
    )

    fig.add_trace(
        go.Scatter(
            x=weekly["forecast_date"],
            y=weekly["growth_alerts"],
            name="Growth alerts",
            line=dict(color=GREEN, width=3),
            fill="tozeroy",
            fillcolor="rgba(36,92,70,0.10)",
        )
    )

    fig.update_layout(
        yaxis_title="Number of foods",
        legend=dict(orientation="h", y=1.12),
    )

    fig.update_yaxes(rangemode="tozero")

    display_chart(fig, height=350)

    st.divider()

    # ------------------------------------
    # Whole Foods comparison
    # ------------------------------------

    if REPLAY_MODE and st.session_state.replay_running:
        st.caption("Pause playback to explore the retrospective Whole Foods comparison and model evaluation.")
        return

    if REPLAY_MODE:
        st.caption("The following sections provide retrospective project context, not information available at the replay date.")

    st.header("Whole Foods vs. machine learning")

    st.markdown(
        "Every year, Whole Foods Market publishes its "
        "predictions for emerging food trends. We selected "
        "22 search terms representing its 2027 predictions "
        "and compared them with our model's latest outlook."
    )

    candidates = pd.DataFrame(
        {"search_term": WHOLE_FOODS_2027}
    )

    comparison = candidates.merge(
        latest_predictions[
            [
                "search_term",
                "predicted_probability",
                "growth_alert",
            ]
        ],
        on="search_term",
        how="left",
    )

    comparison["Status"] = "No growth alert"

    comparison.loc[
        comparison["growth_alert"].eq(True),
        "Status",
    ] = "Growth alert"

    comparison.loc[
        comparison["predicted_probability"].isna(),
        "Status",
    ] = "No forecast"

    eligible = int(
        comparison["predicted_probability"].notna().sum()
    )

    aligned = int(
        comparison["Status"].eq("Growth alert").sum()
    )

    unavailable = len(comparison) - eligible

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "Whole Foods candidates",
        len(comparison),
    )

    c2.metric(
        "Model growth alerts",
        aligned,
    )

    c3.metric(
        "Overlap among eligible terms",
        f"{aligned / eligible:.0%}"
        if eligible else "—",
    )

    status_order = [
        "Growth alert",
        "No growth alert",
        "No forecast",
    ]

    status_counts = (
        comparison["Status"]
        .value_counts()
        .reindex(status_order, fill_value=0)
        .reset_index()
    )

    status_counts.columns = ["Status", "Foods"]

    fig = px.bar(
        status_counts,
        x="Foods",
        y="Status",
        color="Status",
        orientation="h",
        text="Foods",
        color_discrete_map={
            "Growth alert": GREEN,
            "No growth alert": PINK,
            "No forecast": BEIGE,
        },
    )

    fig.update_layout(showlegend=False)
    fig.update_yaxes(
        title=None,
        autorange="reversed",
    )

    fig.update_xaxes(
        title="Number of search terms",
        dtick=2,
        range=[0, len(comparison)],
    )

    display_chart(fig, height=250)

    comparison = comparison.sort_values(
        "predicted_probability",
        ascending=False,
        na_position="last",
    )

    comparison["Food"] = comparison[
        "search_term"
    ].map(food_label)

    st.dataframe(
        comparison[
            [
                "Food",
                "predicted_probability",
                "Status",
            ]
        ],
        column_config={
            "predicted_probability":
                st.column_config.ProgressColumn(
                    "Growth probability",
                    format="percent",
                    min_value=0,
                    max_value=1,
                )
        },
        hide_index=True,
        use_container_width=True,
        height=420,
    )

    st.caption(
        f"{unavailable} of the 22 selected terms have no "
        "forecast for this week. The comparison measures "
        "overlap, not forecast accuracy: Whole Foods "
        "predicts annual consumer trends, while our model "
        "predicts 12-week search interest growth."
    )

    st.markdown(
        "[Whole Foods' 2027 trend predictions]"
        "(https://www.wholefoodsmarket.com/trends/"
        "our-top-food-trend-predictions-for-2027)"
    )

    st.divider()

    # ------------------------------------
    # Model performance
    # ------------------------------------

    st.header("Behind the predictions")

    st.markdown(
        "The random forest model uses 11 features "
        "capturing recent growth, longer-term momentum, "
        "seasonality and search interest variability."
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("ROC AUC", "0.785")
    c2.metric("Average precision", "0.365")
    c3.metric("Precision", "38.9%")
    c4.metric("Recall", "47.9%")

    st.caption(
        "Held-out 2026 test results using a "
        "classification threshold of 0.26."
    )

    performance = pd.DataFrame(
        {
            "Model": [
                "Random forest",
                "Momentum baseline",
                "Majority baseline",
            ],
            "Average precision": [
                0.3651,
                0.2102,
                0.1453,
            ],
        }
    )

    fig = px.bar(
        performance.sort_values("Average precision"),
        x="Average precision",
        y="Model",
        orientation="h",
        color="Model",
        color_discrete_map={
            "Random forest": GREEN,
            "Momentum baseline": BEIGE,
            "Majority baseline": GRAY,
        },
        text_auto=".3f",
    )

    fig.update_layout(showlegend=False)
    fig.update_yaxes(title=None)
    fig.update_xaxes(range=[0, 0.45])
    fig.update_traces(textposition="outside")

    display_chart(fig, height=260)

    st.subheader("What signals matter most?")

    importance = pd.DataFrame(
        {
            "Feature": [
                "12-week vs. 52-week momentum",
                "Current relative search interest",
                "Year-over-year growth",
                "12-week vs. 26-week momentum",
                "4-week vs. 12-week momentum",
            ],
            "Importance": [
                0.1843,
                0.0624,
                0.0249,
                0.0203,
                0.0139,
            ],
        }
    )

    fig = px.bar(
        importance.sort_values("Importance"),
        x="Importance",
        y="Feature",
        orientation="h",
        color_discrete_sequence=[GREEN],
        text_auto=".3f",
    )

    fig.update_yaxes(title=None)
    fig.update_xaxes(
        title="Mean permutation importance",
        range=[0, 0.22],
    )

    fig.update_traces(textposition="outside")

    display_chart(fig, height=300)

    st.markdown(
        "Longer-term search momentum was particularly "
        "informative in the model evaluation. Recent "
        "viral spikes alone may provide less useful "
        "information about sustained growth."
    )

    with st.expander("Methodology and limitations"):
        st.markdown(
            """
            **Data:** Weekly US Google Trends observations
            covering December 2021 through November 2026.

            **Prediction target:** Sustained search interest
            growth over a 12-week forecast horizon, using
            a 25% growth threshold.

            **Model development:** Training observations
            came from 2022–2024, validation observations
            from 2025, and held-out test observations
            from 2026.

            **Eligibility:** A search term must have
            sufficient historical observations, at least
            eight nonzero weeks in its latest 12-week
            window, and finite model features.

            **Limitations:**

            - Search interest does not directly measure
              purchases, consumption or market demand.
            - The selected search terms are not a
              representative sample of all foods.
            - Google Trends normalization uses the
              collection window, introducing potential
              retrospective information into the analysis.
            - Model probabilities have not been
              independently calibrated.
            - Whole Foods' annual predictions and our
              12-week forecasts have different objectives.
            - Historical replay simulates streaming
              observations rather than collecting live
              Google searches.
            """
        )

    st.divider()

    # ------------------------------------
    # Pipeline monitoring
    # ------------------------------------

    st.header("From search data to predictions")

    st.markdown(
        "Historical Google Trends observations are "
        "replayed through Kafka. Two independent consumers "
        "store the raw events and generate rolling "
        "features and machine learning predictions."
    )

    st.graphviz_chart(
        """
        digraph {
            rankdir=TB;
            bgcolor="transparent";
            node [
                shape=box,
                style="rounded,filled",
                fontname="Arial",
                color="#245C46",
                fillcolor="#F1F6F3",
                fontcolor="#26332D",
                margin="0.2,0.15"
            ];
            edge [color="#245C46"];

            source [label="Google Trends"];
            producer [label="Python producer"];
            kafka [label="Kafka: food-search-observations"];
            storage [label="Storage consumer"];
            analytics [label="Analytics consumer\\nRolling features + Random Forest"];
            raw [label="PostgreSQL\\nRaw observations"];
            predictions [label="PostgreSQL\\nGrowth predictions"];
            dashboard [label="Streamlit dashboard"];

            source -> producer -> kafka;
            kafka -> storage;
            kafka -> analytics;
            storage -> raw;
            analytics -> predictions;
            raw -> dashboard;
            predictions -> dashboard;
        }
        """,
        use_container_width=True,
    )

    pipeline_summary = pd.DataFrame(
        {
            "Metric": [
                "Observations displayed" if REPLAY_MODE else "Raw observations stored",
                "Unique search terms",
                "Forecasts generated",
                "Latest eligible forecasts",
                "Latest growth alerts",
                "Latest observation",
                "Latest forecast",
            ],
            "Value": [
                f"{len(observations):,}",
                str(observations["search_term"].nunique()),
                f"{len(predictions):,}",
                str(len(latest_predictions)),
                str(alert_count),
                latest_observation.strftime("%B %d, %Y"),
                latest_date.strftime("%B %d, %Y"),
            ],
        }
    )

    st.dataframe(
        pipeline_summary,
        hide_index=True,
        use_container_width=True,
    )

    st.caption(
        "The producer replays one observation every "
        "0.05 seconds. Events are keyed by region and "
        "search term to preserve per-term ordering. "
        "PostgreSQL uniqueness constraints prevent "
        "duplicate observations and predictions."
    )


render_dashboard()

st.divider()

st.markdown(
    "Created by **Tien Le** · Duke University, "
    "Master in Interdisciplinary Data Science"
)

st.markdown(
    "[View the project on GitHub]"
    "(https://github.com/tientle/food-trend-forecasting)"
)
