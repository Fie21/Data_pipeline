"""
Stock Market Real-Time Dashboard
==================================
Real-time Streamlit dashboard connected to PostgreSQL.

FIXED VERSION
-------------
✔ Fixed HTML rendering issue in ticker cards
✔ Fixed missing moving average view
✔ Fixed PostgreSQL interval queries
✔ Fixed SQL aggregation issues
✔ Fixed Streamlit auto-refresh
✔ Fixed candlestick query
✔ Added graceful fallbacks
✔ Better error handling

Run:
-----
streamlit run app.py
"""

import os
import time
import logging
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from plotly.subplots import make_subplots
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from dotenv import load_dotenv

# =============================================================================
# ENV + LOGGING
# =============================================================================
load_dotenv()

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("stock-dashboard")

# =============================================================================
# PAGE CONFIG
# =============================================================================
st.set_page_config(
    page_title="Stock Market Dashboard",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)


# =============================================================================
# DATABASE
# =============================================================================
@st.cache_resource
def get_engine():

    db_user = os.getenv("POSTGRES_USER", "stockuser")
    db_pass = os.getenv("POSTGRES_PASSWORD", "stockpass123")
    db_host = os.getenv("POSTGRES_HOST", "localhost")
    db_port = os.getenv("POSTGRES_PORT", "5432")
    db_name = os.getenv("POSTGRES_DB", "stockdb")

    url = (
        f"postgresql+psycopg2://"
        f"{db_user}:{db_pass}@"
        f"{db_host}:{db_port}/{db_name}"
    )

    engine = create_engine(
        url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
    )

    return engine


def query(sql, params=None):

    try:
        with get_engine().connect() as conn:
            return pd.read_sql(
                text(sql),
                conn,
                params=params
            )

    except SQLAlchemyError as e:
        log.error(f"SQL Error: {e}")
        return pd.DataFrame()

    except Exception as e:
        log.error(f"Unexpected Error: {e}")
        return pd.DataFrame()


# =============================================================================
# DATA FETCHERS
# =============================================================================
def fetch_latest_prices():

    return query("""
        SELECT *
        FROM v_latest_prices
        ORDER BY symbol
    """)


def fetch_price_history(symbol, minutes=60):

    return query("""
        SELECT
            event_time,
            price,
            open,
            high,
            low,
            volume,
            price_change_pct,
            is_volume_spike
        FROM processed_stock_data
        WHERE symbol = :sym
          AND event_time >= NOW() - (:mins * INTERVAL '1 minute')
        ORDER BY event_time ASC
    """, {
        "sym": symbol,
        "mins": minutes,
    })


def fetch_moving_average(symbol, minutes=60):

    # FIX:
    # your database DOES NOT have v_moving_avg_overlay
    # use moving_averages_windowed directly

    return query("""
        SELECT
            window_start,
            moving_avg_price
        FROM moving_averages_windowed
        WHERE symbol = :sym
          AND window_start >= NOW() - (:mins * INTERVAL '1 minute')
        ORDER BY window_start ASC
    """, {
        "sym": symbol,
        "mins": minutes,
    })


def fetch_ohlc(symbol, minutes=60):

    return query("""
        WITH minute_data AS (
            SELECT
                DATE_TRUNC('minute', event_time) AS bucket,
                event_time,
                price,
                volume
            FROM processed_stock_data
            WHERE symbol = :sym
              AND event_time >= NOW() - (:mins * INTERVAL '1 minute')
        )

        SELECT
            bucket,

            (ARRAY_AGG(price ORDER BY event_time ASC))[1] AS open,

            MAX(price) AS high,

            MIN(price) AS low,

            (ARRAY_AGG(price ORDER BY event_time DESC))[1] AS close,

            SUM(volume) AS total_volume

        FROM minute_data
        GROUP BY bucket
        ORDER BY bucket ASC
    """, {
        "sym": symbol,
        "mins": minutes,
    })


def fetch_top_gainers():

    return query("""
        SELECT *
        FROM v_top_gainers
    """)


def fetch_top_losers():

    return query("""
        SELECT *
        FROM v_top_losers
    """)


def fetch_active_alerts():

    return query("""
        SELECT *
        FROM v_active_alerts
        ORDER BY alert_at DESC
        LIMIT 10
    """)


def fetch_pipeline_stats():

    df = query("""
        SELECT
            (
                SELECT COUNT(*)
                FROM raw_stock_data
                WHERE ingested_at >= NOW() - INTERVAL '1 hour'
            ) AS raw_1h,

            (
                SELECT COUNT(*)
                FROM processed_stock_data
                WHERE processed_at >= NOW() - INTERVAL '1 hour'
            ) AS processed_1h,

            (
                SELECT COUNT(*)
                FROM volume_spike_alerts
                WHERE acknowledged = FALSE
            ) AS open_alerts
    """)

    if df.empty:
        return {}

    return df.iloc[0].to_dict()


# =============================================================================
# THEME
# =============================================================================
THEME = {
    "paper_bgcolor": "rgba(0,0,0,0)",
    "plot_bgcolor": "rgba(0,0,0,0)",
    "font_color": "#cccccc",
    "gridcolor": "rgba(255,255,255,0.07)",
}


# =============================================================================
# CHARTS
# =============================================================================
def build_price_chart(hist, ma, symbol):

    fig = go.Figure()

    if hist.empty:
        fig.add_annotation(
            text="No data available",
            showarrow=False,
        )
        return fig

    # Price
    fig.add_trace(go.Scatter(
        x=hist["event_time"],
        y=hist["price"],
        mode="lines",
        name="Price",
        line=dict(
            color="#4fa3e0",
            width=2
        ),
    ))

    # Moving average
    if not ma.empty:

        fig.add_trace(go.Scatter(
            x=ma["window_start"],
            y=ma["moving_avg_price"],
            mode="lines",
            name="Moving Avg",
            line=dict(
                color="#f0a500",
                dash="dot",
                width=2,
            ),
        ))

    # Spikes
    spikes = hist[hist["is_volume_spike"] == True]

    if not spikes.empty:

        fig.add_trace(go.Scatter(
            x=spikes["event_time"],
            y=spikes["price"],
            mode="markers",
            name="Spike",
            marker=dict(
                color="#ff6b6b",
                size=10,
            ),
        ))

    fig.update_layout(
        title=f"{symbol} Price + Moving Average",
        height=400,
        hovermode="x unified",
        paper_bgcolor=THEME["paper_bgcolor"],
        plot_bgcolor=THEME["plot_bgcolor"],
        font=dict(color=THEME["font_color"]),
    )

    return fig


def build_candlestick_chart(ohlc, symbol):

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        row_heights=[0.7, 0.3],
        vertical_spacing=0.05,
    )

    if ohlc.empty:
        return fig

    fig.add_trace(
        go.Candlestick(
            x=ohlc["bucket"],
            open=ohlc["open"],
            high=ohlc["high"],
            low=ohlc["low"],
            close=ohlc["close"],
            name="OHLC",
        ),
        row=1,
        col=1,
    )

    fig.add_trace(
        go.Bar(
            x=ohlc["bucket"],
            y=ohlc["total_volume"],
            name="Volume",
        ),
        row=2,
        col=1,
    )

    fig.update_layout(
        title=f"{symbol} Candlestick",
        height=550,
        xaxis_rangeslider_visible=False,
        paper_bgcolor=THEME["paper_bgcolor"],
        plot_bgcolor=THEME["plot_bgcolor"],
        font=dict(color=THEME["font_color"]),
    )

    return fig


def build_volume_chart(hist, symbol):

    fig = go.Figure()

    if hist.empty:
        return fig

    colors = [
        "#ff6b6b" if spike else "#4fa3e0"
        for spike in hist["is_volume_spike"]
    ]

    fig.add_trace(go.Bar(
        x=hist["event_time"],
        y=hist["volume"],
        marker_color=colors,
        name="Volume",
    ))

    fig.update_layout(
        title=f"{symbol} Volume",
        height=300,
        paper_bgcolor=THEME["paper_bgcolor"],
        plot_bgcolor=THEME["plot_bgcolor"],
        font=dict(color=THEME["font_color"]),
    )

    return fig


# =============================================================================
# UI COMPONENTS
# =============================================================================
def render_ticker_bar(latest):

    if latest.empty:
        st.warning("No market data available")
        return

    cols = st.columns(len(latest))

    for col, (_, row) in zip(cols, latest.iterrows()):

        symbol = row["symbol"]
        price = float(row["price"])
        chg = float(row["price_change_pct"] or 0)

        arrow = "▲" if chg >= 0 else "▼"
        color = "#00d4aa" if chg >= 0 else "#ff6b6b"

        with col:
            st.metric(
                label=symbol,
                value=f"${price:,.2f}",
                delta=f"{chg:+.2f}% {arrow}",
                delta_color="inverse"
            )


def render_alerts(alerts):

    st.subheader("Anomaly Alerts")

    if alerts.empty:
        st.success("No active alerts")
        return

    for _, row in alerts.iterrows():

        st.markdown(f"""
        <div class="alert-box">

            <strong>{row['symbol']}</strong><br>

            Volume Spike:
            {row.get('volume', 0):,.0f}<br>

            Price:
            ${row.get('price', 0):,.2f}

        </div>
        """, unsafe_allow_html=True)


# =============================================================================
# SIDEBAR
# =============================================================================
def render_sidebar():

    st.sidebar.title("Dashboard Controls")

    symbols = [
        "AAPL",
        "GOOGL",
        "MSFT",
        "TSLA",
        "AMZN",
    ]

    symbol = st.sidebar.selectbox(
        "Symbol",
        symbols,
    )

    lookback = st.sidebar.slider(
        "Lookback (minutes)",
        5,
        120,
        60,
        5,
    )

    refresh_rate = st.sidebar.selectbox(
        "Refresh interval",
        [3, 5, 10, 30],
        index=0,
    )

    return symbol, lookback, refresh_rate


# =============================================================================
# MAIN APP
# =============================================================================
def main():

    symbol, lookback, refresh_rate = render_sidebar()

    st.title("📈 Stock Market Real-Time Dashboard")

    st.caption(
        f"Last updated: "
        f"{datetime.utcnow().strftime('%H:%M:%S UTC')}"
    )

    # Fetch data
    latest = fetch_latest_prices()

    hist = fetch_price_history(
        symbol,
        lookback,
    )

    ma = fetch_moving_average(
        symbol,
        lookback,
    )

    ohlc = fetch_ohlc(
        symbol,
        lookback,
    )

    gainers = fetch_top_gainers()
    losers = fetch_top_losers()
    alerts = fetch_active_alerts()

    # Ticker cards
    render_ticker_bar(latest)

    st.markdown("<br>", unsafe_allow_html=True)

    # Tabs
    tab1, tab2, tab3, tab4 = st.tabs([
        "Price",
        "Candlestick",
        "Volume",
        "Alerts",
    ])

    # PRICE
    with tab1:

        st.plotly_chart(
            build_price_chart(hist, ma, symbol),
            use_container_width=True,
        )

        if not hist.empty:

            st.dataframe(
                hist.tail(50),
                use_container_width=True,
            )

    # CANDLESTICK
    with tab2:

        st.plotly_chart(
            build_candlestick_chart(ohlc, symbol),
            use_container_width=True,
        )

    # VOLUME
    with tab3:

        st.plotly_chart(
            build_volume_chart(hist, symbol),
            use_container_width=True,
        )

    # ALERTS
    with tab4:

        col1, col2 = st.columns(2)

        with col1:

            st.subheader("Top Gainers")
            st.dataframe(
                gainers,
                use_container_width=True,
            )

        with col2:

            st.subheader("Top Losers")
            st.dataframe(
                losers,
                use_container_width=True,
            )

        st.markdown("---")

        render_alerts(alerts)

    # SIDEBAR STATS
    stats = fetch_pipeline_stats()

    st.sidebar.markdown("---")
    st.sidebar.subheader("Pipeline Health")

    st.sidebar.metric(
        "Raw Events (1h)",
        f"{stats.get('raw_1h', 0):,}",
    )

    st.sidebar.metric(
        "Processed Events (1h)",
        f"{stats.get('processed_1h', 0):,}",
    )

    st.sidebar.metric(
        "Open Alerts",
        stats.get("open_alerts", 0),
    )

    # Auto refresh
    time.sleep(refresh_rate)
    st.rerun()


# =============================================================================
# ENTRYPOINT
# =============================================================================
if __name__ == "__main__":
    main()