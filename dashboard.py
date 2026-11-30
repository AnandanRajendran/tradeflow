import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import altair as alt
import streamlit as st
from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from feed_health import read_feed_diagnostics
from trade_metrics import sqlite_volumes

from config import (
    DATABASE_PATH,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    PRODUCT_ID,
    STORAGE_GROUP,
    TRADE_API_URL,
    TRADE_STORAGE,
)

st.title("Coinbase Trade Dashboard")


@st.cache_resource
def get_kafka_admin():
    return AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "broker.address.family": "v4",
    })


def get_kafka_progress():
    admin = get_kafka_admin()
    metadata = admin.list_topics(timeout=2)
    topic = metadata.topics.get(KAFKA_TOPIC)
    if topic is None:
        raise ValueError(f"Topic {KAFKA_TOPIC} is unavailable.")
    if topic.error is not None:
        raise KafkaException(topic.error)

    partitions = [TopicPartition(KAFKA_TOPIC, number) for number in topic.partitions]
    group = ConsumerGroupTopicPartitions(STORAGE_GROUP, partitions)
    members = admin.describe_consumer_groups([STORAGE_GROUP], request_timeout=2)[STORAGE_GROUP]
    committed = admin.list_consumer_group_offsets(
        [group], request_timeout=2
    )[STORAGE_GROUP].result(timeout=3)

    end_offsets = admin.list_offsets(
        {partition: OffsetSpec.latest() for partition in partitions},
        request_timeout=2,
    )

    lag = 0
    for partition in committed.topic_partitions:
        if partition.error is not None:
            raise KafkaException(partition.error)
        if partition.offset < 0:
            raise ValueError("The storage group has no committed offset yet.")
        end = end_offsets[
            TopicPartition(partition.topic, partition.partition)
        ].result(timeout=3).offset
        if partition.offset > end:
            raise ValueError("A committed offset is beyond the current log end.")
        lag += end - partition.offset

    try:
        active_consumers = len(members.result(timeout=3).members)
    except (KafkaException, TimeoutError):
        active_consumers = "Unavailable"
    return lag, active_consumers


def fetch_candles(start, end):
    params = urlencode({
        "product_id": PRODUCT_ID,
        "start": start.isoformat(),
        "end": end.isoformat(),
    })
    with urlopen(f"{TRADE_API_URL}/api/candles?{params}", timeout=5) as response:
        return json.load(response)


def show_overview(count, latest_time, count_label):
    age = None
    if latest_time is not None:
        latest_time = latest_time.astimezone(timezone.utc)
        age = max(0, (datetime.now(timezone.utc) - latest_time).total_seconds())

    count_column, age_column = st.columns(2)
    count_column.metric(count_label, count)
    age_column.metric(
        "Latest trade age", "—" if age is None else f"{age:,.0f} s",
        help="Time since the latest stored trade occurred. This can grow even when Kafka lag is zero.",
    )

    st.write("Latest captured trade time (UTC)", latest_time.isoformat() if latest_time else "No trades stored yet")


def show_pipeline_health(*, start=None, end=None):
    st.subheader("Pipeline health")
    try:
        diagnostics = read_feed_diagnostics(start=start, end=end)
    except sqlite3.Error:
        diagnostics = None
        st.warning("Could not read the producer outbox. The next refresh will retry.")

    feed_state = diagnostics.state if diagnostics else "Unavailable"
    st.markdown(f"**Coinbase feed** · {feed_state}")
    pending, rejected, lag_column, consumers = st.columns(4)
    pending.metric(
        "Outbox pending", diagnostics.pending if diagnostics else "—",
        help="Unacknowledged trades for the configured broker, topic, and product.",
    )
    rejected.metric(
        "Rejected events", diagnostics.rejected if diagnostics else "—",
        help="All quarantined events in this producer outbox.",
    )
    if diagnostics and diagnostics.last_frame_at:
        st.caption(f"Last recorded Coinbase frame (UTC) · {diagnostics.last_frame_at.isoformat()}")

    try:
        lag, active_consumers = get_kafka_progress()
    except (KafkaException, TimeoutError, ValueError) as error:
        get_kafka_admin.clear()
        lag, active_consumers = "Unavailable", "Unavailable"
        st.warning(f"Could not read Kafka progress: {error}")

    lag_column.metric("Consumer lag", lag, help="Log-end offset minus committed offset across partitions.")
    consumers.metric("Active consumers", active_consumers, help=f"Consumer group {STORAGE_GROUP}.")
    if isinstance(lag, int) and lag > 0 and active_consumers == 0:
        st.warning("Kafka has unread trades and the storage group has no active consumers.")

    if diagnostics and diagnostics.interruptions:
        with st.expander("Recent Coinbase coverage gaps"):
            interval_scope = " overlapping the chart range" if start else ""
            st.caption(
                f"Up to 10 recorded interruptions{interval_scope}. "
                "Coverage during these intervals is uncertain."
            )
            st.dataframe([
                {"From (UTC)": start_at, "Until (UTC)": end_at or "Ongoing", "Observed state": reason}
                for start_at, end_at, reason in diagnostics.interruptions
            ], hide_index=True)


def show_price_and_volume(candles):
    st.subheader(f"{PRODUCT_ID} price")
    if not candles:
        st.info("No captured trades in this UTC range.")
        return

    data = alt.Data(values=[
        {
            "Minute": candle["minute"],
            **{field: float(candle[field]) for field in ("open", "high", "low", "close", "volume")},
        }
        for candle in candles
    ])
    minute = alt.X("Minute:T", title="Trade minute (UTC)", scale=alt.Scale(type="utc"))
    tooltip = [
        alt.Tooltip("Minute:N", title="Trade minute (UTC)"),
        *(alt.Tooltip(f"{field}:Q", title=field.title()) for field in ("open", "high", "low", "close")),
    ]
    prices = alt.Chart(data).encode(x=minute, tooltip=tooltip)
    wick = prices.mark_rule(color="#64748b").encode(
        y=alt.Y("low:Q", title="Price", scale=alt.Scale(zero=False)), y2="high:Q",
    )
    color = alt.condition("datum.close >= datum.open", alt.value("#00856a"), alt.value("#c44e52"))
    body = prices.mark_bar(size=5).encode(y="open:Q", y2="close:Q", color=color)
    flat = prices.transform_filter("datum.open === datum.close").mark_tick(
        orient="horizontal", size=6,
    ).encode(y="close:Q", color=color)
    st.altair_chart(wick + body + flat, width="stretch")

    st.subheader("Base-asset volume")
    volume = alt.Chart(data).mark_line(point=True).encode(
        x=minute,
        y=alt.Y("volume:Q", title="Volume"),
        tooltip=[alt.Tooltip("Minute:N", title="Trade minute (UTC)"), "volume:Q"],
    )
    st.altair_chart(volume, width="stretch")
    st.caption("Only minutes with captured trades are shown.")


def show_postgres_dashboard():
    live = st.radio("View", ["Live", "Historical"], horizontal=True) == "Live"
    window = st.selectbox("Time range", [15, 60, 240, 1440], index=1, format_func={
        15: "15 minutes", 60: "1 hour", 240: "4 hours", 1440: "24 hours",
    }.get)
    duration = timedelta(minutes=window)
    historical_start = None
    if not live:
        initial = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        date_column, time_column = st.columns(2)
        date = date_column.date_input(
            "Start date (UTC)", initial.date(), key="history_date", required=True,
        )
        time = time_column.time_input(
            "Start time (UTC)", initial.time(), key="history_time", step=60, required=True,
        )
        historical_start = datetime.combine(date, time, tzinfo=timezone.utc)

    @st.fragment(run_every="2s" if live else None)
    def show_range():
        if live:
            end = datetime.now(timezone.utc).replace(second=0, microsecond=0) + timedelta(minutes=1)
            start = end - duration
        else:
            start = historical_start
            end = start + duration

        st.caption(f"{start:%Y-%m-%d %H:%M} to {end:%Y-%m-%d %H:%M} UTC")
        try:
            result = fetch_candles(start, end)
        except (URLError, TimeoutError, ValueError):
            st.error(f"Could not load trades from the API at {TRADE_API_URL}. Check the API and PostgreSQL.")
            show_pipeline_health(start=start, end=end)
            return

        latest_time = result["latest_trade_at"]
        show_overview(
            result["trade_count"],
            datetime.fromisoformat(latest_time) if latest_time else None,
            f"Unique {PRODUCT_ID} trades in range",
        )
        show_pipeline_health(start=start, end=end)
        show_price_and_volume(result["candles"])

    show_range()


@st.fragment(run_every="2s")
def show_sqlite_dashboard():
    try:
        with closing(sqlite3.connect(DATABASE_PATH)) as database:
            count, latest_time = database.execute(
                "SELECT COUNT(*), MAX(traded_at) FROM trades WHERE product_id = ?",
                (PRODUCT_ID,),
            ).fetchone()
            recent_minutes = sorted(sqlite_volumes(database, PRODUCT_ID))[-20:]
    except sqlite3.Error as error:
        st.error(f"Could not read trades from SQLite: {error}")
        show_pipeline_health()
        return

    show_overview(
        count,
        datetime.fromisoformat(latest_time) if latest_time else None,
        f"Unique {PRODUCT_ID} trades stored",
    )
    show_pipeline_health()
    st.subheader(f"Captured {PRODUCT_ID} base-asset volume per minute")
    st.caption("Latest 20 minutes with captured trades. Times are UTC. Collection gaps may occur between points.")
    if recent_minutes:
        chart_data = {
            "Minute": [minute.isoformat() for minute, volume in recent_minutes],
            "Volume": [float(volume) for minute, volume in recent_minutes],
        }
        st.line_chart(chart_data, x="Minute", y="Volume")


if TRADE_STORAGE == "postgres":
    show_postgres_dashboard()
else:
    show_sqlite_dashboard()
