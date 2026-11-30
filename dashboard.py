import sqlite3
from datetime import datetime, timezone

import streamlit as st
from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from trade_metrics import calculate_volume_by_minute

from config import (
    DATABASE_PATH,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    PRODUCT_ID,
    STORAGE_GROUP,
)

st.title("Coinbase Trade Dashboard")


@st.cache_resource
def get_kafka_admin():
    return AdminClient({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "broker.address.family": "v4",
    })


def get_consumer_lag():
    admin = get_kafka_admin()
    metadata = admin.list_topics(timeout=2)
    topic = metadata.topics.get(KAFKA_TOPIC)
    if topic is None:
        raise ValueError(f"Topic {KAFKA_TOPIC} is unavailable.")
    if topic.error is not None:
        raise KafkaException(topic.error)

    partitions = [TopicPartition(KAFKA_TOPIC, number) for number in topic.partitions]
    group = ConsumerGroupTopicPartitions(STORAGE_GROUP, partitions)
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

    return lag


@st.fragment(run_every="2s")
def show_metrics():
    database = sqlite3.connect(DATABASE_PATH)

    try:
        count, latest_time = database.execute(
            """
            SELECT COUNT(*), MAX(traded_at)
            FROM trades
            WHERE product_id = ?
            """,
            (PRODUCT_ID,),
        ).fetchone()
        rows = database.execute(
            """
            SELECT traded_at, size
            FROM trades
            WHERE product_id = ?
            """,
            (PRODUCT_ID,),
        ).fetchall()
    finally:
        database.close()

    age = None
    if latest_time is not None:
        trade_time = datetime.fromisoformat(latest_time.replace("Z", "+00:00"))
        age = max(0, (datetime.now(timezone.utc) - trade_time).total_seconds())

    count_column, age_column, lag_column = st.columns(3)
    count_column.metric(f"Unique {PRODUCT_ID} trades stored", count)
    age_column.metric(
        "Latest trade age", "—" if age is None else f"{age:,.0f} s",
        help="Time since the latest stored trade occurred. This can grow even when Kafka lag is zero.",
    )

    try:
        lag = get_consumer_lag()
    except (KafkaException, TimeoutError, ValueError) as error:
        lag_column.metric("Consumer lag", "Unavailable")
        st.warning(f"Could not read Kafka lag: {error}")
    else:
        lag_column.metric(
            "Consumer lag", lag,
            help=f"Log-end offset minus committed offset, summed across {KAFKA_TOPIC} partitions for {STORAGE_GROUP}.",
        )

    st.write("Latest captured trade time (UTC)", latest_time or "No trades stored yet")
    st.caption(f"Kafka consumer group: {STORAGE_GROUP}. Refreshes every 2 seconds.")

    volumes = calculate_volume_by_minute(rows)
    recent_minutes = sorted(volumes.items())[-20:]

    st.subheader(f"Captured {PRODUCT_ID} base-asset volume per minute")
    st.caption("Latest 20 minutes with captured trades. Times are UTC. Collection gaps may occur between points.")

    if recent_minutes:
        chart_data = {
            "Minute": [minute.isoformat() for minute, volume in recent_minutes],
            "Volume": [float(volume) for minute, volume in recent_minutes],
        }
        st.line_chart(chart_data, x="Minute", y="Volume")


show_metrics()
