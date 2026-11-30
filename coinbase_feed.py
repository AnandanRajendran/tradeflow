import json
import logging
import random
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from confluent_kafka import Producer
from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.sync.client import connect

from config import (
    COINBASE_WS_URL,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    OUTBOX_PATH,
    PRODUCT_ID,
)

from feed_health import FeedHealth

logger = logging.getLogger(__name__)
IDLE_TIMEOUT_SECONDS = 30
MAX_RECONNECT_DELAY_SECONDS = 30


def validate_trade(trade):
    """Validate the fields used by storage and analytics without losing decimal precision."""
    if not isinstance(trade, dict):
        raise ValueError("Trade must be a JSON object.")
    for field in ("product_id", "trade_id", "price", "size", "time"):
        if not isinstance(trade.get(field), str) or not trade[field].strip():
            raise ValueError(f"Trade requires a nonempty string field: {field}.")
    if trade["product_id"] != PRODUCT_ID:
        raise ValueError(f"Unexpected product: {trade['product_id']}.")

    for field in ("price", "size"):
        try:
            number = Decimal(trade[field])
        except InvalidOperation as error:
            raise ValueError(f"Invalid decimal in {field}.") from error
        if not number.is_finite() or number <= 0:
            raise ValueError(f"{field} must be finite and positive.")

    timestamp = datetime.fromisoformat(trade["time"].replace("Z", "+00:00"))
    if timestamp.tzinfo is None:
        raise ValueError("Trade time must include a timezone.")

    validated = dict(trade)
    validated["time"] = timestamp.astimezone(timezone.utc).isoformat(
        timespec="microseconds"
    ).replace("+00:00", "Z")
    return validated


class TradeOutbox:
    """Keep received trades on disk until Kafka acknowledges them."""

    def __init__(self, database):
        self.database = database
        self.in_flight = set()
        database.executescript("""
            CREATE TABLE IF NOT EXISTS pending_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bootstrap_servers TEXT NOT NULL,
                topic TEXT NOT NULL,
                product_id TEXT NOT NULL,
                trade_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                UNIQUE (bootstrap_servers, topic, product_id, trade_id)
            );
            CREATE TABLE IF NOT EXISTS rejected_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                rejected_at TEXT NOT NULL,
                reason TEXT NOT NULL,
                payload TEXT NOT NULL
            );
        """)

        self.feed_health = FeedHealth(database)

    def enqueue(self, trade):
        with self.database:
            self.database.execute(
                """
                INSERT INTO pending_trades (bootstrap_servers, topic, product_id, trade_id, payload)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (bootstrap_servers, topic, product_id, trade_id) DO NOTHING
                """,
                (KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, trade["product_id"], trade["trade_id"], json.dumps(trade)),
            )

    def reject(self, payload, reason):
        with self.database:
            self.database.execute(
                "INSERT INTO rejected_events (rejected_at, reason, payload) VALUES (?, ?, ?)",
                (datetime.now(timezone.utc).isoformat(), reason, json.dumps(payload)),
            )
        logger.warning("Quarantined invalid feed data: %s", reason)

    def pending_count(self):
        return self.database.execute("SELECT COUNT(*) FROM pending_trades").fetchone()[0]

    def send_pending(self, producer):
        # A small page bounds the number of simultaneous delivery callbacks.
        rows = self.database.execute(
            """
            SELECT id, topic, product_id, payload FROM pending_trades
            WHERE bootstrap_servers = ? ORDER BY id LIMIT 100
            """,
            (KAFKA_BOOTSTRAP_SERVERS,),
        ).fetchall()
        for row_id, topic, product_id, payload in rows:
            if row_id in self.in_flight:
                continue

            def delivered(error, record, pending_id=row_id):
                if error is None:
                    with self.database:
                        self.database.execute(
                            "DELETE FROM pending_trades WHERE id = ?", (pending_id,)
                        )
                    logger.debug("Delivered partition=%s offset=%s", record.partition(), record.offset())
                else:
                    logger.error("Kafka delivery failed, retaining outbox row %s: %s", pending_id, error)
                self.in_flight.discard(pending_id)

            self.in_flight.add(row_id)
            try:
                producer.produce(topic=topic, key=product_id, value=payload, on_delivery=delivered)
            except BufferError:
                self.in_flight.discard(row_id)
                logger.warning("Kafka client queue is full; trades remain in the outbox.")
                break


def handle_message(raw_message, outbox) -> bool:
    """Process the message and report whether it confirms feed activity."""
    try:
        message = json.loads(raw_message)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        outbox.reject(str(raw_message), str(error))
        return False

    if not isinstance(message, dict):
        outbox.reject(message, "Feed message must be a JSON object.")
        return False
    if message.get("type") == "error":
        raise RuntimeError(f"Coinbase rejected the subscription: {message}")
    if message.get("channel") == "heartbeats":
        return True
    if message.get("channel") != "market_trades":
        return False

    events = message.get("events")
    if not isinstance(events, list):
        outbox.reject(message, "Trade message requires an events list.")
        return False
    for event in events:
        if not isinstance(event, dict) or not isinstance(event.get("trades"), list):
            outbox.reject(event, "Trade event requires a trades list.")
            continue
        for trade in event["trades"]:
            try:
                validated = validate_trade(trade)
            except (ValueError, OverflowError) as error:
                outbox.reject(trade, str(error))
                continue
            outbox.enqueue(validated)
    return True


def wait_before_retry(producer, outbox, delay):
    """Keep delivering already received trades while the WebSocket reconnects."""
    deadline = time.monotonic() + delay
    while time.monotonic() < deadline:
        outbox.send_pending(producer)
        producer.poll(max(0, min(1, deadline - time.monotonic())))


def run_feed(producer, outbox):
    retry_delay = 1
    outbox.feed_health.unavailable("Connecting")
    while True:
        try:
            outbox.send_pending(producer)
            producer.poll(0)
            logger.info("Connecting to Coinbase; pending trades=%s", outbox.pending_count())
            with connect(COINBASE_WS_URL) as ws:
                for channel in ("market_trades", "heartbeats"):
                    ws.send(json.dumps({
                        "type": "subscribe",
                        "channel": channel,
                        "product_ids": [PRODUCT_ID],
                    }))
                logger.info("Subscribed to trades and heartbeats for %s", PRODUCT_ID)
                connected_at = last_message_at = time.monotonic()

                while True:
                    outbox.send_pending(producer)
                    producer.poll(0)
                    try:
                        raw_message = ws.recv(timeout=1)
                    except TimeoutError:
                        if time.monotonic() - last_message_at >= IDLE_TIMEOUT_SECONDS:
                            raise TimeoutError("Coinbase stream has been silent for 30 seconds.")
                        continue

                    last_message_at = time.monotonic()
                    if handle_message(raw_message, outbox):
                        outbox.feed_health.record_frame()
                    if last_message_at - connected_at >= 30:
                        retry_delay = 1

        except (ConnectionClosed, OSError, InvalidStatus) as error:
            if isinstance(error, InvalidStatus) and error.response.status_code not in {429, 500, 502, 503, 504}:
                raise
            outbox.feed_health.unavailable("Reconnecting")
            delay = random.uniform(retry_delay / 2, retry_delay)
            logger.warning("Feed interrupted: %s. Reconnecting in %.1fs.", error, delay)
            wait_before_retry(producer, outbox, delay)
            retry_delay = min(retry_delay * 2, MAX_RECONNECT_DELAY_SECONDS)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    with closing(sqlite3.connect(OUTBOX_PATH)) as database:
        outbox = TradeOutbox(database)
        producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "broker.address.family": "v4",
            "enable.idempotence": True,
            "acks": "all",
            "delivery.timeout.ms": 15000,
        })
        try:
            run_feed(producer, outbox)
        except KeyboardInterrupt:
            logger.info("Stopping producer.")
        finally:
            try:
                outbox.feed_health.unavailable("Stopped")
            finally:
                queued = producer.flush(timeout=20)
            logger.info("Shutdown complete; queued=%s durable_pending=%s", queued, outbox.pending_count())


if __name__ == "__main__":
    main()
