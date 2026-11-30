"""Persist Coinbase feed observations alongside the durable producer outbox."""

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from time import monotonic

from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, OUTBOX_PATH, PRODUCT_ID

FRAME_PUBLISH_SECONDS = 5
FRAME_STALE_SECONDS = 35


def destination():
    return KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, PRODUCT_ID


def utc_stamp(value):
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


class FeedHealth:
    def __init__(self, database):
        self.database = database
        self.next_publish = 0
        database.executescript("""
            CREATE TABLE IF NOT EXISTS feed_status (
                broker TEXT NOT NULL, topic TEXT NOT NULL, product_id TEXT NOT NULL,
                state TEXT NOT NULL, last_frame_at TEXT,
                PRIMARY KEY (broker, topic, product_id)
            );
            CREATE TABLE IF NOT EXISTS feed_interruptions (
                id INTEGER PRIMARY KEY,
                broker TEXT NOT NULL, topic TEXT NOT NULL, product_id TEXT NOT NULL,
                started_at TEXT NOT NULL, ended_at TEXT, reason TEXT NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS one_open_feed_interruption
                ON feed_interruptions (broker, topic, product_id) WHERE ended_at IS NULL;
            CREATE INDEX IF NOT EXISTS feed_interruptions_by_start
                ON feed_interruptions (broker, topic, product_id, started_at);
        """)

    def unavailable(self, state, *, now=None):
        self.next_publish = 0
        when = utc_stamp(now if now is not None else datetime.now(timezone.utc))
        key = destination()
        with self.database:
            self.database.execute("""
                INSERT INTO feed_interruptions (broker, topic, product_id, started_at, reason)
                VALUES (?, ?, ?, COALESCE((
                    SELECT last_frame_at FROM feed_status
                    WHERE (broker, topic, product_id) = (?, ?, ?) AND state = 'Receiving'
                ), ?), ?)
                ON CONFLICT (broker, topic, product_id) WHERE ended_at IS NULL DO NOTHING
                """, (*key, *key, when, state))
            self.database.execute("""
                INSERT INTO feed_status (broker, topic, product_id, state)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (broker, topic, product_id) DO UPDATE SET state = excluded.state
                """, (*key, state))

    def record_frame(self, *, now=None):
        tick = monotonic()
        if tick < self.next_publish:
            return
        when = utc_stamp(now if now is not None else datetime.now(timezone.utc))
        key = destination()
        with self.database:
            self.database.execute("""
                INSERT INTO feed_status (broker, topic, product_id, state, last_frame_at)
                VALUES (?, ?, ?, 'Receiving', ?)
                ON CONFLICT (broker, topic, product_id) DO UPDATE SET
                    state = excluded.state, last_frame_at = excluded.last_frame_at
                """, (*key, when))
            self.database.execute("""
                UPDATE feed_interruptions SET ended_at = ?
                WHERE (broker, topic, product_id) = (?, ?, ?) AND ended_at IS NULL
                """, (when, *key))
        self.next_publish = tick + FRAME_PUBLISH_SECONDS


@dataclass(frozen=True)
class FeedDiagnostics:
    pending: int
    rejected: int
    state: str
    last_frame_at: datetime | None
    interruptions: list[tuple[str, str | None, str]]


def read_feed_diagnostics(*, start=None, end=None):
    if not OUTBOX_PATH.is_file():
        return None
    with closing(sqlite3.connect(OUTBOX_PATH.as_uri() + "?mode=ro", uri=True, timeout=0.5)) as database:
        database.execute("BEGIN")
        pending = database.execute("""
            SELECT COUNT(*) FROM pending_trades
            WHERE (bootstrap_servers, topic, product_id) = (?, ?, ?)
            """, destination()).fetchone()[0]
        rejected = database.execute("SELECT COUNT(*) FROM rejected_events").fetchone()[0]
        if not database.execute(
            "SELECT 1 FROM sqlite_schema WHERE name = 'feed_status' AND type = 'table'"
        ).fetchone():
            return FeedDiagnostics(pending, rejected, "Not recorded", None, [])

        state, last_frame = database.execute("""
            SELECT state, last_frame_at FROM feed_status
            WHERE (broker, topic, product_id) = (?, ?, ?)
            """, destination()).fetchone() or ("Not recorded", None)
        interruptions = database.execute("""
            SELECT started_at, ended_at, reason FROM feed_interruptions
            WHERE (broker, topic, product_id) = (?, ?, ?)
              AND started_at < COALESCE(?, '9999')
              AND (ended_at IS NULL OR ended_at > COALESCE(?, '0000'))
            ORDER BY started_at DESC, id DESC
            LIMIT 10
            """, (
                *destination(), utc_stamp(end) if end else None, utc_stamp(start) if start else None,
            )).fetchall()

    last_frame_at = datetime.fromisoformat(last_frame) if last_frame else None
    if state == "Receiving" and (
        datetime.now(timezone.utc) - last_frame_at
    ).total_seconds() > FRAME_STALE_SECONDS:
        state = "No recent frames"
    return FeedDiagnostics(pending, rejected, state, last_frame_at, interruptions)
