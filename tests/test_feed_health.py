import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import feed_health
from coinbase_feed import TradeOutbox
from config import PRODUCT_ID


class FeedHealthTests(unittest.TestCase):
    def test_restart_gap_overlap_and_outbox_counts(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "outbox.db"
            with patch.object(feed_health, "OUTBOX_PATH", path):
                self.assertIsNone(feed_health.read_feed_diagnostics())
                with closing(sqlite3.connect(path)) as database:
                    outbox = TradeOutbox(database)
                    start = datetime.now(timezone.utc) - timedelta(minutes=2)
                    first_frame = start + timedelta(seconds=5)
                    resumed = start + timedelta(seconds=15)
                    outbox.feed_health.unavailable("Connecting", now=start)
                    outbox.feed_health.record_frame(now=first_frame)
                    self.assertEqual(feed_health.read_feed_diagnostics().state, "No recent frames")

                    # A new process observes the last frame left by an interrupted run.
                    restarted = TradeOutbox(database)
                    restarted.feed_health.unavailable("Connecting", now=resumed)
                    restarted.feed_health.unavailable("Reconnecting", now=resumed)
                    gap = feed_health.read_feed_diagnostics(start=first_frame, end=resumed)
                    self.assertEqual(gap.state, "Reconnecting")
                    self.assertEqual(gap.interruptions, [
                        (feed_health.utc_stamp(first_frame), None, "Connecting"),
                    ])

                    restarted.feed_health.record_frame(now=resumed)
                    restarted.enqueue({"trade_id": "tracked", "product_id": PRODUCT_ID})
                    restarted.enqueue({"trade_id": "unrelated", "product_id": "OTHER"})
                    restarted.reject({}, "test quarantine")
                    summary = feed_health.read_feed_diagnostics(start=first_frame, end=resumed)
                    self.assertEqual((summary.pending, summary.rejected), (1, 1))
                    self.assertEqual(summary.interruptions, [
                        (feed_health.utc_stamp(first_frame), feed_health.utc_stamp(resumed), "Connecting"),
                    ])
                    self.assertEqual(
                        feed_health.read_feed_diagnostics(start=resumed).interruptions, []
                    )
