import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

import trade_consumer
from trade_consumer import initialize_database, process_record


class TradeStorageTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.database_path = Path(self.directory.name) / "trades.db"
        self.database = sqlite3.connect(self.database_path)
        self.addCleanup(self.database.close)
        initialize_database(self.database)
        self.consumer = Mock()
        self.trade = {
            "product_id": "BTC-USD",
            "trade_id": "trade-1",
            "price": "65000.01",
            "size": "0.00000003",
            "time": "2026-11-18T07:15:59.999999Z",
        }
        self.record = Mock()
        self.record.value.return_value = json.dumps(self.trade).encode("utf-8")

    def test_duplicate_replay_preserves_one_row_and_exact_values(self):
        process_record(self.database, self.consumer, self.record)
        process_record(self.database, self.consumer, self.record)

        rows = self.database.execute(
            "SELECT product_id, trade_id, price, size, traded_at FROM trades"
        ).fetchall()
        self.assertEqual(rows, [(
            "BTC-USD", "trade-1", "65000.01", "0.00000003",
            "2026-11-18T07:15:59.999999Z",
        )])
        self.assertEqual(self.consumer.commit.call_count, 2)

    def test_trade_is_committed_to_database_before_kafka_commit(self):
        def check_durable_row(*, message, asynchronous):
            self.assertIs(message, self.record)
            self.assertFalse(asynchronous)
            # A separate connection sees only committed writes.
            with closing(sqlite3.connect(self.database_path)) as observer:
                row = observer.execute(
                    "SELECT trade_id FROM trades"
                ).fetchone()
            self.assertEqual(row, ("trade-1",))

        self.consumer.commit.side_effect = check_durable_row

        process_record(self.database, self.consumer, self.record)

        self.consumer.commit.assert_called_once_with(
            message=self.record, asynchronous=False
        )

    def test_insert_failure_leaves_kafka_offset_uncommitted(self):
        self.database.execute("""
            CREATE TRIGGER reject_trade BEFORE INSERT ON trades
            BEGIN
                SELECT RAISE(ABORT, 'storage rejected trade');
            END
        """)

        with self.assertRaisesRegex(sqlite3.IntegrityError, "storage rejected trade"):
            process_record(self.database, self.consumer, self.record)

        self.consumer.commit.assert_not_called()
        self.assertEqual(self.database.execute("SELECT COUNT(*) FROM trades").fetchone()[0], 0)

    def test_database_commit_failure_rolls_back_and_leaves_kafka_uncommitted(self):
        self.database.execute("PRAGMA foreign_keys = ON")
        self.database.executescript("""
            CREATE TABLE allowed_products (product_id TEXT PRIMARY KEY);
            CREATE TABLE product_checks (
                product_id TEXT REFERENCES allowed_products(product_id)
                DEFERRABLE INITIALLY DEFERRED
            );
            CREATE TRIGGER validate_product AFTER INSERT ON trades
            BEGIN
                INSERT INTO product_checks VALUES (NEW.product_id);
            END;
        """)

        # The deferred constraint fails when the transaction commits, after INSERT.
        with self.assertRaisesRegex(sqlite3.IntegrityError, "FOREIGN KEY"):
            process_record(self.database, self.consumer, self.record)

        self.consumer.commit.assert_not_called()
        self.assertEqual(self.database.execute("SELECT COUNT(*) FROM trades").fetchone()[0], 0)
        self.assertFalse(self.database.in_transaction)

    def test_replay_after_kafka_commit_failure_keeps_one_trade(self):
        self.consumer.commit.side_effect = RuntimeError("Kafka unavailable")

        with self.assertRaisesRegex(RuntimeError, "Kafka unavailable"):
            process_record(self.database, self.consumer, self.record)

        self.consumer.commit.side_effect = None
        process_record(self.database, self.consumer, self.record)

        self.assertEqual(self.database.execute("SELECT COUNT(*) FROM trades").fetchone()[0], 1)


class ConsumerImportTests(unittest.TestCase):
    def test_import_opens_no_database_or_kafka_consumer(self):
        project_dir = Path(__file__).resolve().parents[1]
        result = subprocess.run(
            [sys.executable, "-c", """
from unittest.mock import patch
with (
    patch('sqlite3.connect') as database,
    patch('psycopg.connect') as postgres,
    patch('confluent_kafka.Consumer') as consumer,
):
    import trade_consumer
    database.assert_not_called()
    postgres.assert_not_called()
    consumer.assert_not_called()
"""],
            cwd=project_dir,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


class ConsumerMainTests(unittest.TestCase):
    def test_main_stores_polled_trade_and_closes_consumer_on_interrupt(self):
        trade = {
            "product_id": "BTC-USD",
            "trade_id": "main-trade",
            "price": "65000.01",
            "size": "0.1",
            "time": "2026-11-18T07:15:00Z",
        }
        record = Mock()
        record.error.return_value = None
        record.value.return_value = json.dumps(trade).encode("utf-8")
        consumer = Mock()
        consumer.poll.side_effect = [None, record, KeyboardInterrupt]

        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "trades.db"
            with (
                patch.object(trade_consumer, "DATABASE_PATH", database_path),
                patch.object(trade_consumer, "TRADE_STORAGE", "sqlite"),
                patch.object(trade_consumer, "Consumer", return_value=consumer),
                patch("builtins.print"),
            ):
                trade_consumer.main()

            with closing(sqlite3.connect(database_path)) as database:
                self.assertEqual(
                    database.execute("SELECT trade_id FROM trades").fetchall(),
                    [("main-trade",)],
                )

        consumer.subscribe.assert_called_once_with([trade_consumer.KAFKA_TOPIC])
        consumer.commit.assert_called_once_with(message=record, asynchronous=False)
        consumer.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
