import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import coinbase_feed
from coinbase_feed import TradeOutbox, handle_message, run_feed, validate_trade


class ProducerReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "outbox.db"
        self.database = sqlite3.connect(self.path)
        self.addCleanup(self.database.close)
        self.outbox = TradeOutbox(self.database)
        self.producer = Mock()
        self.trade = {
            "product_id": "BTC-USD",
            "trade_id": "trade-1",
            "price": "65000.01",
            "size": "0.00000003",
            "time": "2026-11-18T07:15:59.999999Z",
            "side": "BUY",
        }
        product_patch = patch.object(coinbase_feed, "PRODUCT_ID", "BTC-USD")
        product_patch.start()
        self.addCleanup(product_patch.stop)

    def test_valid_trade_preserves_decimal_strings_and_normalizes_utc_time(self):
        self.trade["time"] = "2026-11-18T12:45:59.999999+05:30"
        validated = validate_trade(self.trade)
        self.assertEqual(validated["time"], "2026-11-18T07:15:59.999999Z")
        self.assertEqual(validated["size"], "0.00000003")
        self.assertEqual(validated["price"], "65000.01")
        self.assertEqual(self.trade["time"], "2026-11-18T12:45:59.999999+05:30")

    def test_invalid_trade_fields_are_rejected(self):
        for field, value in (
            ("size", "NaN"), ("price", "Infinity"), ("size", "-1"),
            ("size", "0"), ("price", "invalid"), ("price", 65000.1),
            ("time", "2026-11-18T07:15:00"), ("time", "invalid"),
            ("trade_id", ""), ("product_id", "ETH-USD"),
        ):
            with self.subTest(field=field, value=value):
                with self.assertRaises(ValueError):
                    validate_trade({**self.trade, field: value})

    def test_bad_trade_is_quarantined_while_valid_neighbor_is_persisted(self):
        message = {
            "channel": "market_trades",
            "events": [{"trades": [{**self.trade, "size": "NaN"}, self.trade]}],
        }
        with self.assertLogs("coinbase_feed", level="WARNING"):
            handle_message(json.dumps(message), self.outbox)
        self.assertEqual(self.outbox.pending_count(), 1)
        reason, payload = self.database.execute(
            "SELECT reason, payload FROM rejected_events"
        ).fetchone()
        self.assertIn("finite and positive", reason)
        self.assertEqual(json.loads(payload)["size"], "NaN")

    def test_malformed_json_and_batch_shapes_are_quarantined(self):
        payloads = ['{', '[]', '{"channel":"market_trades"}',
                    '{"channel":"market_trades","events":[null]}']
        with self.assertLogs("coinbase_feed", level="WARNING"):
            for payload in payloads:
                handle_message(payload, self.outbox)
        self.assertEqual(self.outbox.pending_count(), 0)
        self.assertEqual(self.database.execute("SELECT COUNT(*) FROM rejected_events").fetchone()[0], 4)

    def test_heartbeats_do_not_become_trades(self):
        handle_message('{"channel":"heartbeats","events":[]}', self.outbox)
        self.assertEqual(self.outbox.pending_count(), 0)
        self.assertEqual(self.database.execute("SELECT COUNT(*) FROM rejected_events").fetchone()[0], 0)

    def test_subscription_error_stops_instead_of_retrying_bad_configuration(self):
        with self.assertRaisesRegex(RuntimeError, "rejected the subscription"):
            handle_message('{"type":"error","message":"invalid product"}', self.outbox)

    def test_enqueue_is_durable_before_kafka_and_repeated_pending_trade_is_unique(self):
        self.outbox.enqueue(self.trade)
        self.outbox.enqueue(self.trade)
        with closing(sqlite3.connect(self.path)) as observer:
            self.assertEqual(observer.execute("SELECT COUNT(*) FROM pending_trades").fetchone()[0], 1)
        self.outbox.send_pending(self.producer)
        self.outbox.send_pending(self.producer)
        self.producer.produce.assert_called_once()
        self.assertEqual(self.outbox.pending_count(), 1)

    def test_only_successful_acknowledgement_removes_pending_trade(self):
        self.outbox.enqueue(self.trade)
        self.outbox.send_pending(self.producer)
        callback = self.producer.produce.call_args.kwargs["on_delivery"]
        with self.assertLogs("coinbase_feed", level="ERROR"):
            callback("broker unavailable", Mock())
        self.assertEqual(self.outbox.pending_count(), 1)
        self.outbox.send_pending(self.producer)
        self.assertEqual(self.producer.produce.call_count, 2)
        self.producer.produce.call_args.kwargs["on_delivery"](None, Mock())
        self.assertEqual(self.outbox.pending_count(), 0)

    def test_pending_trade_replays_after_outbox_is_reopened(self):
        self.outbox.enqueue(self.trade)
        self.outbox.send_pending(self.producer)
        self.database.close()
        with closing(sqlite3.connect(self.path)) as database:
            reopened = TradeOutbox(database)
            restarted_producer = Mock()
            reopened.send_pending(restarted_producer)
            payload = restarted_producer.produce.call_args.kwargs["value"]
            self.assertEqual(json.loads(payload), self.trade)
            restarted_producer.produce.call_args.kwargs["on_delivery"](None, Mock())
            self.assertEqual(reopened.pending_count(), 0)

    def test_batch_callbacks_remove_only_their_own_trade(self):
        self.outbox.enqueue(self.trade)
        self.outbox.enqueue({**self.trade, "trade_id": "trade-2"})
        self.outbox.send_pending(self.producer)
        callbacks = [call.kwargs["on_delivery"] for call in self.producer.produce.call_args_list]
        callbacks[1](None, Mock())
        self.assertEqual(
            self.database.execute("SELECT trade_id FROM pending_trades").fetchall(),
            [("trade-1",)],
        )
        callbacks[0](None, Mock())
        self.assertEqual(self.outbox.pending_count(), 0)

    def test_full_client_queue_retains_trade_for_later_retry(self):
        self.outbox.enqueue(self.trade)
        self.producer.produce.side_effect = BufferError("queue full")
        with self.assertLogs("coinbase_feed", level="WARNING"):
            self.outbox.send_pending(self.producer)
        self.assertEqual(self.outbox.pending_count(), 1)
        self.assertEqual(self.outbox.in_flight, set())
        self.producer.produce.side_effect = None
        self.outbox.send_pending(self.producer)
        self.producer.produce.call_args.kwargs["on_delivery"](None, Mock())
        self.assertEqual(self.outbox.pending_count(), 0)


    def test_broker_switch_preserves_pending_trade_for_original_destination(self):
        with patch.object(coinbase_feed, "KAFKA_BOOTSTRAP_SERVERS", "old-broker:9092"):
            self.outbox.enqueue(self.trade)
        with patch.object(coinbase_feed, "KAFKA_BOOTSTRAP_SERVERS", "new-broker:9092"):
            self.outbox.enqueue({**self.trade, "trade_id": "trade-2"})
            self.outbox.send_pending(self.producer)
            payload = self.producer.produce.call_args.kwargs["value"]
            self.assertEqual(json.loads(payload)["trade_id"], "trade-2")
            self.producer.produce.call_args.kwargs["on_delivery"](None, Mock())
        self.assertEqual(self.outbox.pending_count(), 1)
        with patch.object(coinbase_feed, "KAFKA_BOOTSTRAP_SERVERS", "old-broker:9092"):
            self.outbox.send_pending(self.producer)
            payload = self.producer.produce.call_args.kwargs["value"]
            self.assertEqual(json.loads(payload)["trade_id"], "trade-1")


class FeedConnectionTests(unittest.TestCase):
    def test_every_connection_subscribes_to_both_channels(self):
        socket = MagicMock()
        socket.recv.side_effect = KeyboardInterrupt
        connection = MagicMock()
        connection.__enter__.return_value = socket
        with patch.object(coinbase_feed, "connect", return_value=connection):
            with self.assertRaises(KeyboardInterrupt):
                run_feed(Mock(), Mock())
        subscriptions = [json.loads(call.args[0]) for call in socket.send.call_args_list]
        self.assertEqual([item["channel"] for item in subscriptions], ["market_trades", "heartbeats"])

    def test_reconnect_backoff_increases_and_is_capped(self):
        with (
            patch.object(coinbase_feed, "connect", side_effect=[OSError("offline")] * 7 + [KeyboardInterrupt]),
            patch.object(coinbase_feed.random, "uniform", side_effect=lambda lower, upper: upper),
            patch.object(coinbase_feed, "wait_before_retry") as wait,
            self.assertLogs("coinbase_feed", level="WARNING"),
        ):
            with self.assertRaises(KeyboardInterrupt):
                run_feed(Mock(), Mock())
        self.assertEqual([call.args[2] for call in wait.call_args_list], [1, 2, 4, 8, 16, 30, 30])

    def test_silent_connection_triggers_reconnect(self):
        socket = MagicMock()
        socket.recv.side_effect = TimeoutError
        connection = MagicMock()
        connection.__enter__.return_value = socket
        with (
            patch.object(coinbase_feed, "connect", return_value=connection),
            patch.object(coinbase_feed.time, "monotonic", side_effect=[0, 31]),
            patch.object(coinbase_feed, "wait_before_retry", side_effect=KeyboardInterrupt) as wait,
            self.assertLogs("coinbase_feed", level="WARNING"),
        ):
            with self.assertRaises(KeyboardInterrupt):
                run_feed(Mock(), Mock())
        wait.assert_called_once()

    def test_temporary_http_error_retries_and_permanent_http_error_stops(self):
        for status_code in (503, 401):
            with self.subTest(status_code=status_code):
                error = coinbase_feed.InvalidStatus(SimpleNamespace(status_code=status_code, reason_phrase="test"))
                with (
                    patch.object(coinbase_feed, "connect", side_effect=error),
                    patch.object(coinbase_feed, "wait_before_retry", side_effect=KeyboardInterrupt) as wait,
                ):
                    if status_code == 503:
                        with self.assertLogs("coinbase_feed", level="WARNING"):
                            with self.assertRaises(KeyboardInterrupt):
                                run_feed(Mock(), Mock())
                        wait.assert_called_once()
                    else:
                        with self.assertRaises(coinbase_feed.InvalidStatus):
                            run_feed(Mock(), Mock())
                        wait.assert_not_called()

    def test_import_starts_no_producer_database_or_websocket(self):
        result = subprocess.run(
            [sys.executable, "-c", """
from unittest.mock import patch
with patch('sqlite3.connect') as database, patch('confluent_kafka.Producer') as producer, patch('websockets.sync.client.connect') as websocket:
    import coinbase_feed
    database.assert_not_called()
    producer.assert_not_called()
    websocket.assert_not_called()
"""],
            cwd=Path(__file__).resolve().parents[1], capture_output=True,
            text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
