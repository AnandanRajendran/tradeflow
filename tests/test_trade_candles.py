import json
import os
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock

from trade_consumer import process_record
from trade_metrics import MinuteCandle, postgres_candles
from trade_storage import connect_postgres


@unittest.skipUnless(
    os.getenv("TRADEFLOW_TEST_POSTGRES") == "1",
    "set TRADEFLOW_TEST_POSTGRES=1 to run against migrated PostgreSQL",
)
class TradeCandleTests(unittest.TestCase):
    def setUp(self):
        self.database = connect_postgres()
        self.addCleanup(self.database.close)
        self.database.execute("CREATE TEMP TABLE trades (LIKE public.trades INCLUDING ALL)")
        self.database.commit()
        self.consumer = Mock()

    def store_trade(self, trade_id, timestamp, price, size, product="BTC-USD"):
        record = Mock()
        record.value.return_value = json.dumps({
            "product_id": product,
            "trade_id": trade_id,
            "price": price,
            "size": size,
            "time": timestamp,
        }).encode()
        process_record(self.database, self.consumer, record, postgres=True)

    def test_event_order_ties_replay_and_late_trades(self):
        first_minute = datetime(2026, 11, 18, 7, 15, tzinfo=timezone.utc)
        next_minute = datetime(2026, 11, 18, 7, 16, tzinfo=timezone.utc)
        next_candle = MinuteCandle(
            next_minute, Decimal("112"), Decimal("112"), Decimal("112"), Decimal("112"),
            Decimal("0.00000002"), 1,
        )
        self.assertEqual(postgres_candles(self.database, "BTC-USD"), [])
        self.store_trade("40", "2026-11-18T07:15:50Z", "104", "0.5")
        self.store_trade("2", "2026-11-18T07:15:10Z", "103", "0.2")
        self.store_trade("50", "2026-11-18T07:16:00Z", "112", "0.00000002")
        self.store_trade("30", "2026-11-18T07:15:50Z", "98", "0.4")
        self.store_trade("20", "2026-11-18T07:15:30Z", "110", "0.3")
        self.store_trade("10", "2026-11-18T12:45:10+05:30", "100", "0.1")
        self.store_trade("10", "2026-11-18T07:15:10Z", "100", "0.1")
        self.store_trade("10", "2026-11-18T07:15:10Z", "3000", "5", product="ETH-USD")

        self.assertEqual(postgres_candles(self.database, "BTC-USD"), [
            next_candle,
            MinuteCandle(
                first_minute, Decimal("100"), Decimal("110"), Decimal("98"), Decimal("104"),
                Decimal("1.5"), 5,
            ),
        ])

        self.store_trade("1", "2026-11-18T07:15:01Z", "97", "0.05")
        self.store_trade("60", "2026-11-18T07:15:59.999999Z", "111", "0.00000003")

        self.assertEqual(postgres_candles(self.database, "BTC-USD"), [
            next_candle,
            MinuteCandle(
                first_minute, Decimal("97"), Decimal("111"), Decimal("97"), Decimal("111"),
                Decimal("1.55000003"), 7,
            ),
        ])
        self.assertEqual(postgres_candles(self.database, "BTC-USD", limit=1), [next_candle])
        self.assertEqual(
            postgres_candles(self.database, "BTC-USD", start=next_minute),
            [next_candle],
        )
        earlier = postgres_candles(self.database, "BTC-USD", start=first_minute, end=next_minute)
        self.assertEqual([(candle.minute, candle.trade_count) for candle in earlier], [(first_minute, 7)])
