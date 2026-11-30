import unittest
from datetime import datetime, timezone
from decimal import Decimal

from trade_metrics import calculate_volume_by_minute


class TradeVolumeTests(unittest.TestCase):
    def test_out_of_order_trades_use_event_minutes_and_exact_decimal_totals(self):
        rows = [
            ("2026-11-18T07:16:00Z", "0.00000003"),
            ("2026-11-18T07:15:59.999999Z", "0.2"),
            ("2026-11-18T07:15:00Z", "0.1"),
            ("2026-11-18T07:16:10Z", "0.00000002"),
        ]

        volumes = calculate_volume_by_minute(rows)

        self.assertEqual(volumes, {
            datetime(2026, 11, 18, 7, 15, tzinfo=timezone.utc): Decimal("0.3"),
            datetime(2026, 11, 18, 7, 16, tzinfo=timezone.utc): Decimal("0.00000005"),
        })

    def test_empty_input_has_no_minute_buckets(self):
        self.assertEqual(calculate_volume_by_minute([]), {})


if __name__ == "__main__":
    unittest.main()
