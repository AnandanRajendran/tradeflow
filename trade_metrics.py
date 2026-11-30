import argparse
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from config import DATABASE_PATH, PRODUCT_ID, TRADE_STORAGE
from trade_storage import connect_postgres


@dataclass(frozen=True)
class MinuteCandle:
    minute: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    trade_count: int


def postgres_candles(
    database,
    product_id: str,
    limit: int | None = None,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
) -> list[MinuteCandle]:
    """Return the latest observed UTC minute buckets, newest first."""
    rows = database.execute(
        """
        WITH bucketed AS (
            SELECT date_trunc('minute', traded_at, 'UTC') AS minute,
                   traded_at, trade_id, price, size
            FROM trades
            WHERE product_id = %s
              AND traded_at >= COALESCE(%s, '-infinity'::timestamptz)
              AND traded_at < COALESCE(%s, 'infinity'::timestamptz)
        )
        SELECT DISTINCT ON (minute)
               minute, FIRST_VALUE(price) OVER bucket, MAX(price) OVER bucket,
               MIN(price) OVER bucket, LAST_VALUE(price) OVER bucket,
               SUM(size) OVER bucket, COUNT(*) OVER bucket
        FROM bucketed
        WINDOW bucket AS (
            PARTITION BY minute
            ORDER BY traded_at, trade_id COLLATE "C"
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        )
        ORDER BY minute DESC
        LIMIT %s
        """,
        (product_id, start, end, limit),
    )
    return [MinuteCandle(*row) for row in rows]


def calculate_volume_by_minute(rows):
    volume_by_minute = {}

    for traded_at, size in rows:
        trade_time = datetime.fromisoformat(
            traded_at.replace("Z", "+00:00")
        )
        minute = trade_time.replace(second=0, microsecond=0)

        volume_by_minute[minute] = (
            volume_by_minute.get(minute, Decimal("0"))
            + Decimal(size)
        )
    return volume_by_minute


def postgres_volumes(database, product_id, limit=None):
    return database.execute(
        """
        SELECT date_trunc('minute', traded_at, 'UTC') AS minute, SUM(size)
        FROM trades
        WHERE product_id = %s
        GROUP BY minute
        ORDER BY minute DESC
        LIMIT %s
        """,
        (product_id, limit),
    ).fetchall()


def sqlite_volumes(database, product_id):
    rows = database.execute(
        "SELECT traded_at, size FROM trades WHERE product_id = ?", (product_id,)
    )
    return calculate_volume_by_minute(rows).items()


def main():
    parser = argparse.ArgumentParser(description="Show stored trade metrics by UTC minute.")
    parser.add_argument("--candles", action="store_true", help="Show PostgreSQL OHLCV candles.")
    args = parser.parse_args()
    if args.candles:
        if TRADE_STORAGE != "postgres":
            parser.error("--candles requires TRADE_STORAGE=postgres")
        with connect_postgres() as database:
            candles = postgres_candles(database, PRODUCT_ID)
        for candle in reversed(candles):
            print(
                f"{candle.minute.isoformat()} | open={candle.open} high={candle.high} "
                f"low={candle.low} close={candle.close} volume={candle.volume}"
            )
        return

    if TRADE_STORAGE == "postgres":
        with connect_postgres() as database:
            volumes = postgres_volumes(database, PRODUCT_ID)
    else:
        with closing(sqlite3.connect(DATABASE_PATH)) as database:
            volumes = sqlite_volumes(database, PRODUCT_ID)

    base_asset = PRODUCT_ID.split("-", 1)[0]
    for minute, volume in sorted(volumes):
        print(f"{minute.isoformat()} | {volume} {base_asset}")


if __name__ == "__main__":
    main()
