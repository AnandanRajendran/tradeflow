"""Copy historical trades from SQLite to the migrated PostgreSQL database."""

import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path

from config import DATABASE_PATH
from trade_storage import connect_postgres


def import_trades(source_path: Path) -> tuple[int, int]:
    source_uri = source_path.resolve().as_uri() + "?mode=ro"
    with (
        closing(sqlite3.connect(source_uri, uri=True)) as source,
        connect_postgres() as target,
        target.cursor() as cursor,
    ):
        rows = source.execute(
            "SELECT product_id, trade_id, price, size, traded_at FROM trades"
        )
        cursor.execute("CREATE TEMP TABLE imported_trades (LIKE trades) ON COMMIT DROP")
        scanned = 0
        with cursor.copy(
            "COPY imported_trades (product_id, trade_id, price, size, traded_at) FROM STDIN"
        ) as copy:
            for product_id, trade_id, price, size, traded_at in rows:
                timestamp = datetime.fromisoformat(traded_at)
                if timestamp.utcoffset() is None:
                    raise ValueError(f"Trade {product_id}/{trade_id} has no timezone")
                copy.write_row((product_id, trade_id, price, size, timestamp))
                scanned += 1

        cursor.execute("""
            INSERT INTO trades (product_id, trade_id, price, size, traded_at)
            SELECT product_id, trade_id, price, size, traded_at
            FROM imported_trades
            ORDER BY product_id, trade_id
            ON CONFLICT (product_id, trade_id) DO NOTHING
            """)
        inserted = cursor.rowcount
        cursor.execute("""
            SELECT source.product_id, source.trade_id
            FROM imported_trades AS source
            LEFT JOIN trades AS stored USING (product_id, trade_id)
            WHERE (source.price, source.size, source.traded_at)
                IS DISTINCT FROM (stored.price, stored.size, stored.traded_at)
            LIMIT 1
            """)
        mismatch = cursor.fetchone()
        if mismatch:
            product_id, trade_id = mismatch
            raise ValueError(f"PostgreSQL values differ for trade {product_id}/{trade_id}")

    return scanned, inserted


if __name__ == "__main__":
    scanned, inserted = import_trades(DATABASE_PATH)
    print(f"Verified {scanned:,} trades. Inserted {inserted:,}, already present {scanned - inserted:,}.")
