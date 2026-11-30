import sqlite3
from datetime import datetime
from decimal import Decimal

from config import DATABASE_PATH, PRODUCT_ID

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

if __name__ == "__main__":
    database = sqlite3.connect(DATABASE_PATH)

    try:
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

    volumes = calculate_volume_by_minute(rows)

    for minute, volume in sorted(volumes.items()):
        print(f"{minute.isoformat()} | {volume} BTC")
