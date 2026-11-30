"""Read-only HTTP endpoints for stored PostgreSQL trades and candles."""

import logging
from datetime import datetime, timedelta, timezone

import psycopg
from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from config import PRODUCT_ID
from trade_metrics import postgres_candles
from trade_storage import connect_postgres

LOGGER = logging.getLogger(__name__)
MAX_WINDOW = timedelta(days=1)


def read_window(params, now: datetime) -> tuple[datetime, datetime]:
    start = params.get("start")
    end = params.get("end")
    if start is None and end is None:
        end_minute = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
        return end_minute - timedelta(hours=1), end_minute
    if start is None or end is None:
        raise HTTPException(400, "Provide both start and end.")

    try:
        start_time, end_time = datetime.fromisoformat(start), datetime.fromisoformat(end)
        if start_time.utcoffset() is None or end_time.utcoffset() is None:
            raise ValueError
        start_time = start_time.astimezone(timezone.utc)
        end_time = end_time.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        raise HTTPException(400, "Use ISO 8601 timestamps with time zones.") from None
    if not timedelta(0) < end_time - start_time <= MAX_WINDOW:
        raise HTTPException(400, "The range must be greater than zero and at most 24 hours.")
    return start_time, end_time


def read_query(request: Request) -> tuple[str, datetime, datetime]:
    params = request.query_params
    product = params.get("product_id", PRODUCT_ID).strip()
    if not product or len(product) > 64 or "\x00" in product:
        raise HTTPException(400, "Provide a product_id between 1 and 64 characters.")
    start, end = read_window(params, datetime.now(timezone.utc))
    return product, start, end


def candles(request: Request) -> JSONResponse:
    product, start, end = read_query(request)
    if any(bound.second or bound.microsecond for bound in (start, end)):
        raise HTTPException(400, "Candle ranges must start and end on a minute boundary.")

    with connect_postgres() as database:
        database.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        rows = postgres_candles(database, product, start=start, end=end)
        latest = database.execute(
            """
            SELECT traded_at FROM trades WHERE product_id = %s
            ORDER BY traded_at DESC LIMIT 1
            """,
            (product,),
        ).fetchone()

    return JSONResponse({
        "product_id": product,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "latest_trade_at": latest[0].isoformat() if latest else None,
        "trade_count": sum(row.trade_count for row in rows),
        "candles": [
            {
                "minute": row.minute.isoformat(),
                "open": format(row.open, "f"),
                "high": format(row.high, "f"),
                "low": format(row.low, "f"),
                "close": format(row.close, "f"),
                "volume": format(row.volume, "f"),
            }
            for row in reversed(rows)
        ],
    })


def recent_trades(request: Request) -> JSONResponse:
    product, start, end = read_query(request)
    try:
        limit = int(request.query_params.get("limit", "100"))
    except ValueError:
        limit = 0
    if not 1 <= limit <= 1000:
        raise HTTPException(400, "limit must be an integer between 1 and 1000.")

    with connect_postgres() as database:
        database.execute("SET TRANSACTION READ ONLY")
        rows = database.execute(
            """
            SELECT trade_id, traded_at, price, size
            FROM trades
            WHERE product_id = %s AND traded_at >= %s AND traded_at < %s
            ORDER BY traded_at DESC, trade_id COLLATE "C" DESC
            LIMIT %s
            """,
            (product, start, end, limit),
        ).fetchall()

    return JSONResponse({
        "product_id": product,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "trades": [
            {
                "trade_id": trade_id,
                "traded_at": traded_at.isoformat(),
                "price": format(price, "f"),
                "size": format(size, "f"),
            }
            for trade_id, traded_at, price, size in rows
        ],
    })


def http_error(request: Request, error: HTTPException) -> JSONResponse:
    return JSONResponse({"error": error.detail}, status_code=error.status_code, headers=error.headers)


def database_error(request: Request, error: psycopg.Error) -> JSONResponse:
    LOGGER.error("Trade query failed", exc_info=error)
    return JSONResponse({"error": "Trade storage is unavailable."}, status_code=503)


app = Starlette(
    routes=[
        Route("/api/candles", candles),
        Route("/api/trades", recent_trades),
    ],
    exception_handlers={HTTPException: http_error, psycopg.Error: database_error},
)
