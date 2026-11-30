"""Shared application settings. Environment variables override the project .env file."""

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env", override=False)

# Keep the existing local broker as the default for current callers.
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").strip()
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "coinbase.trades").strip()
TRADE_STORAGE = os.getenv("TRADE_STORAGE", "sqlite").strip().lower()
if TRADE_STORAGE not in {"sqlite", "postgres"}:
    raise ValueError("TRADE_STORAGE must be sqlite or postgres.")
DEFAULT_STORAGE_GROUP = "trades-storage-postgres" if TRADE_STORAGE == "postgres" else "trades-storage"
STORAGE_GROUP = os.getenv("KAFKA_STORAGE_GROUP", DEFAULT_STORAGE_GROUP).strip()
PRODUCT_ID = os.getenv("COINBASE_PRODUCT_ID", "BTC-USD").strip()
COINBASE_WS_URL = os.getenv(
    "COINBASE_WS_URL", "wss://advanced-trade-ws.coinbase.com"
).strip()
DATABASE_PATH = (PROJECT_DIR / Path(os.getenv("SQLITE_PATH", "trades.db")).expanduser()).resolve()
TRADE_API_URL = os.getenv("TRADE_API_URL", "http://127.0.0.1:8000").rstrip("/")
OUTBOX_PATH = (PROJECT_DIR / Path(os.getenv("PRODUCER_OUTBOX_PATH", "producer-outbox.db")).expanduser()).resolve()

if not all((KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, STORAGE_GROUP, PRODUCT_ID, COINBASE_WS_URL)):
    raise ValueError("Broker, topic, storage group, product, and WebSocket settings must be nonempty.")
