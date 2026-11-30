# Coinbase market data pipeline

A real-time trade pipeline built with Python, Apache Kafka, PostgreSQL, and Streamlit. It ingests public Coinbase trades, stores unique trades, and displays event-time volume, trade freshness, and consumer lag.

```mermaid
flowchart LR
    Coinbase[Coinbase WebSocket] --> Producer[Python producer]
    Producer --> Outbox[(Producer SQLite outbox)]
    Outbox --> Kafka[Kafka topic]
    Outbox -->|Local health and coverage| Dashboard
    Kafka --> Consumer[Storage consumer]
    Consumer --> Storage[(PostgreSQL)]
    Storage --> API[Read API]
    API --> Dashboard[Streamlit dashboard]
    Kafka -->|Group offsets and log ends| Dashboard
```

## Reproduce the demo

[Watch the recorded walkthrough](docs/tradeflow-walkthrough.mp4). It follows the dashboard as the consumer pauses, catches up, and replays the same Kafka log.

With Docker running and the Python dependencies installed, run:

```bash
python run_demo.py --watch
```

Open the printed Streamlit URL. Use Enter in the terminal to advance through four stages. The runner starts an isolated Compose project with temporary Kafka and PostgreSQL volumes and a local WebSocket fixture. The fixture uses repeatable trade IDs, prices, and sizes with timestamps anchored to the run's UTC start. The runner removes its resources when finished.

1. Let the first 100 trades reach PostgreSQL and confirm that lag is zero.
2. Stop the storage consumer and send the remaining 900 trades. PostgreSQL stays at 100 trades while Kafka lag rises to 900.
3. Restart the consumer on the original group. Verify zero lag, 1,000 unique trades, and exact OHLCV values from the HTTP API.
4. Replay the Kafka log with a fresh consumer group. Check that PostgreSQL totals and all returned candles stay identical.

Run `python run_demo.py --trades 1000` for the same verification without the dashboard prompts. The workflow runs a 300-trade version in CI. To run the WebSocket fixture by itself, use `python demo_feed.py --port 8765` and point the producer at `COINBASE_WS_URL=ws://127.0.0.1:8765`. Use a separate Kafka topic and storage database for synthetic data.

### Local benchmark

One 1,000-trade run on Apple silicon with Docker Desktop, a single Kafka partition, and one PostgreSQL transaction and Kafka commit per record:

| Operation | Kafka records | Time | Rate |
| --- | ---: | ---: | ---: |
| Catch up after pause | 900 | 6.80 s | 132 records/s |
| Replay from earliest retained offset | 1,000 | 7.41 s | 135 records/s |

Timings begin at consumer process startup and end when the runner observes the expected committed offset. They include group setup and polling. Replay exercises inserts that hit the unique trade key. These figures describe this run.

## Run locally

Prerequisites are Python 3.14 and Docker with Docker Compose v2 supporting `up --wait`. Kafka is pinned to the existing project's tested image, `apache/kafka:4.0.0`. The broker runs in Docker and the Python applications run on the host.

From the repository directory on macOS or Linux, create the environment and install the pinned dependencies.

```bash
python3.14 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

The example selects the Compose broker at `localhost:19092` and PostgreSQL storage. Start both services, create the trade topic, and apply the database migrations.

```bash
docker compose up -d --wait broker postgres
docker compose run --rm init-topic
docker compose run --rm migrate-postgres
```

Open four terminals in the repository directory. Activate `.venv` in each terminal, then run one application per terminal in this order.

```bash
# Terminal 1 starts storing trades.
python trade_consumer.py
```

```bash
# Terminal 2 starts the live feed.
python coinbase_feed.py
```

```bash
# Terminal 3 serves the PostgreSQL read API.
python -m uvicorn trade_api:app --host 127.0.0.1 --port 8000
```

```bash
# Terminal 4 starts the dashboard.
python -m streamlit run dashboard.py
```

Open the local URL printed by Streamlit, typically `http://localhost:8501`. The Live dashboard refreshes every two seconds. Historical lets you select a UTC start time and a range up to 24 hours. To print minute volumes in the terminal, run `python trade_metrics.py`.

### Continue using an existing broker

The original `kafka-trades` container uses port `9092`. With no `.env` file, Python defaults to `localhost:9092`. To explicitly select it, set `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` in `.env`.

The Compose broker has its own topic logs and group offsets in a named volume. Selecting port `19092` starts a separate Kafka history. Import existing SQLite trades before selecting PostgreSQL if you want to preserve the dashboard's history. Earlier Kafka records and consumer positions belong to the original broker. The initialization command creates the configured topic on the Compose broker.

### Configuration

All Python components load `.env` from the repository directory through `config.py`. Exported environment variables take precedence. Restart Python processes after changing configuration. Compose reads its variables from the same `.env` file.

| Variable | Python default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker addresses reachable from the host |
| `KAFKA_PORT` | Compose uses `19092` | Host port exposed by the Compose broker |
| `KAFKA_TOPIC` | `coinbase.trades` | Trade topic used by all components |
| `TRADE_STORAGE` | `sqlite` | Set to `postgres` for PostgreSQL consumer and dashboard storage |
| `KAFKA_STORAGE_GROUP` | `trades-storage-postgres` for PostgreSQL, `trades-storage` for SQLite | Storage consumer group monitored by the dashboard |
| `COINBASE_PRODUCT_ID` | `BTC-USD` | Coinbase market to ingest and display |
| `COINBASE_WS_URL` | Coinbase public Advanced Trade WebSocket | Live feed endpoint |
| `TRADE_API_URL` | `http://127.0.0.1:8000` | Read API address used by the PostgreSQL dashboard |
| `SQLITE_PATH` | `trades.db` | Database path, relative to the repository or absolute |
| `PRODUCER_OUTBOX_PATH` | `producer-outbox.db` | Pending delivery and invalid-event storage |

When using Compose, keep `KAFKA_BOOTSTRAP_SERVERS` aligned with `KAFKA_PORT`. Custom storage directories must already exist. Apply migrations before starting PostgreSQL readers or writers. In SQLite mode, start the consumer first so it creates the table. Local `.env` and database files are excluded from Git.

## PostgreSQL schema setup

Start the local PostgreSQL service and apply the versioned SQL migrations.

```bash
docker compose up -d --wait postgres
docker compose run --rm migrate-postgres
docker compose exec postgres psql -U tradeflow -d tradeflow -c 'SELECT version FROM schema_migrations;'
```

Substitute your configured database user and name if you changed them. Compose binds PostgreSQL to `127.0.0.1:15432` by default. Set `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, or `POSTGRES_PASSWORD` in `.env` to customize local development. The user, database, and password initialize a fresh volume. Data persists in the `postgres-data` named volume.

Migration `001_create_trades.sql` creates the `trades` table with exact decimal prices and sizes, a time-zone-aware event timestamp, a product/time index, and a primary key on `(product_id, trade_id)`. `migrations/apply.sql` applies migrations in order and records each completed version. You can rerun it after a restart. For a new schema change, add a numbered SQL file and register it in the runner.

### Import historical trades

With the virtual environment active and the PostgreSQL schema applied, run:

```bash
python -m pip install -r requirements.txt
python import_sqlite_trades.py
```

The importer reads a snapshot of the configured `SQLITE_PATH` in read-only mode. Stop the SQLite storage consumer first if you want the snapshot to include its final writes. The importer connects to PostgreSQL on loopback using the same `POSTGRES_*` settings as Compose.

The import inserts missing trades in one transaction and checks every source row against the stored price, size, and trade timestamp. A conflicting payload rolls back the import. Running it again on the same snapshot should report zero new rows. After the import, set `TRADE_STORAGE=postgres` and restart the consumer, start the read API, and restart the dashboard. The default PostgreSQL group, `trades-storage-postgres`, starts with the earliest retained Kafka record on first use. This lets it catch trades that were absent from the snapshot. Existing trade keys are deduplicated. If you previously set `KAFKA_STORAGE_GROUP`, remove that override or select a fresh group for the new database. A group's committed offset refers to progress on its original storage target.

## Ingestion recovery

The producer subscribes to both `market_trades` and `heartbeats`. If the stream sends no messages for 30 seconds, it reconnects. Network failures and temporary HTTP errors use exponential backoff with jitter, starting at 0.5–1 second and capped at 30 seconds. The delay resets after a connection has remained active for 30 seconds. A permanent subscription or HTTP error stops the process for inspection.

Each valid trade is committed to a local SQLite outbox before it is queued for Kafka. A successful delivery callback removes that outbox row. A failed delivery or a full Kafka client queue leaves the trade on disk for retry. On restart, the producer resends pending rows. Pending rows retain their topic and broker-address configuration, so selecting another broker preserves those rows for the original destination. Restore the original broker configuration to drain its pending rows. The configured address string identifies the destination; reusing that address for a different cluster requires an explicit data migration.

Producer idempotence reduces duplicate delivery during a producer session. Replaying an outbox after a crash can still duplicate Kafka records, including when Kafka accepted a trade before the acknowledgement reached the producer. The storage consumer's unique trade constraint handles these duplicates.

Validation requires nonempty identifiers, the selected product, finite positive decimal price and size strings, and a timezone-aware trade timestamp. Timestamps are normalized to UTC. Invalid JSON, malformed trade batches, and invalid trades are saved with their rejection reason in the outbox's `rejected_events` table. Valid neighbors in the same batch continue through the pipeline.

The producer logs connection status and errors, with per-trade acknowledgements at debug level. Ctrl+C attempts to flush the Kafka client queue for up to 20 seconds and reports both queued and durable pending counts. Durable pending trades can remain after a clean shutdown and are retried on the next start.

Inspect the default outbox while diagnosing an outage.

```bash
sqlite3 producer-outbox.db "SELECT bootstrap_servers, topic, COUNT(*) FROM pending_trades GROUP BY bootstrap_servers, topic;"
sqlite3 producer-outbox.db "SELECT id, rejected_at, reason FROM rejected_events ORDER BY id DESC LIMIT 10;"
```

Use your configured outbox path if different. Quarantined records remain available for inspection, and their cleanup policy is a future improvement. Monitor available disk space because a prolonged outage or rejected-data stream can grow this file. Durability begins when the outbox transaction commits. Trades missed during an upstream disconnect or before that commit require source backfill. Host or disk loss also requires recovery from another copy.

## Data and processing

The producer publishes one JSON record per trade, keyed by `product_id`. The consumer uses `(product_id, trade_id)` as the database primary key and commits its database transaction before committing its Kafka offset. A crash between those commits can replay the record, and the unique constraint makes that repeated insert safe.

PostgreSQL stores prices and sizes as exact numerics and sums volumes in UTC minute buckets. SQLite stores decimal values as text and aggregates with Python `Decimal`. Conversion to floating point occurs when preparing chart values. The PostgreSQL dashboard charts candles and volume within the selected range. The SQLite dashboard shows the latest 20 minutes containing captured trades. Collection gaps can occur between points.

Consumer lag is the sum of log-end offset minus committed offset across the topic's partitions. Trade age measures time since the latest stored trade occurred. A disconnected producer can leave lag at zero while trade age increases. A Kafka monitoring failure displays an unavailable lag value.

### One-minute OHLCV candles

Print open, high, low, close, and base-asset volume for the configured product from PostgreSQL.

```bash
TRADE_STORAGE=postgres python trade_metrics.py --candles
```

Each candle starts on a UTC minute boundary and includes trades up to the next boundary. Open and close are the first and last prices ordered by Coinbase trade timestamp. Trades with identical timestamps use trade ID in bytewise lexical order as a deterministic tie-breaker. The high and low are the maximum and minimum trade prices, and volume sums the stored sizes as exact decimals.

Candles are computed from the stored trades when queried. A late trade can revise an earlier minute, and duplicate trade IDs for the same product contribute only once. Minutes with no captured trades are omitted. The current minute can change as trades arrive.

### Read API

| Endpoint | Response |
| --- | --- |
| `GET /api/candles` | OHLCV candles in chronological order, the count of trades in range, and the latest captured trade timestamp for the product |
| `GET /api/trades` | Newest trades first, with optional `limit` from 1 to 1,000 (default 100) |

Both endpoints accept `product_id` and a half-open range `[start, end)` up to 24 hours. Use ISO 8601 timestamps with a timezone. Candle bounds must be whole minutes. With no bounds, the API returns the rolling hour through the current UTC minute. Monetary values and sizes are JSON strings to preserve decimal precision. The API defaults to the configured Coinbase product.

```bash
curl -G http://127.0.0.1:8000/api/candles \
  --data-urlencode 'product_id=BTC-USD' \
  --data-urlencode 'start=2026-11-30T11:00:00Z' \
  --data-urlencode 'end=2026-11-30T12:00:00Z'
```

The local API binds to loopback in the startup command. The SQLite dashboard can run directly against its SQLite database.

## Automated checks

Run the tests from the repository directory with the virtual environment active.

```bash
python -m unittest discover -s tests -v
```

The suite exercises exact decimal aggregation with out-of-order event times, duplicate inserts, transaction visibility before Kafka commits, database insert and commit failures, and replay after a Kafka commit failure. Producer checks cover validation and quarantine, heartbeat subscription and inactivity detection, bounded reconnect backoff, durable outbox replay, broker destination isolation, delivery failures, and client queue backpressure. Storage tests use temporary SQLite databases and a mocked Kafka consumer. A separate entry-point check covers polling, storage, and cleanup, and import checks verify that importing the producer and consumer opens no connections.

`.github/workflows/ci.yml` installs the pinned dependencies, checks their compatibility, and runs these tests on Python 3.14 on an Ubuntu runner for each push and pull request. Inspect the **Python checks** workflow in the repository's Actions tab after pushing. Hosted workflow execution is verified by its GitHub run result.

To verify candle behavior against a migrated PostgreSQL instance, run:

```bash
TRADEFLOW_TEST_POSTGRES=1 python -m unittest discover -s tests -p test_trade_candles.py -v
```

The PostgreSQL test stores shuffled trades, a replay, and late arrivals in a temporary table scoped to its connection.

The CI workflow also runs the deterministic demo against real Kafka and PostgreSQL, checking catch-up, exact HTTP candles, and duplicate replay. Broker outages and Coinbase disconnects can be exercised using the recovery checks below.

## Recovery checks

The dashboard reads producer health from the local outbox, so run the producer and dashboard with the same `PRODUCER_OUTBOX_PATH`, broker, topic, and product settings. Keep one producer per destination in that outbox. **Outbox pending** counts trades awaiting Kafka acknowledgement for that destination. **Rejected events** counts all quarantined records in the file.

The producer records observed feed interruptions and closes them when it receives trades or heartbeats again. The dashboard shows up to ten recorded intervals overlapping the selected chart range. Treat them as periods of uncertain coverage. The last observed frame is checkpointed at most once every five seconds. If the producer exits abruptly, the dashboard marks the connection stale after 35 seconds, and the next startup opens an interruption from the last recorded frame.

| Failure | What the dashboard shows |
| --- | --- |
| Coinbase connection drops | The feed shows **Reconnecting** and an open coverage gap. Kafka progress remains available while the broker is reachable. |
| Kafka broker stops | Kafka progress becomes unavailable. If Coinbase is still sending trades, **Outbox pending** grows while the feed continues receiving. |
| Storage consumer stops | Kafka shows zero active consumers. If trades are still arriving, lag grows and the dashboard reports unread trades. |

### Broker outage

With the Compose broker and all application processes running, stop just Kafka and let the outbox collect trades. Restart Kafka and verify that the pending count drains and the storage group catches up.

```bash
docker compose stop broker
docker compose up -d --wait broker
```

### Consumer pause

Keep the producer and dashboard running. Stop the storage consumer with Ctrl+C for 30 seconds. The latest stored trade timestamp should pause, active consumers should drop to zero, and consumer lag should increase. Restart the consumer and verify that it catches up, lag reaches zero, and delayed trades update their original minute buckets.

For the Compose broker, inspect the group from the terminal.

```bash
docker compose exec broker /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker:29092 --describe --group trades-storage-postgres
```

Use the group configured in `.env` if you changed its name.

### Duplicate replay

Stop the producer and consumer and record the database row count. Temporarily set `KAFKA_STORAGE_GROUP` to a previously unused name and start the consumer. Let it replay the retained records, then stop it. If the database already contained all those trades, its row count should stay the same. Restore the original group before continuing.

```bash
docker compose exec postgres psql -U tradeflow -d tradeflow -c 'SELECT COUNT(*) FROM trades;'
```

Use your configured PostgreSQL credentials if different. In SQLite mode, run `sqlite3 trades.db 'SELECT COUNT(*) FROM trades;'` against the configured database path.

### Broker persistence

Stop the Python applications before testing broker recreation. Record the topic's log-end offsets, remove the Compose containers, restart the broker, and compare offsets.

```bash
docker compose exec broker /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server broker:29092 --topic coinbase.trades --time -1
docker compose down
docker compose up -d --wait broker
docker compose exec broker /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server broker:29092 --topic coinbase.trades --time -1
```

Use your configured topic if different. Ordinary `docker compose down` preserves the named data volume. Adding `--volumes` deletes it. The seven-day record retention policy still applies during normal operation, and inactive group offsets can expire independently.

## Current reliability limits

- Coinbase disconnects may leave gaps. Automatic reconnection resumes ingestion, and backfill is pending.
- Trades committed to the producer outbox are retried until acknowledged. Outbox storage and quarantined events currently have no automatic disk quota or cleanup policy.
- The consumer commits each trade individually. PostgreSQL aggregates over the selected window on each live refresh. The local benchmark above records current throughput.
- The Compose setup uses one broker and one replica, with local plaintext listeners. Its named volume supports container recreation. Host or volume loss requires backups or additional replicas.

## Dependencies

`requirements.txt` pins the resolved working Python environment, including transitive dependencies. This baseline targets Python 3.14. Package wheels remain platform-dependent, so validate installation on the deployment platform.

## References

- [Coinbase Advanced Trade WebSocket](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-overview)
- [Confluent Python client](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [Apache Kafka Docker examples](https://github.com/apache/kafka/tree/4.0.0/docker/examples)
