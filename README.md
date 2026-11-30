# Coinbase market data pipeline

A real-time trade pipeline built with Python, Apache Kafka, SQLite, and Streamlit. It ingests public Coinbase trades, stores unique trades, and displays event-time volume, trade freshness, and consumer lag.

```mermaid
flowchart LR
    Coinbase[Coinbase WebSocket] --> Producer[Python producer]
    Producer --> Outbox[(Producer SQLite outbox)]
    Outbox --> Kafka[Kafka topic]
    Kafka --> Consumer[Storage consumer]
    Consumer --> SQLite[(SQLite)]
    SQLite --> Dashboard[Streamlit dashboard]
    Kafka -->|Group offsets and log ends| Dashboard
```

## Run locally

Prerequisites are Python 3.14 and Docker with Docker Compose v2 supporting `up --wait`. Kafka is pinned to the existing project's tested image, `apache/kafka:4.0.0`. The broker runs in Docker and the Python applications run on the host.

From the repository directory on macOS or Linux, create the environment and install the pinned dependencies.

```bash
python3.14 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

The example configuration selects the Compose broker at `localhost:19092`. Start it and create the trade topic.

```bash
docker compose up -d --wait broker
docker compose run --rm init-topic
```

Open three terminals in the repository directory. Activate `.venv` in each terminal, then run one application per terminal in this order.

```bash
# Terminal 1 creates the SQLite table and starts storing trades.
python trade_consumer.py
```

```bash
# Terminal 2 starts the live feed.
python coinbase_feed.py
```

```bash
# Terminal 3 starts the dashboard.
python -m streamlit run dashboard.py
```

Open the local URL printed by Streamlit, typically `http://localhost:8501`. The dashboard refreshes every two seconds. To print minute volumes in the terminal, run `python trade_metrics.py`.

### Continue using an existing broker

The original `kafka-trades` container uses port `9092`. With no `.env` file, Python defaults to `localhost:9092`. To explicitly select it, set `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` in `.env`.

The Compose broker has its own topic logs and group offsets in a named volume. Selecting port `19092` starts a separate Kafka history. Historical trades already in `trades.db` remain in the dashboard, and repeated trades are deduplicated. Earlier Kafka records and consumer positions belong to the original broker. The initialization command creates the configured topic on the Compose broker.

### Configuration

All Python components load `.env` from the repository directory through `config.py`. Exported environment variables take precedence. Restart Python processes after changing configuration. Compose reads its variables from the same `.env` file.

| Variable | Python default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker addresses reachable from the host |
| `KAFKA_PORT` | Compose uses `19092` | Host port exposed by the Compose broker |
| `KAFKA_TOPIC` | `coinbase.trades` | Trade topic used by all components |
| `KAFKA_STORAGE_GROUP` | `trades-storage` | Storage consumer group monitored by the dashboard |
| `COINBASE_PRODUCT_ID` | `BTC-USD` | Coinbase market to ingest and display |
| `COINBASE_WS_URL` | Coinbase public Advanced Trade WebSocket | Live feed endpoint |
| `SQLITE_PATH` | `trades.db` | Database path, relative to the repository or absolute |
| `PRODUCER_OUTBOX_PATH` | `producer-outbox.db` | Pending delivery and invalid-event storage |

When using Compose, keep `KAFKA_BOOTSTRAP_SERVERS` aligned with `KAFKA_PORT`. Custom storage directories must already exist. The consumer must initialize a new database before the dashboard starts. Local `.env` and database files are excluded from Git.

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

The producer publishes one JSON record per trade, keyed by `product_id`. The consumer uses `(product_id, trade_id)` as the database primary key and commits its SQLite transaction before committing its Kafka offset. A crash between those commits can replay the record, and the unique constraint makes that repeated insert safe.

Trade prices and sizes are stored as text to preserve their decimal representation. Minute volume uses Python `Decimal` and the trade's UTC event timestamp. Conversion to floating point occurs when preparing chart values. The chart displays the latest 20 minutes containing captured trades. Collection gaps can occur between points.

Consumer lag is the sum of log-end offset minus committed offset across the topic's partitions. Trade age measures time since the latest stored trade occurred. A disconnected producer can leave lag at zero while trade age increases. A Kafka monitoring failure displays an unavailable lag value.

## Automated checks

Run the tests from the repository directory with the virtual environment active.

```bash
python -m unittest discover -s tests -v
```

The suite exercises exact decimal aggregation with out-of-order event times, duplicate inserts, transaction visibility before Kafka commits, database insert and commit failures, and replay after a Kafka commit failure. Producer checks cover validation and quarantine, heartbeat subscription and inactivity detection, bounded reconnect backoff, durable outbox replay, broker destination isolation, delivery failures, and client queue backpressure. Storage tests use temporary SQLite databases and a mocked Kafka consumer. A separate entry-point check covers polling, storage, and cleanup, and import checks verify that importing the producer and consumer opens no connections.

`.github/workflows/ci.yml` installs the pinned dependencies, checks their compatibility, and runs these tests on Python 3.14 on an Ubuntu runner for each push and pull request. Inspect the **Python checks** workflow in the repository's Actions tab after pushing. Hosted workflow execution is verified by its GitHub run result.

Broker outages, Coinbase disconnects, and end-to-end catch-up remain covered by the manual recovery checks below. Automated broker integration checks are a future milestone.

## Recovery checks

### Consumer pause

Keep the producer and dashboard running. Stop the storage consumer with Ctrl+C for 30 seconds. The dashboard's stored trade count should pause and consumer lag should increase. Restart the consumer and verify that it catches up, lag reaches zero, and delayed trades update their original minute buckets.

For the Compose broker, inspect the group from the terminal.

```bash
docker compose exec broker /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker:29092 --describe --group trades-storage
```

Use the group configured in `.env` if you changed its name.

### Duplicate replay

Stop the producer and consumer and record the database row count. Temporarily set `KAFKA_STORAGE_GROUP` to a previously unused name and start the consumer. Let it replay the retained records, then stop it. If the database already contained all those trades, its row count should stay the same. Restore the original group before continuing.

```bash
sqlite3 trades.db "SELECT COUNT(*) FROM trades;"
```

Use your configured database path if different.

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
- The consumer commits each trade individually, and the dashboard scans stored trades on refresh. Throughput optimization and measured benchmarks are pending.
- The Compose setup uses one broker and one replica, with local plaintext listeners. Its named volume supports container recreation. Host or volume loss requires backups or additional replicas.
- SQLite provides local persistent storage. PostgreSQL, migrations, OHLCV processing, and automated broker integration checks are planned milestones.

## Dependencies

`requirements.txt` pins the resolved working Python environment, including transitive dependencies. This baseline targets Python 3.14. Package wheels remain platform-dependent, so validate installation on the deployment platform.

## References

- [Coinbase Advanced Trade WebSocket](https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-overview)
- [Confluent Python client](https://docs.confluent.io/kafka-clients/python/current/overview.html)
- [Apache Kafka Docker examples](https://github.com/apache/kafka/tree/4.0.0/docker/examples)
