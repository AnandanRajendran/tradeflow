import json
import sqlite3
from contextlib import closing

from confluent_kafka import Consumer, KafkaException

from config import DATABASE_PATH, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, STORAGE_GROUP, TRADE_STORAGE
from trade_storage import connect_postgres

INSERT_TRADE = """
    INSERT INTO trades (product_id, trade_id, price, size, traded_at)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT (product_id, trade_id) DO NOTHING
"""
INSERT_POSTGRES_TRADE = INSERT_TRADE.replace("?", "%s")


def initialize_database(database):
    """Create the trade table while preserving previously stored trades."""
    database.execute("""
        CREATE TABLE IF NOT EXISTS trades (
            product_id TEXT NOT NULL,
            trade_id TEXT NOT NULL,
            price TEXT NOT NULL,
            size TEXT NOT NULL,
            traded_at TEXT NOT NULL,
            PRIMARY KEY (product_id, trade_id)
        )
    """)
    database.commit()


def process_record(database, consumer, record, *, postgres=False):
    """Persist a trade before committing Kafka progress; replayed inserts are safe."""
    trade = json.loads(record.value())

    transaction = database.transaction() if postgres else database
    with transaction:
        database.execute(
            INSERT_POSTGRES_TRADE if postgres else INSERT_TRADE,
            (
                trade["product_id"],
                trade["trade_id"],
                trade["price"],
                trade["size"],
                trade["time"],
            ),
        )

    consumer.commit(message=record, asynchronous=False)
    return trade


def main():
    postgres = TRADE_STORAGE == "postgres"
    connection = connect_postgres() if postgres else sqlite3.connect(DATABASE_PATH)
    with closing(connection) as database:
        if not postgres:
            initialize_database(database)

        consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "broker.address.family": "v4",
            "group.id": STORAGE_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        })

        try:
            consumer.subscribe([KAFKA_TOPIC])

            while True:
                record = consumer.poll(timeout=1.0)

                if record is None:
                    continue

                if record.error():
                    raise KafkaException(record.error())

                trade = process_record(database, consumer, record, postgres=postgres)
                print(
                    f"processed offset = {record.offset()} "
                    f"trade_id = {trade['trade_id']}",
                    flush=True,
                )

        except KeyboardInterrupt:
            print("Stopping consumer.")

        finally:
            consumer.close()


if __name__ == "__main__":
    main()
