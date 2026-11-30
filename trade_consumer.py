import json
import sqlite3
from confluent_kafka import Consumer, KafkaException

database = sqlite3.connect("trades.db")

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

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family":"v4",
    "group.id": "trades-storage",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})



try:
    consumer.subscribe(["coinbase.trades"])
    
    while True:
        record = consumer.poll(timeout=1.0)
        
        if record is None:
            continue
        
        if record.error():
            raise KafkaException(record.error())
        
        trade = json.loads(record.value())
        
        with database:
            database.execute(
                """
                INSERT INTO trades (
                    product_id, trade_id, price, size, traded_at
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(product_id, trade_id) DO NOTHING
                """,
                (
                    trade["product_id"],
                    trade["trade_id"],
                    trade["price"],
                    trade["size"],
                    trade["time"],
                ),
                
            )
        
        consumer.commit(message=record, asynchronous=False)
        
        print(
            f"processed offset = {record.offset()}"
            f"trade_id = {trade['trade_id']}",
            flush=True,
        )
        
except KeyboardInterrupt:
    print("Stopping consumer.")
    
finally:
    consumer.close()
    database.close()