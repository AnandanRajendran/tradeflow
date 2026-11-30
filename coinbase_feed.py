import json
import time
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect
from confluent_kafka import Producer

url = "wss://advanced-trade-ws.coinbase.com"
subscription = {
    "type": "subscribe",
    "channel": "market_trades",
    "product_ids": ["BTC-USD"],
}

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "broker.address.family":"v4",
    "delivery.timeout.ms": 15000,
})


def delivery_report(error, record):
    if error is not None:
        print(f"Delivery failed: {error}")
    else:
        print(f"Delivered to partition {record.partition()}, offset {record.offset()}")

try:
    while True:
        try:
            print("Connecting to Coinbase...")

            with connect(url) as ws:
                ws.send(json.dumps(subscription))
                print("Connected. Subscription sent.")

                while True:
                    producer.poll(0)

                    try:
                        raw_message = ws.recv(timeout=10)
                    except TimeoutError:
                        print("No message for 10 seconds. Still waiting...")
                        continue

                    message = json.loads(raw_message)

                    if message.get("channel") == "market_trades":
                        for event in message["events"]:
                            for trade in event["trades"]:
                                producer.produce(
                                    topic="coinbase.trades",
                                    key=trade["product_id"],
                                    value=json.dumps(trade),
                                    on_delivery=delivery_report,
                                )
                                producer.poll(0)

        except (ConnectionClosed, OSError) as error:
            print(f"Connection interrupted: {error}")
            print("Retrying in 3 seconds...")
            time.sleep(3)

except KeyboardInterrupt:
    print("Stopping producer.")

finally:
    remaining = producer.flush(timeout=20)
    print(f"Records still pending: {remaining}")