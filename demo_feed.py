"""A deterministic local WebSocket source using the Coinbase trade envelope."""

import argparse
import json
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve

PRODUCT = "BTC-USD"


def sample_trades(count: int, anchor: datetime) -> list[dict[str, str]]:
    trades = []
    for index in range(count):
        minute = index % 10
        timestamp = anchor + timedelta(minutes=minute, milliseconds=index // 10)
        price_in_cents = 6_150_000 + (0, 381, 904, 692, 1482, 1222, 749, 125, 641, 193)[minute]
        price_in_cents += (index * 37 % 173) - 86
        trades.append({
            "product_id": PRODUCT,
            "trade_id": f"demo-{index + 1:08}",
            "price": f"{Decimal(price_in_cents).scaleb(-2):.2f}",
            "size": f"{Decimal(1 + index % 89).scaleb(-6):.6f}",
            "time": timestamp.isoformat(),
            "side": "BUY" if index % 2 == 0 else "SELL",
        })
    return trades


def recent_anchor():
    now = datetime.now(timezone.utc)
    return now.replace(second=0, microsecond=0) - timedelta(minutes=10)


class SampleFeed:
    """Send a finite sample, optionally pausing after the first wave."""

    def __init__(self, trades, *, warmup=0):
        self.trades = trades
        self.warmup = warmup
        self.release = threading.Event()
        self.stop = threading.Event()
        if not warmup:
            self.release.set()

    def handle(self, socket):
        try:
            for channel in ("market_trades", "heartbeats"):
                request = json.loads(socket.recv(timeout=5))
                if (request.get("type"), request.get("channel")) != ("subscribe", channel) or (
                    PRODUCT not in request.get("product_ids", [])
                ):
                    socket.close(code=1008, reason="Expected BTC-USD trade and heartbeat subscriptions.")
                    return

            self.send_trades(socket, self.trades[:self.warmup])
            while not self.release.is_set() and not self.stop.is_set():
                socket.send('{"channel":"heartbeats"}')
                self.release.wait(0.5)
            self.send_trades(socket, self.trades[self.warmup:])
            while not self.stop.is_set():
                socket.send('{"channel":"heartbeats"}')
                self.stop.wait(0.5)
        except (ConnectionClosed, TimeoutError, ValueError, TypeError):
            return

    def send_trades(self, socket, trades):
        for index in range(0, len(trades), 25):
            if self.stop.is_set():
                return
            socket.send(json.dumps({
                "channel": "market_trades",
                "events": [{"type": "update", "trades": trades[index:index + 25]}],
            }))
            self.stop.wait(0.04)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--trades", type=int, default=1_000)
    args = parser.parse_args()
    if not 1 <= args.trades <= 20_000:
        parser.error("--trades must be between 1 and 20,000.")

    fixture = SampleFeed(sample_trades(args.trades, recent_anchor()))
    with serve(fixture.handle, "127.0.0.1", args.port, close_timeout=1) as server:
        print(f"Serving {args.trades:,} sample trades at ws://127.0.0.1:{args.port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            fixture.stop.set()


if __name__ == "__main__":
    main()
