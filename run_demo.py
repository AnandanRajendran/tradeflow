"""Run an isolated Tradeflow demonstration and verify replay against Kafka and PostgreSQL."""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections import defaultdict
from contextlib import ExitStack
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import urlopen
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
from websockets.sync.server import serve

from demo_feed import PRODUCT, SampleFeed, recent_anchor, sample_trades
from trade_storage import connect_postgres

ROOT = Path(__file__).resolve().parent
TOPIC = "tradeflow.demo"
GROUP = "demo-storage"


def local_ports(count):
    with ExitStack() as opened:
        sockets = []
        for _ in range(count):
            listener = opened.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            sockets.append(listener)
        return [listener.getsockname()[1] for listener in sockets]


def wait_for(label, check, *, processes=(), timeout=75):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"Process exited while waiting for {label}.")
        try:
            result = check()
            if result:
                return result
        except (KafkaException, TimeoutError, URLError) as error:
            last_error = error
        time.sleep(0.2)
    raise TimeoutError(f"Timed out waiting for {label}.") from last_error


def stop(process):
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=25)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def start(exit_stack, logs, label, *args, **overrides):
    log = exit_stack.enter_context((logs / f"{label}.log").open("w"))
    process = subprocess.Popen(
        [sys.executable, *args], cwd=ROOT, env=dict(os.environ, **overrides),
        stdout=log, stderr=subprocess.STDOUT,
    )
    exit_stack.callback(stop, process)
    return process


def read_json(url):
    with urlopen(url, timeout=3) as response:
        return json.load(response)


def show_phase(name, detail, dashboard_url):
    print(f"{name} · {detail}", flush=True)
    if dashboard_url:
        input("Press Enter to continue the demo. ")


def stored_totals():
    with connect_postgres() as database:
        return database.execute(
            "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM trades WHERE product_id = %s",
            (PRODUCT,),
        ).fetchone()


def expected_candles(trades):
    buckets = defaultdict(list)
    for trade in trades:
        minute = datetime.fromisoformat(trade["time"]).replace(second=0, microsecond=0)
        buckets[minute].append(trade)

    candles = []
    for minute, rows in sorted(buckets.items()):
        ordered = sorted(rows, key=lambda row: (row["time"], row["trade_id"]))
        prices = [Decimal(row["price"]) for row in ordered]
        candles.append((
            minute, prices[0], max(prices), min(prices), prices[-1],
            sum(Decimal(row["size"]) for row in rows),
        ))
    return candles


def exercise_pipeline(logs, active, feed, trades, anchor, api_port, dashboard_port):
    replay_group = f"{GROUP}-replay"
    monitors = {}
    for group in (GROUP, replay_group):
        monitor = Consumer({
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "broker.address.family": "v4",
            "group.id": group,
            "enable.auto.commit": False,
            "log_level": 2,
        })
        active.callback(monitor.close)
        monitors[group] = monitor

    def log_end():
        _, high = monitors[GROUP].get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=3)
        return high

    def committed(group):
        result = monitors[group].committed([TopicPartition(TOPIC, 0)], timeout=3)[0]
        if result.error is not None:
            raise KafkaException(result.error)
        return result.offset

    api_url = f"http://127.0.0.1:{api_port}"
    api = start(active, logs, "api", "-m", "uvicorn", "trade_api:app", "--host", "127.0.0.1",
                "--port", str(api_port), "--no-access-log")
    query = urlencode({"start": anchor.isoformat(), "end": (anchor + timedelta(minutes=10)).isoformat()})
    candle_url = f"{api_url}/api/candles?{query}"
    wait_for("the HTTP API", lambda: read_json(candle_url), processes=(api,))
    dashboard_url = None
    if dashboard_port is not None:
        dashboard_url = f"http://127.0.0.1:{dashboard_port}"
        dashboard = start(
            active, logs, "dashboard", "-m", "streamlit", "run", "dashboard.py",
            "--server.headless=true", "--server.address=127.0.0.1",
            f"--server.port={dashboard_port}", "--browser.gatherUsageStats=false",
        )
        wait_for("Streamlit", lambda: urlopen(f"{dashboard_url}/_stcore/health", timeout=2).close() is None,
                 processes=(dashboard,))
        print(f"Dashboard · {dashboard_url}", flush=True)

    consumer = start(active, logs, "consumer-warmup", "trade_consumer.py")
    producer = start(active, logs, "producer", "coinbase_feed.py")
    warmup = feed.warmup
    wait_for("the warmup offset", lambda: committed(GROUP) == warmup, processes=(consumer, producer))
    baseline = stored_totals()
    if baseline[0] != warmup or log_end() != warmup:
        raise AssertionError("The initial Kafka and PostgreSQL counts differ.")
    show_phase("1. Live sample", f"{warmup:,} trades stored, Kafka lag 0.", dashboard_url)

    stop(consumer)
    feed.release.set()
    count = len(trades)
    wait_for("Kafka to receive the backlog", lambda: log_end() == count, processes=(producer,))
    backlog = count - warmup
    if stored_totals() != baseline or committed(GROUP) != warmup:
        raise AssertionError("The consumer advanced while stopped.")
    show_phase("2. Consumer paused", f"0 active consumers, Kafka lag {backlog:,}.", dashboard_url)

    began = time.monotonic()
    consumer = start(active, logs, "consumer-catchup", "trade_consumer.py")
    wait_for("the storage group to catch up", lambda: committed(GROUP) == count,
             processes=(consumer,), timeout=180)
    catchup_seconds = time.monotonic() - began
    expected = count, sum(Decimal(trade["size"]) for trade in trades)
    if log_end() != count or stored_totals() != expected:
        raise AssertionError("Catch-up did not store the exact sample totals.")
    candles = read_json(candle_url)
    actual_candles = [
        (datetime.fromisoformat(row["minute"]),
         *(Decimal(row[key]) for key in ("open", "high", "low", "close", "volume")))
        for row in candles["candles"]
    ]
    if candles["trade_count"] != count or actual_candles != expected_candles(trades):
        raise AssertionError("The HTTP candle values differ from the deterministic fixture.")
    show_phase("3. Consumer caught up",
               f"{backlog:,} trades in {catchup_seconds:.2f} s. Kafka lag 0.", dashboard_url)

    stop(consumer)
    replay_values = read_json(candle_url)
    began = time.monotonic()
    replay = start(active, logs, "consumer-replay", "trade_consumer.py", KAFKA_STORAGE_GROUP=replay_group)
    wait_for("the replay group to finish", lambda: committed(replay_group) == count,
             processes=(replay,), timeout=180)
    replay_seconds = time.monotonic() - began
    stop(replay)
    if stored_totals() != expected or read_json(candle_url) != replay_values:
        raise AssertionError("Replay changed stored totals or candles.")
    show_phase("4. Replay verified",
               f"{count:,} Kafka records replayed in {replay_seconds:.2f} s. Trade totals and candles identical.",
               dashboard_url)
    print(
        f"Catch-up: {backlog / catchup_seconds:,.0f} records/s. "
        f"Replay: {count / replay_seconds:,.0f} records/s. "
        "Timing includes consumer startup and offset confirmation.",
        flush=True,
    )


def run(count, watch):
    kafka_port, postgres_port, api_port, dashboard_port = local_ports(4)
    project = f"tradeflow-demo-{uuid4().hex[:10]}"
    compose = ["docker", "compose", "-f", str(ROOT / "compose.yaml"), "-p", project]
    with tempfile.TemporaryDirectory(prefix="tradeflow-demo-") as temporary:
        logs = Path(temporary)
        anchor = recent_anchor()
        trades = sample_trades(count, anchor)
        feed = SampleFeed(trades, warmup=max(10, min(100, count // 5)))
        with serve(feed.handle, "127.0.0.1", 0, close_timeout=1) as server:
            os.environ.update(
                KAFKA_PORT=str(kafka_port), KAFKA_BOOTSTRAP_SERVERS=f"localhost:{kafka_port}",
                KAFKA_TOPIC=TOPIC, KAFKA_STORAGE_GROUP=GROUP, TRADE_STORAGE="postgres",
                POSTGRES_PORT=str(postgres_port), POSTGRES_DB="tradeflow", POSTGRES_USER="tradeflow",
                POSTGRES_PASSWORD="tradeflow-local", COINBASE_PRODUCT_ID=PRODUCT,
                COINBASE_WS_URL=f"ws://127.0.0.1:{server.socket.getsockname()[1]}",
                PRODUCER_OUTBOX_PATH=str(logs / "outbox.db"),
                TRADE_API_URL=f"http://127.0.0.1:{api_port}",
            )
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                subprocess.run([*compose, "up", "-d", "--wait", "broker", "postgres"],
                               cwd=ROOT, check=True, timeout=150)
                for task in ("init-topic", "migrate-postgres"):
                    subprocess.run([*compose, "run", "--rm", task], cwd=ROOT, check=True, timeout=60)
                with ExitStack() as active:
                    exercise_pipeline(logs, active, feed, trades, anchor, api_port,
                                      dashboard_port if watch else None)
            except BaseException:
                for log in sorted(logs.glob("*.log")):
                    lines = log.read_text(errors="replace").splitlines()[-8:]
                    print(f"\n{log.name}\n" + "\n".join(lines), file=sys.stderr)
                raise
            finally:
                feed.stop.set()
                server.shutdown()
                thread.join(timeout=5)
                result = subprocess.run([*compose, "down", "--volumes", "--remove-orphans"],
                                        cwd=ROOT, timeout=45)
                if result.returncode:
                    print(f"Cleanup failed for temporary Compose project {project}.", file=sys.stderr)
                    if sys.exception() is None:
                        result.check_returncode()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trades", type=int, default=1_000)
    parser.add_argument("--watch", action="store_true", help="Open the printed dashboard URL and step through each phase.")
    args = parser.parse_args()
    if not 25 <= args.trades <= 5_000:
        parser.error("--trades must be between 25 and 5,000.")
    run(args.trades, args.watch)


if __name__ == "__main__":
    main()
