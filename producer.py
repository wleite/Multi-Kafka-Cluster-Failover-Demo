#!/usr/bin/env python3
"""
Confluent Gateway Demo – Continuous Bank Transaction Producer
=============================================================
Produces realistic bank-transaction messages to the gateway at
localhost:19092 indefinitely.  Each message is a JSON object with
fields like account, amount, currency, merchant, timestamp, etc.

The producer also logs metadata returned by the broker so you can
tell which Confluent Cloud cluster is currently behind the gateway.

Press Ctrl+C to stop gracefully.
"""

import json
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from random import choice, randint, uniform

from confluent_kafka import Producer, KafkaError
from faker import Faker
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.live import Live
from rich.text import Text

# ── Configuration ────────────────────────────────────────────────────────────
BOOTSTRAP = "localhost:19092"
TOPIC = "bank-transactions"
LINGER_MS = 50
BATCH_SIZE = 16384
PRODUCE_INTERVAL = 1.0        # seconds between messages
FLUSH_EVERY = 10              # flush after N messages

# ── Faker & constants ────────────────────────────────────────────────────────
fake = Faker()
console = Console()

CURRENCIES = ["USD", "EUR", "GBP", "BRL", "JPY"]
TX_TYPES = ["purchase", "refund", "transfer", "withdrawal", "deposit"]
MERCHANTS = [
    "Amazon", "Starbucks", "Uber", "Apple Store", "Netflix",
    "Walmart", "Target", "Shell Gas", "Delta Airlines", "Spotify",
    "Google Cloud", "GitHub", "DoorDash", "Whole Foods", "Costco",
]
STATUSES = ["approved", "approved", "approved", "approved", "declined", "pending"]

# ── Stats ────────────────────────────────────────────────────────────────────
stats = {
    "produced": 0,
    "failed": 0,
    "last_broker": "n/a",
    "last_cluster_id": "n/a",
    "start_time": None,
    "disconnects": 0,
    "auth_errors": 0,
    "other_errors": 0,
}


def make_transaction() -> dict:
    """Generate a single random bank transaction."""
    return {
        "transaction_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "account_number": fake.bban(),
        "account_holder": fake.name(),
        "transaction_type": choice(TX_TYPES),
        "amount": round(uniform(1.50, 9999.99), 2),
        "currency": choice(CURRENCIES),
        "merchant": choice(MERCHANTS),
        "merchant_category": fake.bs(),
        "status": choice(STATUSES),
        "location": {
            "city": fake.city(),
            "country": fake.country_code(),
        },
        "card_last_four": str(randint(1000, 9999)),
        "reference": fake.bothify("REF-####-????").upper(),
    }


auth_failed = False

def error_cb(err):
    """Called on librdkafka errors."""
    global auth_failed
    if err.code() == KafkaError._AUTHENTICATION:
        stats["auth_errors"] += 1
        auth_failed = True
    elif err.code() in (KafkaError._TRANSPORT, KafkaError._ALL_BROKERS_DOWN):
        stats["disconnects"] += 1
    else:
        stats["other_errors"] += 1

def delivery_callback(err, msg):
    """Called once per produced message."""
    if err is not None:
        stats["failed"] += 1
        # console.print(f"  [red]✗ Delivery failed:[/red] {err}")
    else:
        stats["produced"] += 1
        # Extract broker metadata to show which cluster we hit
        broker = msg.leader_epoch()  # will be -1 if unsupported
        stats["last_broker"] = f"{msg.topic()}[{msg.partition()}]@offset={msg.offset()}"


from rich import box

def build_dashboard() -> Table:
    """Build a rich table summarising current producer stats."""
    elapsed = time.time() - stats["start_time"] if stats["start_time"] else 0
    rate = stats["produced"] / elapsed if elapsed > 0 else 0.0

    table = Table(
        title="🏦 Bank Transaction Producer Dashboard",
        show_header=False,
        border_style="bright_blue",
        box=box.ROUNDED,
        expand=True
    )
    table.add_column("Metric 1", style="bold white", justify="right")
    table.add_column("Value 1", style="green", justify="left")
    table.add_column("Metric 2", style="bold white", justify="right")
    table.add_column("Value 2", style="cyan", justify="left")

    table.add_row("Bootstrap:", BOOTSTRAP, "Topic:", TOPIC)
    table.add_row("Produced:", f"{stats['produced']:,}", "Rate:", f"{rate:.1f} msg/s")
    table.add_row("Uptime:", f"{elapsed:.0f}s", "Last Ack:", stats["last_broker"])
    
    table.add_section()
    
    disc = stats.get("disconnects", 0)
    auth = stats.get("auth_errors", 0)
    fail = stats.get("failed", 0)
    other = stats.get("other_errors", 0)
    
    table.add_row(
        "Disconnects:", f"[{'red' if disc else 'green'}]{disc}[/]",
        "Auth Errors:", f"[{'yellow' if auth else 'green'}]{auth}[/]"
    )
    table.add_row(
        "Delivery Failures:", f"[{'red' if fail else 'green'}]{fail}[/]",
        "Other Errors:", f"[{'red' if other else 'green'}]{other}[/]"
    )

    return table


def main():
    global auth_failed
    console.print(
        Panel(
            Text("CONFLUENT GATEWAY DEMO", style="bold bright_white", justify="center"),
            subtitle="Bank Transaction Producer",
            border_style="bright_blue",
            padding=(1, 4),
        )
    )
    console.print()

    # ── Load credentials from .env ──
    import os
    from pathlib import Path

    env_path = Path(__file__).parent / ".env"
    if env_path.exists():
        for line in env_path.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())

    active_cluster_file = Path(__file__).parent / ".active_cluster"
    
    def get_credentials():
        # Default to A
        active_prefix = "CLUSTER_A"
        if active_cluster_file.exists():
            active_prefix = active_cluster_file.read_text().strip()
        return os.environ.get(f"{active_prefix}_API_KEY", ""), os.environ.get(f"{active_prefix}_API_SECRET", "")

    def create_producer():
        sasl_username, sasl_password = get_credentials()
        producer_conf = {
            "bootstrap.servers": BOOTSTRAP,
            "linger.ms": LINGER_MS,
            "batch.size": BATCH_SIZE,
            "acks": "all",
            "client.id": "gateway-demo-producer",
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": "PLAIN",
            "sasl.username": sasl_username,
            "sasl.password": sasl_password,
            "error_cb": error_cb,
        }
        return Producer(producer_conf)

    producer = create_producer()
    stats["start_time"] = time.time()
    running = True

    def _shutdown(sig, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    console.print("[bright_blue]Starting producer → localhost:19092 …[/bright_blue]\n")

    count = 0
    with Live(build_dashboard(), console=console, refresh_per_second=2) as live:
        while running:
            if auth_failed:
                auth_failed = False
                producer = create_producer()
                
            tx = make_transaction()
            key = tx["account_number"]
            value = json.dumps(tx)

            try:
                producer.produce(
                    TOPIC,
                    key=key.encode("utf-8"),
                    value=value.encode("utf-8"),
                    callback=delivery_callback,
                )
            except BufferError:
                console.print("[yellow]⚠ Queue full – flushing…[/yellow]")
                producer.flush(10)
                continue

            count += 1
            if count % FLUSH_EVERY == 0:
                producer.flush(5)

            live.update(build_dashboard())
            time.sleep(PRODUCE_INTERVAL)

    console.print("\n[bright_blue]Flushing remaining messages…[/bright_blue]")
    producer.flush(30)
    console.print(f"[green]✓ Done. Total produced: {stats['produced']:,}[/green]")


if __name__ == "__main__":
    main()
