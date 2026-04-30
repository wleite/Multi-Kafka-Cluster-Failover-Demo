#!/usr/bin/env python3
"""
Confluent Gateway Demo – Continuous Bank Transaction Consumer
=============================================================
Consumes bank-transaction messages from the gateway at localhost:19092
indefinitely and renders them in a rich terminal table.

Press Ctrl+C to stop gracefully.
"""

import json
import signal
import sys
import time
from datetime import datetime

from confluent_kafka import Consumer, KafkaError, TopicPartition
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

# ── Configuration ────────────────────────────────────────────────────────────
BOOTSTRAP = "localhost:19092"
TOPIC = "bank-transactions"
GROUP_ID = "gateway-demo-consumer"
AUTO_OFFSET_RESET = "earliest"

# ── State ────────────────────────────────────────────────────────────────────
console = Console()
stats = {
    "consumed": 0,
    "errors": 0,
    "start_time": None,
    "last_partition": "–",
    "last_offset": "–",
}
recent_transactions: list[dict] = []
MAX_RECENT = 15  # keep the last N transactions visible


def format_amount(amount: float, currency: str) -> str:
    """Pretty-format a monetary amount."""
    symbols = {"USD": "$", "EUR": "€", "GBP": "£", "BRL": "R$", "JPY": "¥"}
    sym = symbols.get(currency, currency + " ")
    return f"{sym}{amount:,.2f}"


def render_dashboard():
    """Print a live snapshot of consumer status + recent messages."""
    console.clear()

    # ── Header ──
    console.print(
        Panel(
            Text("CONFLUENT GATEWAY DEMO", style="bold bright_white", justify="center"),
            subtitle="Bank Transaction Consumer",
            border_style="bright_green",
            padding=(1, 4),
        )
    )

    # ── Stats row ──
    elapsed = time.time() - stats["start_time"] if stats["start_time"] else 0
    rate = stats["consumed"] / elapsed if elapsed > 0 else 0.0

    st = Table(show_header=False, border_style="dim", expand=True)
    st.add_column("Metric", style="bold white", width=18)
    st.add_column("Value", style="cyan")
    st.add_column("Metric", style="bold white", width=18)
    st.add_column("Value", style="cyan")

    st.add_row(
        "Bootstrap", BOOTSTRAP,
        "Group ID", GROUP_ID,
    )
    st.add_row(
        "Messages", f"{stats['consumed']:,}",
        "Rate", f"{rate:.1f} msg/s",
    )
    st.add_row(
        "Last Partition", str(stats["last_partition"]),
        "Last Offset", str(stats["last_offset"]),
    )
    st.add_row(
        "Uptime", f"{elapsed:.0f}s",
        "Errors", f"[red]{stats['errors']}[/red]" if stats["errors"] else "0",
    )
    console.print(st)
    console.print()

    # ── Recent transactions table ──
    if recent_transactions:
        tt = Table(
            title="Recent Transactions",
            show_header=True,
            header_style="bold bright_green",
            border_style="green",
            expand=True,
        )
        tt.add_column("#", style="dim", width=5)
        tt.add_column("Time", width=12)
        tt.add_column("Account Holder", width=20)
        tt.add_column("Type", width=12)
        tt.add_column("Amount", justify="right", width=14)
        tt.add_column("Merchant", width=18)
        tt.add_column("Status", width=10)
        tt.add_column("Reference", width=16)

        for i, tx in enumerate(recent_transactions, 1):
            ts = tx.get("timestamp", "")
            try:
                ts = datetime.fromisoformat(ts).strftime("%H:%M:%S")
            except Exception:
                ts = ts[:12]

            status = tx.get("status", "")
            status_style = (
                "[green]approved[/green]"
                if status == "approved"
                else "[red]declined[/red]"
                if status == "declined"
                else f"[yellow]{status}[/yellow]"
            )

            tt.add_row(
                str(stats["consumed"] - len(recent_transactions) + i),
                ts,
                tx.get("account_holder", "–")[:20],
                tx.get("transaction_type", "–"),
                format_amount(tx.get("amount", 0), tx.get("currency", "USD")),
                tx.get("merchant", "–")[:18],
                status_style,
                tx.get("reference", "–"),
            )

        console.print(tt)
    else:
        console.print("[dim]Waiting for messages…[/dim]")

auth_failed = False

def main():
    global auth_failed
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
        active_prefix = "CLUSTER_A"
        if active_cluster_file.exists():
            active_prefix = active_cluster_file.read_text().strip()
        return os.environ.get(f"{active_prefix}_API_KEY", ""), os.environ.get(f"{active_prefix}_API_SECRET", "")

    def error_cb(err):
        global auth_failed
        if err.code() == KafkaError._AUTHENTICATION:
            console.print(f"  [yellow]⚠ Authentication failed (failover detected). Reconnecting...[/yellow]")
            auth_failed = True
        else:
            stats["errors"] += 1

    def create_consumer():
        sasl_username, sasl_password = get_credentials()
        consumer_conf = {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP_ID,
            "auto.offset.reset": AUTO_OFFSET_RESET,
            "enable.auto.commit": True,
            "client.id": "gateway-demo-consumer",
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": "PLAIN",
            "sasl.username": sasl_username,
            "sasl.password": sasl_password,
            "error_cb": error_cb,
        }
        c = Consumer(consumer_conf)
        c.subscribe([TOPIC])
        return c

    consumer = create_consumer()

    stats["start_time"] = time.time()
    running = True

    def _shutdown(sig, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    render_dashboard()

    try:
        while running:
            if auth_failed:
                auth_failed = False
                consumer.close()
                consumer = create_consumer()
                
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                render_dashboard()
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                stats["errors"] += 1
                console.print(f"[red]✗ Consumer error:[/red] {msg.error()}")
                continue

            # ── Decode message ──
            try:
                value = json.loads(msg.value().decode("utf-8"))
            except Exception:
                value = {"raw": msg.value().decode("utf-8", errors="replace")}

            stats["consumed"] += 1
            stats["last_partition"] = msg.partition()
            stats["last_offset"] = msg.offset()

            recent_transactions.append(value)
            if len(recent_transactions) > MAX_RECENT:
                recent_transactions.pop(0)

            render_dashboard()

    finally:
        console.print("\n[bright_green]Closing consumer…[/bright_green]")
        consumer.close()
        console.print(f"[green]✓ Done. Total consumed: {stats['consumed']:,}[/green]")


if __name__ == "__main__":
    main()
