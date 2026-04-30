# 🚀 Confluent Gateway – Multi-Cluster Failover Demo

Demonstrate **zero-downtime** client switching between two Confluent Cloud
clusters using a local [Confluent Cloud Gateway](https://docs.confluent.io/cloud/current/cp-component/gateway/overview.html) proxy.

```
┌───────────┐         ┌──────────────────┐       ┌──────────────────┐
│  Producer  │────────▶│                  │──────▶│  Cluster A (AWS)  │
│  Consumer  │◀───────▶│   Gateway :19092 │       └──────────────────┘
└───────────┘         │  (Docker)        │       ┌──────────────────┐
                      │                  │──────▶│  Cluster B (Azure)  │
                      └──────────────────┘       └──────────────────┘
```

Clients connect to `localhost:19092` (PLAINTEXT).  The gateway terminates TLS
and authenticates to whichever Confluent Cloud cluster the route is pointing at.
Switching is a **one-line YAML change + SIGHUP** — clients never disconnect.

---

## 📋 Prerequisites

| Tool | Version | Purpose |
|---|---|---|
| **Docker** | ≥ 24.x | Run the gateway container |
| **Docker Compose** | ≥ 2.x | Orchestrate services |
| **Python** | ≥ 3.10 | Producer & consumer scripts |
| **pip** | ≥ 22.x | Install Python packages |
| **Confluent Cloud** | — | Two Kafka clusters with API keys |

> [!IMPORTANT]
> You need **two** Confluent Cloud Kafka clusters, each with its own API Key and
> Secret.  Both clusters must have a topic called `bank-transactions` created
> **before** running the demo.

---

## 🗂 Project Structure

```
.
├── docker-compose.yaml   # Gateway container definition
├── gateway.yaml          # Gateway routing config (two clusters)
├── producer.py           # Continuous bank-transaction producer
├── consumer.py           # Continuous bank-transaction consumer
├── setup.sh              # Interactive setup wizard (credentials)
├── failover.sh           # One-command failover switch
├── requirements.txt      # Python dependencies
├── .env.example          # Environment variable template
├── .gitignore            # Ignores .env, .venv, __pycache__
└── README.md             # This file
```

---

## ⚡ Quick Start

### Option A — Interactive Setup (recommended)

The setup wizard prompts you for all credentials step by step:

```bash
chmod +x setup.sh failover.sh
./setup.sh
```

### Option B — Manual Configuration

1. Copy the example env file and fill in your values:

```bash
cp .env.example .env
```

2. Edit `.env` with your real credentials:

```dotenv
CLUSTER_A_BOOTSTRAP_URL=pkc-xxxxx.us-west-2.aws.confluent.cloud:9092
CLUSTER_A_API_KEY=XXXXXXXXXXXXXXXX
CLUSTER_A_API_SECRET=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx

CLUSTER_B_BOOTSTRAP_URL=pkc-yyyyy.us-east-1.aws.confluent.cloud:9092
CLUSTER_B_API_KEY=YYYYYYYYYYYYYYYY
CLUSTER_B_API_SECRET=yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy
```

3. Edit `gateway.yaml` and replace the `<PLACEHOLDER>` values with your
   credentials from `.env`.

---

## 🐍 Python Environment Setup

```bash
# 1. Create a virtual environment
python3 -m venv .gateway-demo-env

# 2. Activate it
source .gateway-demo-env/bin/activate          # macOS / Linux
# .gateway-demo-env\Scripts\activate           # Windows (PowerShell)

# 3. Install dependencies
pip install -r requirements.txt
```

---

## 🐳 Step 1 — Start the Gateway

```bash
docker compose up -d
```

Verify the gateway is healthy:

```bash
docker compose ps
docker logs confluent-gateway --tail 20
```

You should see the gateway listening on port `19092`.

---

## 🏦 Step 2 — Run the Producer (Terminal 1)

```bash
source .gateway-demo-env/bin/activate
python producer.py
```

The producer will generate realistic bank transactions and send them through
`localhost:19092` continuously (1 msg/sec).  A live dashboard shows stats.

---

## 📥 Step 3 — Run the Consumer (Terminal 2)

```bash
source .gateway-demo-env/bin/activate
python consumer.py
```

The consumer reads from `bank-transactions` and renders a scrolling table of
recent transactions.

---

## 🔄 Step 4 — Trigger Failover (Terminal 3)

While the producer and consumer are running:

```bash
./failover.sh
```

This will:
1. Detect the currently active cluster (e.g. `cluster-a`)
2. Update `gateway.yaml` to route to the other cluster (`cluster-b`)
3. Send `SIGHUP` to the gateway container for a **hot-reload**

You can also specify a target explicitly:

```bash
./failover.sh cluster-b   # Switch to Cluster B
./failover.sh cluster-a   # Switch back to Cluster A
```

> [!TIP]
> Watch the producer and consumer terminals — they should keep running without
> any disconnection or error.  The gateway handles the reconnection transparently.

---

## 🧪 Verifying Zero-Downtime

1. **Producer**: Confirm no `Delivery failed` errors appear during the switch
2. **Consumer**: Messages continue to flow (there may be a brief pause of 1-2s)
3. **Gateway logs**: `docker logs confluent-gateway --tail 50` should show the
   config reload event

---

## 📝 How It Works

| Component | Role |
|---|---|
| `gateway.yaml` → `streamingDomains` | Defines connections to both Confluent Cloud clusters |
| `gateway.yaml` → `routes` | A single route on `localhost:19092` pointing to **one** domain |
| `failover.sh` | Edits the route's `streamingDomain` field and signals the container |
| `SIGHUP` | Tells the gateway to re-read `gateway.yaml` without restarting |

The gateway maintains client TCP connections while swapping the upstream
Kafka cluster in the background.

---

## 🛑 Cleanup

```bash
# Stop the gateway
docker compose down

# Deactivate venv
deactivate
```

---

## 📄 License

This demo is provided as-is for educational purposes.
