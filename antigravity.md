# Antigravity Project Context: Confluent Gateway Multi-Cluster Failover Demo

## Project Overview
This project demonstrates zero-downtime client switching between two Confluent Cloud Kafka clusters (Cluster A and Cluster B) using a local [Confluent Cloud Gateway](https://docs.confluent.io/cloud/current/cp-component/gateway/overview.html) proxy. 

## Core Architecture
- **Proxy**: Runs locally in Docker (`docker-compose.yaml`) exposing port `19092` to clients.
- **Routing**: `gateway.yaml` routes traffic to either Cluster A or Cluster B.
- **Failover Trigger**: `failover.sh` switches the active route by updating `gateway.yaml`, writes the active cluster to `.active_cluster`, and restarts the proxy container.
- **Clients**: 
  - `producer.py`: Generates and produces fake bank transactions continuously.
  - `consumer.py`: Consumes and displays transactions in a Rich terminal UI.

## Key Implementation Patterns
- **Authentication Failover Handling**: 
  - The gateway proxy passes TLS through, meaning when `gateway.yaml` changes the destination cluster, the client encounters an authentication failure against the new cluster using old credentials.
  - Both `producer.py` and `consumer.py` catch `KafkaError._AUTHENTICATION` in their `error_cb` callbacks and set a global `auth_failed = True` flag.
  - The main loop detects this flag, reads the new active cluster from the `.active_cluster` file, re-fetches the corresponding credentials from the `.env` file, and completely recreates the Kafka client instance to reconnect to the new cluster.
- **Python Environment**: Uses a local virtual environment named `.gateway-demo-env`.
- **UI Presentation**: CLI interfaces are built with the `rich` Python library for modern, colorful, and live-updating dashboards.

## Known Gotchas & Areas for Improvement
1. **Gateway Reload**: The `README.md` and `failover.sh` comments mention sending `SIGHUP` to the gateway container for a "hot-reload", but the actual `failover.sh` script executes `docker restart confluent-gateway`, which completely restarts the container and drops TCP connections. This should be addressed if true zero-downtime (hot-reloading) is the goal.
2. **Message Durability During Switch**: When the `producer.py` recreates its instance upon failover, any messages queued in the internal buffer of the old instance might be lost or trigger exceptions. The reconnection logic needs to handle inflight messages securely.
3. **Regex in `failover.sh`**: The `sed` commands used to switch the gateway route rely on brittle indentation and exact string matches. This could break if the YAML is reformatted.

## Coding Guidelines for this Project
- Maintain the rich CLI experience in all client scripts.
- Prefer explicit state management (like the `.active_cluster` file) when synchronizing external scripts with long-running Python processes.
- Do not introduce breaking changes to the `.env` structure since `setup.sh` relies on it.
- Always provide line-by-line logging or a clean dashboard to keep the user informed of cluster state during failovers.
