#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# Confluent Gateway Demo – Failover Script
# ─────────────────────────────────────────────────────────────────────────────
# Switches the active route in gateway.yaml from one cluster to the other
# and sends SIGHUP to the gateway container so it hot-reloads the config.
#
# Usage:  ./failover.sh [cluster-a|cluster-b]
#         ./failover.sh           ← auto-toggles between a ↔ b
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GATEWAY_YAML="$SCRIPT_DIR/gateway.yaml"
CONTAINER_NAME="confluent-gateway"

# ── Colors ───────────────────────────────────────────────────────────────────
BOLD="\033[1m"
CYAN="\033[36m"
GREEN="\033[32m"
YELLOW="\033[33m"
RED="\033[31m"
RESET="\033[0m"

# ── Detect current active cluster ────────────────────────────────────────────
# In the new schema, the route's streamingDomain is:
#   streamingDomain:
#     # ... comments ...
#     name: cluster-a
#     bootstrapServerId: cluster-a-bootstrap
CURRENT_BOOTSTRAP_ID=$(grep 'bootstrapServerId:' "$GATEWAY_YAML" | awk '{print $2}')
CURRENT=${CURRENT_BOOTSTRAP_ID%-bootstrap}
echo -e "${CYAN}${BOLD}Current active cluster:${RESET} ${YELLOW}${CURRENT}${RESET}"

# ── Determine target ────────────────────────────────────────────────────────
if [[ -n "${1:-}" ]]; then
  TARGET="$1"
else
  # Auto-toggle
  if [[ "$CURRENT" == "cluster-a" ]]; then
    TARGET="cluster-b"
  else
    TARGET="cluster-a"
  fi
fi

if [[ "$TARGET" == "$CURRENT" ]]; then
  echo -e "${YELLOW}Already on ${TARGET} – nothing to do.${RESET}"
  exit 0
fi

echo -e "${GREEN}${BOLD}Switching to:${RESET} ${GREEN}${TARGET}${RESET}"

# ── Derive bootstrap server IDs ─────────────────────────────────────────────
CURRENT_BOOTSTRAP_ID="${CURRENT}-bootstrap"
TARGET_BOOTSTRAP_ID="${TARGET}-bootstrap"

# ── Update gateway.yaml (only the route's streamingDomain block) ─────────────
# bootstrapServerId is unique to the route section, so it's safe to replace globally.
# For the name field, we use the bootstrapServerId line as context to target only
# the route's streamingDomain.name (not the streaming domain definitions).
# Create a temporary file to preserve inode for Docker hot-reload detection
sed "s/bootstrapServerId: ${CURRENT_BOOTSTRAP_ID}/bootstrapServerId: ${TARGET_BOOTSTRAP_ID}/" "$GATEWAY_YAML" | \
sed "s/^        name: ${CURRENT}$/        name: ${TARGET}/" > "$GATEWAY_YAML.tmp"

# OVERWRITE the original file (preserves inode)
cat "$GATEWAY_YAML.tmp" > "$GATEWAY_YAML"
rm "$GATEWAY_YAML.tmp"

# Write active cluster to file for client auto-reconnect
if [[ "$TARGET" == "cluster-a" ]]; then
  echo "CLUSTER_A" > .active_cluster
else
  echo "CLUSTER_B" > .active_cluster
fi

echo -e "${GREEN}✓ gateway.yaml and .active_cluster updated${RESET}"

# ── Hot-reload the gateway container ─────────────────────────────────────────
echo -e "${CYAN}Restarting container '${CONTAINER_NAME}' to drop sticky connections…${RESET}"

if docker restart "$CONTAINER_NAME" > /dev/null; then
  echo -e "${GREEN}${BOLD}✓ Failover complete!${RESET}"
  echo -e "  Route now points to ${GREEN}${BOLD}${TARGET}${RESET}"
  echo -e "  Clients should reconnect transparently within a few seconds."
else
  echo -e "${RED}✗ Could not restart container '${CONTAINER_NAME}'.${RESET}"
  echo -e "  Is the gateway running? Try: ${YELLOW}docker compose up -d${RESET}"
  exit 1
fi
