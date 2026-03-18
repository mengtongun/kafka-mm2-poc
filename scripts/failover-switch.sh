#!/usr/bin/env bash
# =============================================================================
# failover-switch.sh
#
# Manages active-passive role switching between DC and DR via the
# Kafka Connect REST API.  No container restarts needed – connectors are
# created / deleted on the running Connect clusters.
#
# Operations:
#   failover   – DC is unavailable; activate DR→DC replication on DR workers
#   failback   – DC is restored; re-activate DC→DR replication on DC workers
#   status     – Show connector status on both Connect clusters
#
# REST endpoints (exposed on host):
#   DC-side Connect:  http://localhost:18083  (mm2-dc-1)
#   DR-side Connect:  http://localhost:28083  (mm2-dr-1)
#
# Usage:
#   ./scripts/failover-switch.sh failover
#   ./scripts/failover-switch.sh failback
#   ./scripts/failover-switch.sh status
# =============================================================================
set -euo pipefail

OPERATION="${1:-status}"

DC_CONNECT="http://localhost:18083"
DR_CONNECT="http://localhost:28083"

DC_CONNECTORS_DIR="./config/mm2/dc/connectors"
DR_CONNECTORS_DIR="./config/mm2/dr/connectors"

DC_BROKER="dc-broker-1:9092"
DR_BROKER="dr-broker-1:9092"

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; BLUE='\033[0;34m'; NC='\033[0m'
info()    { echo -e "${GREEN}[INFO]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}    $*"; }
error()   { echo -e "${RED}[ERROR]${NC}   $*"; exit 1; }
section() { echo -e "\n${BLUE}══════ $* ══════${NC}"; }

# ── Helper: wait for a Connect REST API to respond ───────────────────────────
wait_for_connect() {
  local url="$1" label="$2"
  info "Waiting for $label Connect REST API at $url ..."
  local i=0
  until curl -sf "$url/connectors" > /dev/null 2>&1; do
    sleep 2
    i=$((i+1))
    [[ $i -ge 30 ]] && error "$label Connect REST API not reachable after 60s"
  done
  info "$label Connect REST API is ready."
}

# ── Helper: register all connectors from a directory ─────────────────────────
register_connectors() {
  local connect_url="$1" dir="$2"
  for f in "$dir"/*.json; do
    [[ -f "$f" ]] || continue
    NAME=$(grep -o '"name" *: *"[^"]*"' "$f" | sed 's/.*"\([^"]*\)".*/\1/')
    if curl -sf "$connect_url/connectors/$NAME" > /dev/null 2>&1; then
      info "  [$NAME] already registered."
    else
      info "  Creating [$NAME]..."
      curl -s -X POST "$connect_url/connectors" \
        -H 'Content-Type: application/json' -d @"$f" | python3 -m json.tool 2>/dev/null || true
    fi
  done
}

# ── Helper: delete all connectors from a Connect cluster ─────────────────────
delete_connectors() {
  local connect_url="$1" label="$2"
  info "Deleting all connectors from $label Connect cluster..."
  local connectors
  connectors=$(curl -sf "$connect_url/connectors" 2>/dev/null || echo "[]")
  echo "$connectors" | tr -d '[]"' | tr ',' '\n' | grep -v '^$' | while read -r name; do
    name=$(echo "$name" | tr -d ' ')
    [[ -z "$name" ]] && continue
    info "  Deleting [$name]..."
    curl -s -X DELETE "$connect_url/connectors/$name"
    echo
  done
}

# ── Helper: show consumer group lag ──────────────────────────────────────────
show_lag() {
  local broker="$1" label="$2"
  section "$label consumer group lag"
  docker exec "${broker%:*}" kafka-consumer-groups \
    --bootstrap-server "$broker" \
    --list 2>/dev/null | grep "mm2\|connect" | while read -r group; do
      echo "Group: $group"
      docker exec "${broker%:*}" kafka-consumer-groups \
        --bootstrap-server "$broker" \
        --describe --group "$group" 2>/dev/null || true
      echo ""
    done
}

case "$OPERATION" in

  # ─────────────────────────────────────────────────────────────────────────
  failover)
    section "FAILOVER: Promoting DR to active (primary)"
    warn "This stops DC→DR replication and starts DR→DC (failback) replication."
    warn "Ensure DC cluster is actually down or isolated before proceeding."
    read -r -p "Proceed? [y/N] " confirm
    [[ "$confirm" =~ ^[Yy]$ ]] || { info "Cancelled."; exit 0; }

    # Stop DC-side connectors (DC may be down – best-effort)
    info "Attempting to stop DC→DR connectors on DC Connect workers..."
    if curl -sf "$DC_CONNECT/connectors" > /dev/null 2>&1; then
      delete_connectors "$DC_CONNECT" "DC"
    else
      warn "DC Connect REST API unreachable – skipping DC connector cleanup."
    fi

    # Start DR→DC replication on DR Connect workers
    wait_for_connect "$DR_CONNECT" "DR"
    info "Starting DR→DC (failback) replication on DR Connect workers..."
    register_connectors "$DR_CONNECT" "$DR_CONNECTORS_DIR"

    info ""
    info "FAILOVER COMPLETE."
    info "DR is now the active (primary) cluster."
    info "DR→DC replication is active so DC can be rebuilt or resync'd."
    info ""
    info "Next steps:"
    info "  1. Point producers/consumers to DR brokers:"
    info "     dr-broker-1:9092,dr-broker-2:9092,dr-broker-3:9092"
    info "  2. Monitor in Kafka UI → DR-Cluster → Connect → mm2-dr"
    info "  3. When DC is restored, run: ./scripts/failover-switch.sh failback"
    ;;

  # ─────────────────────────────────────────────────────────────────────────
  failback)
    section "FAILBACK: Promoting DC back to active (primary)"
    warn "This stops DR→DC replication and re-activates DC→DR replication."
    warn "DC cluster must be healthy before proceeding."
    read -r -p "Proceed? [y/N] " confirm
    [[ "$confirm" =~ ^[Yy]$ ]] || { info "Cancelled."; exit 0; }

    # Stop DR→DC connectors
    wait_for_connect "$DR_CONNECT" "DR"
    info "Stopping DR→DC connectors on DR Connect workers..."
    delete_connectors "$DR_CONNECT" "DR"

    # Re-start DC→DR replication on DC Connect workers
    wait_for_connect "$DC_CONNECT" "DC"
    info "Re-activating DC→DR replication on DC Connect workers..."
    register_connectors "$DC_CONNECT" "$DC_CONNECTORS_DIR"

    info ""
    info "FAILBACK COMPLETE."
    info "DC is active (primary) again. MM2 is replicating DC → DR."
    info ""
    info "Next steps:"
    info "  1. Verify lag: ./scripts/failover-switch.sh status"
    info "  2. Once lag is near zero, switch producers/consumers back to DC."
    ;;

  # ─────────────────────────────────────────────────────────────────────────
  status)
    section "CONNECT CLUSTER STATUS"

    for endpoint_label in "${DC_CONNECT}:DC-side" "${DR_CONNECT}:DR-side"; do
      url="${endpoint_label%%:*}"
      # handle the colon in URL
      url="${DC_CONNECT}"
      label="DC-side"
      if [[ "$endpoint_label" == *"DR"* ]]; then
        url="${DR_CONNECT}"
        label="DR-side"
      fi

      echo ""
      info "$label Connect workers ($url):"
      if curl -sf "$url/connectors" > /dev/null 2>&1; then
        connectors=$(curl -s "$url/connectors?expand=status" 2>/dev/null)
        echo "$connectors" | python3 -m json.tool 2>/dev/null || echo "$connectors"
      else
        warn "  $label Connect REST API unreachable."
      fi
    done

    echo ""
    show_lag "$DC_BROKER" "DC cluster" || warn "Could not reach DC broker."
    show_lag "$DR_BROKER" "DR cluster" || warn "Could not reach DR broker."
    ;;

  *)
    error "Unknown operation: $OPERATION. Use: failover | failback | status"
    ;;
esac
