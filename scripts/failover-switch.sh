#!/usr/bin/env bash
# =============================================================================
# failover-switch.sh
#
# Manages active-passive role switching between DC and DR.
#
# Operations:
#   failover   – DC is unavailable; promote DR to active (primary)
#   failback   – DC is restored; promote DC back to active (primary)
#   status     – Show current replication status on all MM2 workers
#
# How it works:
#   MM2 replication direction is controlled by the mm2.properties configs
#   mounted inside each container.  This script swaps the configs by
#   rewriting the enabled flags and restarting only the MM2 containers
#   (brokers remain untouched).
#
# Usage:
#   ./scripts/failover-switch.sh failover
#   ./scripts/failover-switch.sh failback
#   ./scripts/failover-switch.sh status
# =============================================================================
set -euo pipefail

OPERATION="${1:-status}"
DC_BROKER="dc-broker-1:9092"
DR_BROKER="dr-broker-1:9092"
DC_MM2_CONFIG="./config/mm2/dc/mm2.properties"
DR_MM2_CONFIG="./config/mm2/dr/mm2.properties"

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; BLUE='\033[0;34m'; NC='\033[0m'
info()    { echo -e "${GREEN}[INFO]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}    $*"; }
error()   { echo -e "${RED}[ERROR]${NC}   $*"; exit 1; }
section() { echo -e "\n${BLUE}══════ $* ══════${NC}"; }

# ── Helper: update a property value in a .properties file ────────────────────
set_property() {
  local file="$1" key="$2" value="$3"
  if grep -q "^${key}" "$file"; then
    sed -i.bak "s|^${key}.*|${key} = ${value}|" "$file"
  else
    echo "${key} = ${value}" >> "$file"
  fi
  info "  $file  →  $key = $value"
}

# ── Helper: show MM2 replication lag via consumer group describe ──────────────
show_lag() {
  local broker="$1" label="$2"
  section "$label MM2 consumer group lag"
  docker exec "${broker%:*}" kafka-consumer-groups \
    --bootstrap-server "$broker" \
    --list 2>/dev/null | grep "mm2" | while read -r group; do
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
    warn "This will stop DC→DR replication and enable DR→DC replication."
    warn "Ensure DC cluster is actually down or isolated before proceeding."
    read -r -p "Proceed? [y/N] " confirm
    [[ "$confirm" =~ ^[Yy]$ ]] || { info "Cancelled."; exit 0; }

    # DC-side MM2 config: disable primary direction, enable failback direction
    info "Updating DC-side MM2 config..."
    set_property "$DC_MM2_CONFIG" "dc->dr.enabled" "false"
    set_property "$DC_MM2_CONFIG" "dr->dc.enabled" "true"

    # DR-side MM2 config: disable primary direction, enable failback direction
    info "Updating DR-side MM2 config..."
    set_property "$DR_MM2_CONFIG" "dc->dr.enabled" "false"
    set_property "$DR_MM2_CONFIG" "dr->dc.enabled" "true"

    info "Restarting MM2 workers to apply new config..."
    docker compose restart mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2

    info ""
    info "FAILOVER COMPLETE."
    info "DR is now the active (primary) cluster."
    info "DR→DC replication is active so DC can be rebuilt or resync'd."
    info ""
    info "Next steps:"
    info "  1. Point producers/consumers to DR bootstrap:"
    info "     dr-broker-1:9092,dr-broker-2:9092,dr-broker-3:9092"
    info "  2. Topic names on DR are prefixed 'dc.' (e.g. dc.app.orders)."
    info "     Update consumer topic names accordingly."
    info "  3. When DC is restored, run: ./scripts/failover-switch.sh failback"
    ;;

  # ─────────────────────────────────────────────────────────────────────────
  failback)
    section "FAILBACK: Promoting DC back to active (primary)"
    warn "This re-enables DC as primary and disables DR-primary mode."
    warn "DC cluster must be healthy before proceeding."
    read -r -p "Proceed? [y/N] " confirm
    [[ "$confirm" =~ ^[Yy]$ ]] || { info "Cancelled."; exit 0; }

    # Restore DC-side MM2 config to original state
    info "Restoring DC-side MM2 config..."
    set_property "$DC_MM2_CONFIG" "dc->dr.enabled" "true"
    set_property "$DC_MM2_CONFIG" "dr->dc.enabled" "false"

    # Restore DR-side MM2 config to original state
    info "Restoring DR-side MM2 config..."
    set_property "$DR_MM2_CONFIG" "dc->dr.enabled" "true"
    set_property "$DR_MM2_CONFIG" "dr->dc.enabled" "false"

    info "Restarting MM2 workers to apply restored config..."
    docker compose restart mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2

    info ""
    info "FAILBACK COMPLETE."
    info "DC is active (primary) again. MM2 is replicating DC → DR."
    info ""
    info "Next steps:"
    info "  1. Verify MM2 lag is catching up: ./scripts/failover-switch.sh status"
    info "  2. Once lag is near zero, switch producers/consumers back to DC."
    ;;

  # ─────────────────────────────────────────────────────────────────────────
  status)
    section "CURRENT MM2 REPLICATION STATUS"

    info "MM2 config – DC workers (config/mm2/dc/mm2.properties):"
    grep -E "enabled" "$DC_MM2_CONFIG" | sed 's/^/  /'

    echo ""
    info "MM2 config – DR workers (config/mm2/dr/mm2.properties):"
    grep -E "enabled" "$DR_MM2_CONFIG" | sed 's/^/  /'

    echo ""
    info "Running MM2 containers:"
    docker compose ps mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2 2>/dev/null || \
      docker ps --filter "name=mm2" --format "table {{.Names}}\t{{.Status}}"

    echo ""
    show_lag "$DC_BROKER" "DC cluster" || warn "Could not reach DC broker."
    show_lag "$DR_BROKER" "DR cluster" || warn "Could not reach DR broker."
    ;;

  *)
    error "Unknown operation: $OPERATION. Use: failover | failback | status"
    ;;
esac
