#!/usr/bin/env bash
# =============================================================================
# create-topics.sh
#
# Creates sample business topics on the DC cluster (active site) and
# verifies that MirrorMaker 2 has mirrored them to the DR cluster.
#
# Usage:
#   ./scripts/create-topics.sh
#
# Prerequisites:
#   docker compose up -d  (all brokers must be healthy)
# =============================================================================
set -euo pipefail

DC_BROKER="dc-broker-1:9092"
DR_BROKER="dr-broker-1:9092"
TOPICS=("app.orders" "app.payments" "business.notifications")
REPLICATION=3
PARTITIONS=6

# ── Colour helpers ─────────────────────────────────────────────────────────────
GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
info()    { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

# ── Wait for DC cluster to be ready ───────────────────────────────────────────
info "Waiting for DC cluster to be ready..."
for i in $(seq 1 30); do
  if docker exec dc-broker-1 kafka-broker-api-versions \
       --bootstrap-server "$DC_BROKER" &>/dev/null; then
    info "DC cluster is ready."
    break
  fi
  if [[ $i -eq 30 ]]; then
    error "DC cluster did not become ready in time."
  fi
  sleep 5
done

# ── Create topics on DC ────────────────────────────────────────────────────────
info "Creating topics on DC cluster..."
for topic in "${TOPICS[@]}"; do
  if docker exec dc-broker-1 kafka-topics \
       --bootstrap-server "$DC_BROKER" \
       --list | grep -q "^${topic}$"; then
    warn "Topic '$topic' already exists on DC – skipping."
  else
    docker exec dc-broker-1 kafka-topics \
      --bootstrap-server "$DC_BROKER" \
      --create \
      --topic "$topic" \
      --partitions "$PARTITIONS" \
      --replication-factor "$REPLICATION"
    info "Created: $topic"
  fi
done

# ── Produce 10 test messages to each topic on DC ──────────────────────────────
info "Producing test messages to DC topics..."
for topic in "${TOPICS[@]}"; do
  for i in $(seq 1 10); do
    echo "msg-${i}:dc-$(date +%s%N)" | docker exec -i dc-broker-1 \
      kafka-console-producer \
        --bootstrap-server "$DC_BROKER" \
        --topic "$topic" \
        --property "parse.key=true" \
        --property "key.separator=:" 2>/dev/null
  done
  info "Sent 10 messages to DC/$topic"
done

# ── Wait for MM2 to mirror topics to DR ───────────────────────────────────────
info "Waiting up to 60 s for MM2 to mirror topics to DR..."
for i in $(seq 1 12); do
  # IdentityReplicationPolicy: mirrored topic names are identical to source names
  MIRRORED=$(docker exec dr-broker-1 kafka-topics \
    --bootstrap-server "$DR_BROKER" \
    --list 2>/dev/null | grep -cE "^(app|business)\." || true)

  if [[ "$MIRRORED" -ge "${#TOPICS[@]}" ]]; then
    info "MM2 has created $MIRRORED mirrored topic(s) on DR."
    break
  fi
  if [[ $i -eq 12 ]]; then
    warn "Mirrored topics not found yet – MM2 may still be starting up."
    warn "Re-run this script or check: docker compose logs mm2-dr-1"
  fi
  sleep 5
done

# ── List all topics on both clusters ──────────────────────────────────────────
echo ""
info "DC cluster topics:"
docker exec dc-broker-1 kafka-topics \
  --bootstrap-server "$DC_BROKER" \
  --list

echo ""
info "DR cluster topics (mirrored topics have identical names – no alias prefix):"
docker exec dr-broker-1 kafka-topics \
  --bootstrap-server "$DR_BROKER" \
  --list

info "Done. Use scripts/smoke-test.sh to verify message replication."
