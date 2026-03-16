#!/usr/bin/env bash
# =============================================================================
# smoke-test.sh
#
# End-to-end verification:
#   1. Produce messages to DC primary topic.
#   2. Confirm those messages appear in the mirrored DR topic.
#   3. Check consumer-group offset lag between DC source and DR mirror.
#
# Usage:
#   ./scripts/smoke-test.sh [TOPIC]
#   Default TOPIC = app.orders
# =============================================================================
set -euo pipefail

TOPIC="${1:-app.orders}"
MIRRORED_TOPIC="${TOPIC}"   # IdentityReplicationPolicy: same name on both clusters
DC_BROKER="dc-broker-1:9092"
DR_BROKER="dr-broker-1:9092"
MSG_COUNT=5

GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error() { echo -e "${RED}[ERROR]${NC} $*"; exit 1; }

TIMESTAMP=$(date +%s)

# ── Step 1 : Produce messages to DC ───────────────────────────────────────────
info "Producing $MSG_COUNT messages to DC/$TOPIC ..."
for i in $(seq 1 $MSG_COUNT); do
  echo "smoke-test-${TIMESTAMP}-msg-${i}" | docker exec -i dc-broker-1 \
    kafka-console-producer \
      --bootstrap-server "$DC_BROKER" \
      --topic "$TOPIC" 2>/dev/null
done
info "Messages sent."

# ── Step 2 : Wait for DR mirror to receive them ───────────────────────────────
info "Waiting up to 60 s for messages to appear in DR/$MIRRORED_TOPIC ..."
RECEIVED=0
for attempt in $(seq 1 12); do
  RECEIVED=$(docker exec dr-broker-1 kafka-console-consumer \
    --bootstrap-server "$DR_BROKER" \
    --topic "$MIRRORED_TOPIC" \
    --from-beginning \
    --timeout-ms 5000 \
    --max-messages 1000 2>/dev/null | grep -c "smoke-test-${TIMESTAMP}" || true)

  if [[ "$RECEIVED" -ge "$MSG_COUNT" ]]; then
    info "SUCCESS: Found $RECEIVED/$MSG_COUNT expected messages on DR."
    break
  fi
  if [[ $attempt -eq 12 ]]; then
    error "FAIL: Only found $RECEIVED/$MSG_COUNT messages on DR after 60 s. Check MM2 logs."
  fi
  sleep 5
done

# ── Step 3 : Consumer group offset check ─────────────────────────────────────
info "Consumer group offset summary on DC (source):"
docker exec dc-broker-1 kafka-consumer-groups \
  --bootstrap-server "$DC_BROKER" \
  --list 2>/dev/null | grep -v "^$" | while read -r group; do
    docker exec dc-broker-1 kafka-consumer-groups \
      --bootstrap-server "$DC_BROKER" \
      --describe --group "$group" 2>/dev/null | grep "$TOPIC" || true
  done

info "MirrorMaker 2 internal consumer groups on DR (should show near-zero lag):"
docker exec dr-broker-1 kafka-consumer-groups \
  --bootstrap-server "$DR_BROKER" \
  --list 2>/dev/null | grep "mm2" | while read -r group; do
    docker exec dr-broker-1 kafka-consumer-groups \
      --bootstrap-server "$DR_BROKER" \
      --describe --group "$group" 2>/dev/null || true
  done

info "Smoke test completed successfully."
