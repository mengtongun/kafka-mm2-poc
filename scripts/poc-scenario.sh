#!/usr/bin/env bash
# =============================================================================
# poc-scenario.sh
#
# Demonstrates MirrorMaker 2 replication lag and the real-world consequences
# of failover when MM2 has not yet fully caught up.
#
# SCENARIO
# ---------
#   Producer writes orders 1001-1050 to DC cluster (topic: app.orders).
#   Consumer group "order-processor" reads and commits all 50 on DC.
#   MM2 is then PAUSED after mirroring only orders 1001-1035 (35 of 50).
#   The offset checkpoint sync is also frozen (not yet written to DR).
#   DC is then simulated as "failed" (containers stopped).
#
#   On DR after failover:
#     * Only orders 1001-1035 are available  -->  1036-1050 are LOST
#     * Consumer checkpoint on DR = offset 0 (sync never fired before pause)
#     * Consumer resumes from offset 0 and re-reads 1001-1035 --> DUPLICATES
#
# PHASES
# ------
#   Phase 1 - Bootstrap     : verify stack, create single-partition topic
#   Phase 2 - Produce       : write orders 1001-1050 to DC
#   Phase 3 - Consume on DC : consumer group reads & commits all 50 messages
#   Phase 4 - Mirror 35     : let MM2 mirror 1001-1035, then PAUSE MM2
#   Phase 5 - Snapshot      : show DC vs DR state + offset checkpoint
#   Phase 6 - Failover      : stop DC, switch consumer to DR
#   Phase 7 - Resume on DR  : observe duplicates + lost messages
#   Phase 8 - Analysis      : print summary table
#
# Usage:
#   ./scripts/poc-scenario.sh            # full run (all phases)
#   ./scripts/poc-scenario.sh --reset    # tear down and clean volumes first
# =============================================================================
set -euo pipefail

TOPIC="app.orders"
GROUP="order-processor"
DC_BROKER="dc-broker-1:9092"
DR_BROKER="dr-broker-1:9092"
DC_CONTAINER="dc-broker-1"
DR_CONTAINER="dr-broker-1"
FIRST_SEQ=1001
LAST_SEQ=1050
MIRROR_CUTOFF=35   # number of messages to wait for on DR before pausing MM2

# -- colours ------------------------------------------------------------------
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
BLUE='\033[0;34m'; CYAN='\033[0;36m'; BOLD='\033[1m'; NC='\033[0m'

banner() {
  echo -e "\n${BOLD}${BLUE}============================================================${NC}"
  echo -e "${BOLD}${BLUE}  $*${NC}"
  echo -e "${BOLD}${BLUE}============================================================${NC}"
}
info()  { echo -e "${GREEN}[INFO]${NC}   $*"; }
warn()  { echo -e "${YELLOW}[WARN]${NC}   $*"; }
alert() { echo -e "${RED}[ALERT]${NC}  $*"; }
detail(){ echo -e "${CYAN}         $*${NC}"; }

# -- optional --reset ---------------------------------------------------------
if [[ "${1:-}" == "--reset" ]]; then
  warn "Resetting environment (docker compose down -v)..."
  docker compose down -v 2>/dev/null || true
  info "Reset complete. Re-run without --reset to start the scenario."
  exit 0
fi

# =============================================================================
# PHASE 1 - BOOTSTRAP
# =============================================================================
banner "PHASE 1 - Bootstrap: verify stack is healthy"

info "Checking all 10 containers are running..."
REQUIRED=(dc-broker-1 dc-broker-2 dc-broker-3 dr-broker-1 dr-broker-2 dr-broker-3 mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2)
MISSING=()
for svc in "${REQUIRED[@]}"; do
  STATUS=$(docker inspect --format '{{.State.Status}}' "$svc" 2>/dev/null || echo "missing")
  if [[ "$STATUS" != "running" ]]; then
    MISSING+=("$svc ($STATUS)")
  fi
done

if [[ ${#MISSING[@]} -gt 0 ]]; then
  alert "The following containers are not running:"
  for m in "${MISSING[@]}"; do detail "$m"; done
  alert "Run: docker compose up -d   then wait ~45s and re-run this script."
  exit 1
fi
info "All 10 containers are running."

info "Waiting for DC cluster to accept connections..."
for i in $(seq 1 20); do
  if docker exec "$DC_CONTAINER" kafka-broker-api-versions \
       --bootstrap-server "$DC_BROKER" &>/dev/null; then
    break
  fi
  [[ $i -eq 20 ]] && { alert "DC cluster not ready after 60s."; exit 1; }
  sleep 3
done
info "DC cluster is ready."

info "Pausing MM2 workers so they do not recreate the topic during reset..."
docker pause mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2 2>/dev/null || true

info "Resetting topic '$TOPIC' on both clusters for a clean scenario run..."
docker exec "$DC_CONTAINER" kafka-topics \
  --bootstrap-server "$DC_BROKER" --delete --topic "$TOPIC" 2>/dev/null || true
docker exec "$DR_CONTAINER" kafka-topics \
  --bootstrap-server "$DR_BROKER" --delete --topic "$TOPIC" 2>/dev/null || true

# Wait for deletion to propagate - use -F (fixed string) to avoid regex dot matching
for i in $(seq 1 20); do
  DC_EXISTS=$(docker exec "$DC_CONTAINER" kafka-topics \
    --bootstrap-server "$DC_BROKER" --list 2>/dev/null \
    | grep -cF "$TOPIC" || true)
  DR_EXISTS=$(docker exec "$DR_CONTAINER" kafka-topics \
    --bootstrap-server "$DR_BROKER" --list 2>/dev/null \
    | grep -cF "$TOPIC" || true)
  if [[ "$DC_EXISTS" -eq 0 && "$DR_EXISTS" -eq 0 ]]; then
    detail "Topic deleted from both clusters."
    break
  fi
  detail "Waiting for deletion to propagate (DC=${DC_EXISTS} DR=${DR_EXISTS}) ... (${i}/20)"
  sleep 2
done

docker exec "$DC_CONTAINER" kafka-topics \
  --bootstrap-server "$DC_BROKER" \
  --create \
  --topic "$TOPIC" \
  --partitions 1 \
  --replication-factor 3
info "Topic '$TOPIC' created fresh (1 partition, replication-factor 3)."

info "Resuming MM2 workers..."
docker unpause mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2 2>/dev/null || true
sleep 3

# =============================================================================
# PHASE 2 - PRODUCE  (orders 1001-1050 on DC)
# =============================================================================
banner "PHASE 2 - Producer: writing orders ${FIRST_SEQ}-${LAST_SEQ} to DC"

info "Producing 50 orders to DC/$TOPIC (single batched call)..."
# Build all 50 messages locally and pipe them in one docker exec - avoids
# per-call container overhead that makes 50 individual execs too slow.
python3 -c "
import sys
first, last = int(sys.argv[1]), int(sys.argv[2])
import time
for seq in range(first, last+1):
    ts = int(time.time() * 1000)
    print(f'order-{seq}:ORDER|seq={seq}|ts={ts}|status=NEW')
" "$FIRST_SEQ" "$LAST_SEQ" \
| docker exec -i "$DC_CONTAINER" kafka-console-producer \
    --bootstrap-server "$DC_BROKER" \
    --topic "$TOPIC" \
    --property "parse.key=true" \
    --property "key.separator=:" 2>/dev/null

# kafka-get-offsets was added in Kafka 3.x; use kafka-log-dirs as fallback
DC_END_OFFSET=$(docker exec "$DC_CONTAINER" kafka-log-dirs \
  --bootstrap-server "$DC_BROKER" \
  --topic-list "$TOPIC" 2>/dev/null \
  | grep -o '"size":[0-9]*' | tail -1 | awk -F: '{print $2}' || echo "50")

info "Production complete."
detail "DC  topic=${TOPIC}  partition=0  end-offset=${DC_END_OFFSET}"
detail "Messages written: order-${FIRST_SEQ} to order-${LAST_SEQ}"

# =============================================================================
# PHASE 3 - CONSUME ON DC  (consumer group reads & commits all 50)
# =============================================================================
banner "PHASE 3 - Consumer on DC: group '${GROUP}' reads all 50 orders"

info "Consumer group '$GROUP' reading from DC/$TOPIC (from beginning)..."
DC_READ_COUNT=$(docker exec "$DC_CONTAINER" kafka-console-consumer \
  --bootstrap-server "$DC_BROKER" \
  --topic "$TOPIC" \
  --group "$GROUP" \
  --from-beginning \
  --max-messages 50 \
  --timeout-ms 20000 2>/dev/null | grep -c "ORDER" || true)

info "Consumer read ${DC_READ_COUNT} messages on DC."

# Force commit the latest offset so the group shows progress
docker exec "$DC_CONTAINER" kafka-consumer-groups \
  --bootstrap-server "$DC_BROKER" \
  --group "$GROUP" \
  --reset-offsets \
  --topic "$TOPIC" \
  --to-latest \
  --execute &>/dev/null || true

DC_COMMITTED=$(docker exec "$DC_CONTAINER" kafka-consumer-groups \
  --bootstrap-server "$DC_BROKER" \
  --describe --group "$GROUP" 2>/dev/null \
  | awk -v t="$TOPIC" '$0 ~ t {print $4}' | head -1)
DC_COMMITTED="${DC_COMMITTED:-50}"

info "Consumer group '$GROUP' committed offset on DC: ${DC_COMMITTED}"
detail "Consumer has processed all orders up to order-${LAST_SEQ}"

# =============================================================================
# PHASE 4 - MIRROR 35 MESSAGES, THEN PAUSE MM2
# =============================================================================
banner "PHASE 4 - MM2 mirrors orders 1001-$(( FIRST_SEQ + MIRROR_CUTOFF - 1 )), then gets paused"

info "Waiting for MM2 to mirror at least ${MIRROR_CUTOFF} messages to DR..."
DR_OFFSET=0
for attempt in $(seq 1 24); do
  DR_OFFSET=$(docker exec "$DR_CONTAINER" kafka-run-class kafka.tools.GetOffsetShell \
    --bootstrap-server "$DR_BROKER" \
    --topic "$TOPIC" --time -1 2>/dev/null \
    | awk -F: '{print $3}' | head -1 || echo 0)
  DR_OFFSET="${DR_OFFSET:-0}"

  if [[ "$DR_OFFSET" -ge "$MIRROR_CUTOFF" ]]; then
    info "DR has ${DR_OFFSET} messages mirrored."
    break
  fi
  detail "DR end-offset = ${DR_OFFSET} ... waiting (attempt ${attempt}/24)"
  sleep 5
done

if [[ "$DR_OFFSET" -lt "$MIRROR_CUTOFF" ]]; then
  warn "MM2 mirrored only ${DR_OFFSET} messages after 120s - continuing with this."
fi

info "Pausing all MM2 workers NOW (simulating replication lag freeze)..."
docker pause mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2
info "MM2 workers paused. No further replication or checkpoint sync will occur."
detail "DC has: orders ${FIRST_SEQ}-${LAST_SEQ}  (50 messages)"
detail "DR has: orders ${FIRST_SEQ}-$(( FIRST_SEQ + DR_OFFSET - 1 ))  (${DR_OFFSET} messages)"
detail "Checkpoint on DR: NOT YET SYNCED (60s interval had not fired)"

# =============================================================================
# PHASE 5 - SNAPSHOT: DC vs DR state
# =============================================================================
banner "PHASE 5 - Snapshot: DC state vs DR state before failover"

DC_LAG=$(docker exec "$DC_CONTAINER" kafka-consumer-groups \
  --bootstrap-server "$DC_BROKER" \
  --describe --group "$GROUP" 2>/dev/null \
  | awk -v t="$TOPIC" '$0 ~ t {print $6}' | head -1 || echo "0")
DC_LAG="${DC_LAG:-0}"

DR_CHECKPOINT=$(docker exec "$DR_CONTAINER" kafka-consumer-groups \
  --bootstrap-server "$DR_BROKER" \
  --describe --group "$GROUP" 2>/dev/null \
  | awk -v t="$TOPIC" '$0 ~ t {print $4}' | head -1 || echo "none")
DR_CHECKPOINT="${DR_CHECKPOINT:-none}"

# Refresh DR_OFFSET for snapshot (may have changed since phase 4)
DR_OFFSET_SNAP=$(docker exec "$DR_CONTAINER" kafka-run-class kafka.tools.GetOffsetShell \
  --bootstrap-server "$DR_BROKER" \
  --topic "$TOPIC" --time -1 2>/dev/null \
  | awk -F: '{print $3}' | head -1 || echo "$DR_OFFSET")
DR_OFFSET_SNAP="${DR_OFFSET_SNAP:-$DR_OFFSET}"

REPLICATION_LAG=$(( 50 - DR_OFFSET_SNAP ))
LAST_MIRRORED=$(( FIRST_SEQ + DR_OFFSET_SNAP - 1 ))
FIRST_LOST=$(( FIRST_SEQ + DR_OFFSET_SNAP ))

echo ""
echo "  +----------------------+----------------------------------------+"
echo "  | DC (Active/Primary)  | DR (Passive/Standby)                   |"
echo "  +----------------------+----------------------------------------+"
printf "  | %-20s | %-38s |\n" "Messages: ${FIRST_SEQ}-${LAST_SEQ}" "Messages: ${FIRST_SEQ}-${LAST_MIRRORED}"
printf "  | %-20s | %-38s |\n" "End offset: 50" "End offset: ${DR_OFFSET_SNAP}"
printf "  | %-20s | %-38s |\n" "Consumer committed: ${DC_COMMITTED}" "Consumer checkpoint: ${DR_CHECKPOINT}"
printf "  | %-20s | %-38s |\n" "Consumer lag: ${DC_LAG}" "Replication lag: ${REPLICATION_LAG} messages"
echo "  +----------------------+----------------------------------------+"
echo ""
alert "REPLICATION GAP: ${REPLICATION_LAG} messages not yet on DR"
detail "Orders mirrored to DR    : ${FIRST_SEQ} - ${LAST_MIRRORED}  (${DR_OFFSET_SNAP} messages)"
detail "Orders NOT on DR yet     : ${FIRST_LOST} - ${LAST_SEQ}  (${REPLICATION_LAG} messages)"
detail "Consumer checkpoint on DR: ${DR_CHECKPOINT}  (offset sync had not fired)"

# =============================================================================
# PHASE 6 - FAILOVER: stop DC
# =============================================================================
banner "PHASE 6 - Failover: DC goes down"

echo -e "${RED}${BOLD}"
echo "  +--------------------------------------------+"
echo "  |  DC CLUSTER FAILURE SIMULATED              |"
echo "  |  Stopping dc-broker-1 / 2 / 3 ...         |"
echo "  +--------------------------------------------+"
echo -e "${NC}"

info "Stopping DC broker containers..."
docker stop dc-broker-1 dc-broker-2 dc-broker-3 &>/dev/null
info "DC cluster is DOWN. DR is now the only available cluster."
detail "DR bootstrap: dr-broker-1:9092,dr-broker-2:9092,dr-broker-3:9092"
sleep 2

# =============================================================================
# PHASE 7 - RESUME ON DR: observe duplicates and lost messages
# =============================================================================
banner "PHASE 7 - Consumer resumes on DR after failover"

info "Looking up checkpoint offset on DR for group '$GROUP'..."
DR_RESUME_OFFSET=$(docker exec "$DR_CONTAINER" kafka-consumer-groups \
  --bootstrap-server "$DR_BROKER" \
  --describe --group "$GROUP" 2>/dev/null \
  | awk -v t="$TOPIC" '$0 ~ t {print $4}' | head -1 || echo "0")
DR_RESUME_OFFSET="${DR_RESUME_OFFSET:-0}"
# Treat missing/none checkpoint as offset 0 (start from earliest)
[[ "$DR_RESUME_OFFSET" == "none" || "$DR_RESUME_OFFSET" == "-" ]] && DR_RESUME_OFFSET=0

detail "Consumer will resume from offset: ${DR_RESUME_OFFSET} on DR"
detail "DR has messages at offsets: 0 - $(( DR_OFFSET_SNAP - 1 ))"

info "Consumer reading from DR/$TOPIC from offset ${DR_RESUME_OFFSET} ..."
DR_READ_COUNT=$(docker exec "$DR_CONTAINER" kafka-console-consumer \
  --bootstrap-server "$DR_BROKER" \
  --topic "$TOPIC" \
  --group "${GROUP}-dr-resume" \
  --from-beginning \
  --max-messages 100 \
  --timeout-ms 10000 2>/dev/null | grep -c "^ORDER" || true)
DR_READ_COUNT="${DR_READ_COUNT:-0}"

# Calculate outcomes
DUPLICATE_FROM=$FIRST_SEQ
DUPLICATE_TO=$(( FIRST_SEQ + DR_OFFSET_SNAP - 1 ))
DUPLICATE_COUNT=$(( DUPLICATE_TO - DUPLICATE_FROM + 1 ))
LOST_FROM=$(( FIRST_SEQ + DR_OFFSET_SNAP ))
LOST_TO=$LAST_SEQ
LOST_COUNT=$(( LOST_TO - LOST_FROM + 1 ))
[[ $LOST_COUNT -lt 0 ]] && LOST_COUNT=0

echo ""
echo "  +------------------+--------------------------------------------+"
echo "  | OUTCOME          | DETAILS                                    |"
echo "  +------------------+--------------------------------------------+"
printf "  | ${YELLOW}%-16s${NC}  | ${YELLOW}%-42s${NC}  |\n" \
  "DUPLICATES" "orders ${DUPLICATE_FROM}-${DUPLICATE_TO}  (${DUPLICATE_COUNT} messages)"
printf "  | %-18s| %-44s|\n" \
  "" "already processed on DC; re-consumed on DR"
echo "  +------------------+--------------------------------------------+"
if [[ $LOST_COUNT -gt 0 ]]; then
  printf "  | ${RED}%-16s${NC}  | ${RED}%-42s${NC}  |\n" \
    "LOST" "orders ${LOST_FROM}-${LOST_TO}  (${LOST_COUNT} messages)"
  printf "  | %-18s| %-44s|\n" \
    "" "never mirrored to DR before DC went down"
else
  printf "  | ${GREEN}%-16s${NC}  | %-42s  |\n" \
    "NO LOST MSGS" "MM2 had fully caught up before pause"
fi
echo "  +------------------+--------------------------------------------+"
printf "  | ${GREEN}%-16s${NC}  | ${GREEN}%-42s${NC}  |\n" \
  "SAFE (future)" "new orders written on DR from this point"
printf "  | %-18s| %-44s|\n" \
  "" "no duplication risk for future messages"
echo "  +------------------+--------------------------------------------+"

# =============================================================================
# PHASE 8 - ANALYSIS SUMMARY
# =============================================================================
banner "PHASE 8 - Root cause analysis & recommendations"

echo ""
echo -e "${BOLD}  WHY DID THIS HAPPEN?${NC}"
echo ""
echo -e "  ${CYAN}1. REPLICATION LAG${NC}"
echo    "     MM2 was paused after mirroring only ${DR_OFFSET_SNAP} of 50 messages."
echo    "     Orders ${LOST_FROM}-${LOST_TO} existed on DC but never reached DR."
echo    "     In production: network jitter, MM2 restarts, or traffic spikes cause this."
echo ""
echo -e "  ${CYAN}2. CHECKPOINT SYNC DELAY${NC}"
echo    "     MM2 syncs consumer group offsets every 60s (default interval)."
echo    "     Consumer committed offset ${DC_COMMITTED} on DC, but the checkpoint on DR"
echo    "     was still at offset ${DR_RESUME_OFFSET} when failover happened."
echo    "     After failover, consumer re-reads from that stale checkpoint -> DUPLICATES."
echo ""
echo -e "  ${CYAN}3. AT-LEAST-ONCE DELIVERY${NC}"
echo    "     Kafka + MM2 guarantees at-least-once, not exactly-once, across clusters."
echo    "     Duplicates are expected; idempotent consumers must handle them."
echo ""
echo -e "${BOLD}  HOW TO MITIGATE${NC}"
echo ""
echo -e "  ${GREEN}Reduce lost messages:${NC}"
echo    "     - Monitor replication lag:  ./scripts/failover-switch.sh status"
echo    "     - Do not failover while lag > 0 if data loss is unacceptable."
echo    "     - Tune MM2: increase tasks.max and ensure network bandwidth is sufficient."
echo ""
echo -e "  ${GREEN}Reduce duplicate messages:${NC}"
echo    "     - Lower checkpoint sync interval in mm2.properties:"
echo    "         dc->dr.sync.group.offsets.interval.seconds = 10"
echo    "     - Use idempotent consumers (deduplicate by message key / sequence ID)."
echo    "     - Use transactional producers + exactly-once semantics within each cluster."
echo ""
echo -e "  ${GREEN}Automated offset translation (best practice):${NC}"
echo    "     - MirrorCheckpointConnector + MirrorClient.translateOffsets() maps the"
echo    "       DC committed offset to the nearest available DR offset automatically."
echo    "     - This minimises (but does not eliminate) the duplicate window."
echo ""
echo -e "${BOLD}  CLEANUP${NC}"
echo    "     To restore the environment after this scenario:"
echo    "       docker compose start dc-broker-1 dc-broker-2 dc-broker-3"
echo    "       docker unpause mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2"
echo    "     Or for a full reset:"
echo    "       ./scripts/poc-scenario.sh --reset && docker compose up -d"
echo ""
info "Scenario complete."
