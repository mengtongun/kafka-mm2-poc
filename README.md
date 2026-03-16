# Kafka MirrorMaker 2 – Active/Passive PoC

A self-contained Docker Compose environment demonstrating bi-directional MirrorMaker 2
replication between a **DC** (primary/active) and a **DR** (standby/passive) Kafka cluster.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│  DC Cluster (Active / Primary)                                   │
│                                                                  │
│   dc-broker-1 : 9092   dc-broker-2 : 9092   dc-broker-3 : 9092  │
│   (KRaft node 1)       (KRaft node 2)       (KRaft node 3)      │
│                                                                  │
│   mm2-dc-1 ─────────────────────────────────────────────────┐   │
│   mm2-dc-2 ─────────────────────────────────────────────┐   │   │
└─────────────────────────────────────────────────────────│───│───┘
                                                          │   │
                         consume from DC / produce to DR  │   │
                                                          ▼   ▼
┌──────────────────────────────────────────────────────────────────┐
│  DR Cluster (Passive / Standby)                                  │
│                                                                  │
│   dr-broker-1 : 9092   dr-broker-2 : 9092   dr-broker-3 : 9092  │
│   (KRaft node 11)      (KRaft node 12)      (KRaft node 13)     │
│                                                                  │
│   mm2-dr-1 ─────────────────────────────────────────────────┐   │
│   mm2-dr-2 ─────────────────────────────────────────────┐   │   │
└─────────────────────────────────────────────────────────│───│───┘
                                                          │   │
                         consume from DC / produce to DR  │   │
                              (same primary direction)    │   │
                                                          └───┘
```

**Key points:**
- There is **no direct broker-to-broker link** between DC and DR.
- All inter-cluster data flow is exclusively through MirrorMaker 2 workers.
- MM2 workers in both zones consume from DC and write to DR, providing redundancy.
- Topics mirrored to DR keep the **same name** (`app.orders` → `app.orders`) using `IdentityReplicationPolicy`
- Consumer group offsets are synced every 60 s so failover requires no offset reset.

---

## Port Reference

| Service       | Host Port | Purpose                    |
|---------------|-----------|----------------------------|
| dc-broker-1   | 19092     | DC external client access  |
| dc-broker-2   | 29092     | DC external client access  |
| dc-broker-3   | 39092     | DC external client access  |
| dr-broker-1   | 19093     | DR external client access  |
| dr-broker-2   | 29093     | DR external client access  |
| dr-broker-3   | 39093     | DR external client access  |

---

## Prerequisites

- Docker Desktop ≥ 4.x (or Docker Engine + Compose plugin v2)
- At least 8 GB RAM available to Docker
- Ports 19092–39093 available on the host

---

## Quick Start

### 1. Start the stack

```bash
docker compose up -d
```

Wait ~45 seconds for all brokers to elect leaders and for MM2 workers to
complete their initial handshake.

Check that all 10 containers are running:

```bash
docker compose ps
```

You should see `running` or `Up` for all services:
`dc-broker-1/2/3`, `dr-broker-1/2/3`, `mm2-dc-1/2`, `mm2-dr-1/2`.

### 2. Create topics and produce test data

```bash
./scripts/create-topics.sh
```

This creates three topics on DC (`app.orders`, `app.payments`, `business.notifications`),
sends 10 messages to each, and waits for MM2 to mirror them to DR.

### 3. Run smoke test

```bash
./scripts/smoke-test.sh            # tests app.orders (default)
./scripts/smoke-test.sh app.payments
```

The smoke test produces timestamped messages to DC and confirms they appear in
the mirrored DR topic within 60 seconds.

### 4. Run the failover lag scenario (recommended)

```bash
./scripts/poc-scenario.sh
```

This guided 8-phase scenario demonstrates exactly what happens when MM2 has not
fully caught up at the moment of failover:

| Phase | What happens |
|-------|-------------|
| 1 | Bootstrap — verify all 10 containers healthy |
| 2 | Producer writes orders 1001–1050 to DC |
| 3 | Consumer group reads and commits all 50 on DC |
| 4 | MM2 mirrors 1001–1035 (35 messages), then is **paused** (simulating lag) |
| 5 | Snapshot — DC vs DR state side-by-side |
| 6 | DC cluster **stopped** (simulating datacenter failure) |
| 7 | Consumer resumes on DR — observes **duplicates** (1001–1035) and **lost** orders (1036–1050) |
| 8 | Root cause analysis and mitigation recommendations printed |

To reset the environment after the scenario:

```bash
# Restore paused/stopped containers
docker compose start dc-broker-1 dc-broker-2 dc-broker-3
docker unpause mm2-dc-1 mm2-dc-2 mm2-dr-1 mm2-dr-2

# Or full clean reset
./scripts/poc-scenario.sh --reset && docker compose up -d
```

### 5. Check replication status

```bash
./scripts/failover-switch.sh status
```

Shows which replication directions are currently active and consumer group
lag on both clusters.

---

## Manual Verification

### Produce to DC, consume from DR

```bash
# Produce to DC
echo "hello-dc" | docker exec -i dc-broker-1 \
  kafka-console-producer \
  --bootstrap-server dc-broker-1:9092 \
  --topic app.orders

# Consume mirrored messages from DR (same topic name – no alias prefix)
docker exec dr-broker-1 \
  kafka-console-consumer \
  --bootstrap-server dr-broker-1:9092 \
  --topic app.orders \
  --from-beginning \
  --timeout-ms 10000
```

### List topics on each cluster

```bash
# DC
docker exec dc-broker-1 kafka-topics \
  --bootstrap-server dc-broker-1:9092 --list

# DR  (mirrored topics will appear as dc.<original-topic>)
docker exec dr-broker-1 kafka-topics \
  --bootstrap-server dr-broker-1:9092 --list
```

### Watch MM2 logs

```bash
docker compose logs -f mm2-dr-1
docker compose logs -f mm2-dc-1
```

---

## Failover Procedure (DC → DR)

Use when DC is unavailable and DR must become primary.

```bash
./scripts/failover-switch.sh failover
```

What the script does:
1. Flips `dc->dr.enabled = false` and `dr->dc.enabled = true` in both configs.
2. Restarts all MM2 workers.
3. DR is now active; MM2 replicates any new writes on DR back to DC when it recovers.

**After failover**, update application bootstrap servers to:
```
dr-broker-1:9092,dr-broker-2:9092,dr-broker-3:9092
```

Topic names are **identical** on both clusters (`IdentityReplicationPolicy`), so no topic
name changes are required in your application after failover.

---

## Failback Procedure (DR → DC)

Use when DC is restored and should become primary again.

```bash
./scripts/failover-switch.sh failback
```

What the script does:
1. Restores `dc->dr.enabled = true` and `dr->dc.enabled = false` in both configs.
2. Restarts all MM2 workers.
3. DC is primary again; MM2 re-syncs DR data back to DC direction.

Monitor replication lag until it reaches zero:

```bash
./scripts/failover-switch.sh status
```

When lag is near zero, switch application bootstrap servers back to DC.

---

## Tear Down

```bash
# Stop and remove containers + networks
docker compose down

# Remove all data volumes too (full reset)
docker compose down -v
```

---

## File Structure

```
kafka-mm2-poc/
├── docker-compose.yml               # Full 10-service topology
├── config/
│   └── mm2/
│       ├── dc/
│       │   └── mm2.properties       # DC-side MM2 worker config
│       └── dr/
│           └── mm2.properties       # DR-side MM2 worker config
├── scripts/
│   ├── create-topics.sh             # Create topics + seed data
│   ├── smoke-test.sh                # End-to-end replication test
│   └── failover-switch.sh           # Failover / failback / status
└── README.md
```

---

## Design Decisions

| Decision | Choice | Reason |
|----------|--------|--------|
| Kafka mode | KRaft (no ZooKeeper) | Modern default; fewer containers |
| MM2 mode | Dedicated process (`connect-mirror-maker`) | Simpler than full Connect REST API for PoC |
| Workers per site | 2 | Provides redundancy; tasks spread across workers |
| Replication policy | `IdentityReplicationPolicy` | Same topic name on both clusters; topic filter prevents loop |
| Offset sync | Enabled, 60 s interval | Allows consumer resume without offset reset |
| Topic filter | `app\..*`, `business\..*` | Prevents mirroring internal/MM2 topics |

---

## Troubleshooting

| Symptom | Check |
|---------|-------|
| MM2 container exits immediately | `docker compose logs mm2-dr-1` – likely brokers not ready yet; increase `sleep` in compose command |
| Mirrored topics not appearing | Confirm topic names match filter `app\..*` or `business\..*` in mm2.properties |
| High replication lag | Check network; increase `tasks.max` in mm2.properties |
| Duplicate messages after failback | Expected for at-least-once delivery; use idempotent consumers |
| KRaft leader election slow | Wait up to 30 s on first boot; normal behaviour |
| `CLUSTER_ID` UUID error on broker start | Each broker's `CLUSTER_ID` must be a 22-char URL-safe base64 UUID; plain strings are rejected by KRaft |
