---
name: MM2 Active Passive PoC
overview: Build a Docker Compose PoC with two KRaft Kafka clusters (DC and DR), each with 3 brokers and 2 MirrorMaker 2 workers, configured for bi-directional replication while operating in active-passive mode.
todos:
  - id: compose-topology
    content: Create docker-compose with 6 KRaft brokers and 4 MM2 workers
    status: completed
  - id: mm2-config
    content: Add site-specific MM2 distributed worker/property configs for bidirectional standby replication
    status: completed
  - id: ops-scripts
    content: Add scripts for topic setup, smoke tests, and failover role switching
    status: completed
  - id: documentation
    content: Write README with run, verify, failover, and failback instructions
    status: completed
  - id: validation
    content: Run end-to-end local verification commands and capture expected outcomes
    status: completed
isProject: false
---

# MirrorMaker2 Active-Passive PoC Plan

## Target Outcome

Create a runnable local PoC in Docker Compose that provides:

- DC cluster: 3 Kafka brokers (KRaft)
- DR cluster: 3 Kafka brokers (KRaft)
- MM2 in DC: 2 workers
- MM2 in DR: 2 workers
- Bi-directional replication enabled, with operational guidance for active-passive cutover

## Architecture

```mermaid
flowchart LR
  subgraph dcZone [DCCluster]
    dc1[dc-broker-1]
    dc2[dc-broker-2]
    dc3[dc-broker-3]
    mm2dc1[mm2-dc-1]
    mm2dc2[mm2-dc-2]
  end

  subgraph drZone [DRCluster]
    dr1[dr-broker-1]
    dr2[dr-broker-2]
    dr3[dr-broker-3]
    mm2dr1[mm2-dr-1]
    mm2dr2[mm2-dr-2]
  end

  dr1 -->|"consume from DR"| mm2dc1
  dr2 -->|"consume from DR"| mm2dc2
  mm2dc1 -->|"produce to DC"| dc1
  mm2dc2 -->|"produce to DC"| dc2

  dc1 -->|"consume from DC"| mm2dr1
  dc2 -->|"consume from DC"| mm2dr2
  mm2dr1 -->|"produce to DR"| dr1
  mm2dr2 -->|"produce to DR"| dr2
```

Broker-to-broker cross-datacenter links are not used; inter-cluster replication happens only through MM2 workers.



## Files To Add

- `[/Users/saty/Documents/CorporateWork/kafka-mm2-poc/docker-compose.yml](/Users/saty/Documents/CorporateWork/kafka-mm2-poc/docker-compose.yml)`
  - Define 10 services: 6 brokers + 4 MM2 workers.
  - Configure dedicated internal/external listeners per broker to allow MM2 cross-cluster access.
- `[/Users/saty/Documents/CorporateWork/kafka-mm2-poc/config/mm2/dc/mm2.properties](/Users/saty/Documents/CorporateWork/kafka-mm2-poc/config/mm2/dc/mm2.properties)`
  - DC worker config for DR->DC replication flow and sync settings.
- `[/Users/saty/Documents/CorporateWork/kafka-mm2-poc/config/mm2/dr/mm2.properties](/Users/saty/Documents/CorporateWork/kafka-mm2-poc/config/mm2/dr/mm2.properties)`
  - DR worker config for DC->DR replication flow and sync settings.
- `[/Users/saty/Documents/CorporateWork/kafka-mm2-poc/config/mm2/common/connect-distributed.properties](/Users/saty/Documents/CorporateWork/kafka-mm2-poc/config/mm2/common/connect-distributed.properties)`
  - Shared Connect worker defaults (internal topics, converters, replication factors).
- `[/Users/saty/Documents/CorporateWork/kafka-mm2-poc/scripts/create-topics.sh](/Users/saty/Documents/CorporateWork/kafka-mm2-poc/scripts/create-topics.sh)`
  - Helper to create source topics in active site and verify mirrored topics.
- `[/Users/saty/Documents/CorporateWork/kafka-mm2-poc/scripts/failover-switch.sh](/Users/saty/Documents/CorporateWork/kafka-mm2-poc/scripts/failover-switch.sh)`
  - Helper for active-passive role switch steps (pause one MM2 direction, enable opposite path if needed).
- `[/Users/saty/Documents/CorporateWork/kafka-mm2-poc/README.md](/Users/saty/Documents/CorporateWork/kafka-mm2-poc/README.md)`
  - Runbook for startup, test messages, lag checks, failover and failback workflow.

## Implementation Steps

1. Compose the dual-cluster KRaft topology with stable node IDs, quorum voters, and isolated listener ports.
2. Add MM2 workers as distributed Connect processes (2 per site), each site sharing one group and internal topics.
3. Configure MM2 for bi-directional standby replication:
  - `dc->dr.enabled=true`
  - `dr->dc.enabled=true`
  - Topic and group patterns restricted to business topics (exclude internal/system topics).
4. Add safety controls for active-passive operation:
  - Operational toggle flags and documented start/stop commands per direction.
  - Prefix/replication policy decisions documented to avoid topic loops/conflicts.
5. Add smoke-test scripts and README runbook covering:
  - Bring-up checks
  - Produce/consume verification in both directions
  - Planned failover/failback procedure

## Validation Plan

- Start stack: `docker compose up -d` and verify all 10 containers healthy.
- Create sample topics/messages in DC, confirm mirrored topics/messages in DR.
- Repeat from DR to DC to confirm standby direction readiness.
- Execute failover procedure and verify consumers/producers can switch primary site with mirrored continuity.
- Confirm no replication loop on internal topics and expected consumer offset sync behavior.

## Non-Goals

- Production-grade security hardening (SASL/TLS)
- Multi-host networking or orchestrator deployment (Kubernetes/Swarm)
- Full monitoring stack (Prometheus/Grafana) beyond basic CLI checks

