# Home Security Monitoring Service (HSMS)

A distributed home security monitoring backend built from scratch in Java 21 + Spring Boot 3, with hand-built cluster coordination (no ZooKeeper, no Hazelcast).

**Architecture Design Spec:** https://docs.google.com/document/d/1997fSqgZ8PerDedogQe-3lsk7CW_BaSGRs0U7aijTw8/edit?usp=sharing

---

## Overview

HSMS receives security alerts from Home Hubs (door sensors, cameras, etc.), routes them to available human operators for review, and notifies homeowners of the outcome. The system is fault-tolerant: any single node (monitoring or MongoDB) can fail and the cluster continues without data loss.


## Prerequisites

- **Docker** and **Docker Compose** (v2+)
- Java 21 + Maven only needed to run Demo or unit tests locally

---

## Quick Start

```bash
cd Home-Security-Monitoring-Service
docker compose up --build
```

Wait ~20s for the MongoDB replica set to initialize. The built-in simulators start automatically:
- **HomeownerSimulator** randomly ARMs/DISARMs `homeowner-1` every 30s
- **OperatorSimulator** registers `operator-1` as available and auto-submits decisions every 5s

Open the live debug dashboard:

```bash
open http://localhost/dashboard.html
```

Check that the cluster is healthy:

```bash
curl http://localhost:8080/internal/health
curl http://localhost:8081/internal/health
curl http://localhost:8082/internal/health
curl http://localhost:8083/internal/health
curl http://localhost:8084/internal/health

```

One node will show `"isLeader": true`; the others `"isLeader": false`.

To stop and wipe all data:

```bash
docker compose down -v
```

---

## Full Demo Flow

The system is self-driving after `docker compose up --build`. Here is the end-to-end flow and how to observe it:

### 1. Watch the Dashboard

```bash
open http://localhost/dashboard.html
```

The dashboard polls `/internal/dashboard-state` every 2s and shows:
- **Cluster Nodes** — which node is leader, alive/dead status, election epoch
- **Gossip Heartbeat Table** — per-node heartbeat counters updated every 3s
- **Alert Counts** — QUEUED and IN_REVIEW counts from MongoDB
- **Operator State** — whether `operator-1` is available and which alert it holds
- **Recent Notifications** — MockMessagingService dispatch log

### 2. Inject Alerts via HubSimulator (TCP)

The built-in simulators drive arm/disarm and operator decisions. To inject alerts over the real TCP path:

```bash
./scripts/hub-simulator.sh
```

The script builds the JAR automatically if it doesn't exist. To rebuild manually:

```bash
cd code && mvn package -DskipTests && cd ..
```

The simulator:
- Connects to `localhost:9090` (Nginx TCP stream proxy → HubTcpServer)
- Registers `hub-1`
- Sends a `MOTION_DETECTED` alert
- Pings 3× then disconnects
- Reconnects and sends a `BATCH` (old alert — deduped) + a new `GLASS_BREAK` alert

### 3. Observe the Full Flow

After the HubSimulator runs (with system ARMED):
1. Alert arrives at HubTcpServer → saved as `QUEUED` in MongoDB
2. Leader calls `tryAssignNextQueuedAlert()` → assigns to `operator-1` → status becomes `IN_REVIEW`
3. OperatorSimulator polls and sees the assignment → submits a random decision within 5s
4. Status becomes `REAL_THREAT`, `FALSE_ALARM`, or `UNCLEAR`
5. MockMessagingService logs the outcome

### 4. Check via curl

```bash
# Alert history for homeowner-1
curl -s http://localhost/api/v1/homeowner/homeowner-1/alerts | python3 -m json.tool

# Full cluster + alert snapshot
curl -s http://localhost/internal/dashboard-state | python3 -m json.tool
```

---

## Run the Full Demo Script (~2 min)

```bash
./scripts/demo.sh
```


Six-phase end-to-end demonstration:
1. Cluster health check — 5 nodes, exactly 1 leader
2. Normal alert flow — 10 alerts from two hubs, operator decisions
3. Operator disconnect mid-review — in-progress alert requeued and picked up again
4. Non-leader failure — follower killed, gossip detects it, cluster keeps routing
5. Leader failure & re-election — leader killed, new leader elected, alerts continue flowing
6. Final state — cluster healthy at reduced capacity

Killed nodes are left down at the end to show the cluster is still healthy at reduced capacity. 

## Clean Slate (reset without full restart)

Wipe all alerts and the messaging log while keeping the cluster running:

```bash
# Clear all alerts + reset operator states in MongoDB
docker exec com3810-mongo1-1 mongosh \
  'mongodb://mongo1:27017,mongo2:27017,mongo3:27017/hsms?replicaSet=rs0' \
  --eval 'db.alerts.deleteMany({}); db.operator_states.updateMany({}, {$set:{available:false,currentAlertId:null}}); print("alerts cleared")'

# Clear the in-memory messaging log on all nodes
for port in 8080 8081 8082 8083 8084; do
  curl -sf -X DELETE http://localhost:$port/internal/notifications
done
```

After this, the simulators re-register operators as available within a few seconds and the system is ready for a fresh demo run.

---

## Logs

Stream logs from a single node:

```bash
docker logs -f com3810-monitoring-1-1
```

Tail the last 50 lines from all monitoring nodes at once:

```bash
for i in 1 2 3 4 5; do
  echo "=== monitoring-$i ===" && docker logs com3810-monitoring-${i}-1 --tail=50
done
```

Key things to look for in the logs: gossip heartbeat updates, election state transitions (`LOOKING → LEADING/FOLLOWING`), alert assignments (`Assigned alert=... to operator=...`), and ACK timeouts.

---

## Run the Automated Test Script

```bash
# Requires docker compose to be running
./scripts/test-scenario.sh
```

This script checks cluster health, exercises arm/disarm, fires the HubSimulator, polls the alert history, and prints the messaging log.


---

## Run Unit Tests

```bash
cd code
mvn test
```

Test classes:
- `MonitoringServiceImplTest` — alert intake, dedup, decision paths (REAL_THREAT / FALSE_ALARM / UNCLEAR), queue timeout escalation, orphan recovery
- `LeaderElectionServiceTest` — state transitions (LOOKING/FOLLOWING/LEADING), vote supersession, epoch monotonicity
- `GossiperTest` — failure detection timing, gossip counter merging, dead-peer handling

**What these tests do and don't cover:**

These are pure unit tests. They run entirely in-process. Every external dependency (database, cluster manager, messaging service) is replaced with a Mockito mock that returns scripted responses. This means each test runs in under 1ms and requires nothing beyond the JVM.

What they verify: business logic and state-machine correctness — the rules for when an alert gets queued vs. dropped, how votes are compared during leader election, when failure detection triggers a new election etc.

What they don't verify: the actual MongoDB queries, TCP framing between hubs and the server, real UDP packet exchange between nodes, or Nginx routing. Those behaviors are covered by the end-to-end integration path (as noted above):

```bash
open http://localhost/dashboard.html  # observe cluster state, gossip, alert flow in real time
docker compose up --build   # boots all 5 nodes + MongoDB replica set + Nginx
./scripts/hub-simulator.sh  # drives the full alert flow over real TCP
./scripts/test-scenario.sh  # curl-based scenario test against the live cluster
```

---

## Fault Tolerance Demos
 reboot all 5 nodes + MongoDB replica set (with docker compose up --build)

### Kill a non-leader node

```bash
docker kill com3810-monitoring-1-1
```

Gossip detects the failure in ≤30s. The remaining nodes continue routing alerts normally as long as a majority (3 of 5) are still alive.

> **Quorum note:** leader election requires a strict majority. With 5 nodes, quorum = 3. If you kill 3 nodes, the remaining 2 cannot elect a leader and the cluster stops routing new alerts — this is intentional. It prevents split-brain by refusing to operate without quorum, which is the same guarantee ZooKeeper provides. `docker compose up -d` should recover.


### Kill the leader node

First find the leader:

```bash
curl -s http://localhost:8080/internal/health | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['leader'])"
```

Then kill it (e.g., if `monitoring-5` is leader):

```bash
docker kill com3810-monitoring-5-1
```

Within ~35s the remaining two nodes elect a new leader. New alerts are routed immediately by the new leader.

### Kill a MongoDB node

```bash
docker kill com3810-mongo1-1
```

MongoDB automatically promotes a secondary to primary. The monitoring nodes reconnect and continue writing — no data loss.

### Hub disconnect & buffered reconnect

Implemented in `HubConnectionHandler` and `MonitoringServiceImpl`. When a hub's TCP connection closes, `reportHubConnectionLost` is called. On reconnect, the hub sends a `BATCH` message with any alerts buffered during the outage; the server deduplicates by alertId and processes new ones normally via `reportHubReconnected`.

This flow is covered by unit tests in `MonitoringServiceImplTest` (`reportHubReconnected_*`) and is not shown in `demo.sh` — the dashboard state changes (hub connected/disconnected + batch alert ingestion) happen faster than they're visible interactively.

### Alert queue timeout escalation

If no operator becomes available within 5 minutes of an alert being queued, the Monitoring Service escalates it by notifying the homeowner directly via the messaging system — bypassing the operator queue entirely. This runs automatically via a `@Scheduled` method and is visible in `GET /internal/notifications`.

This is not practical to trigger interactively in the demo (it requires waiting 5 minutes). To observe it manually, set `hsms.queue-timeout-minutes=0` in `application.yml`, rebuild, and watch the notification log after injecting an alert with no operators available.

---

## Adding More Nodes

1. Copy a `monitoring-*` block in `docker-compose.yml` and assign new port numbers
2. Add the new node's UDP address to `CLUSTER_PEERS` for **all** nodes (including the new one)
3. Add the new node to the Nginx upstreams in `nginx/nginx.conf`
4. `docker compose up --build -d`
---
