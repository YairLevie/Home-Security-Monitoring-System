# HSMS — Claude Context

## ⚠️ Session Start Instructions
At the start of every new session, before doing anything else:
1. Read `/Users/yairlevie/.claude/plans/golden-marinating-crane.md` — this is the full implementation plan with detailed pseudocode, Docker structure, and architecture decisions for every component.
2. Check the **Implementation Checklist** at the bottom of this file to see what's done and what's next.
3. Ask the user which step they want to work on, or continue from the first unchecked step.

---

## Project
Home Security Monitoring Service (com3810). Implements the Architecture Design Spec in `docs/`.
Skeleton interfaces are in `code/src/main/java/code/` — all must be implemented.

## Tech Stack
- **Java 21**, **Spring Boot 3.2.x**
- **MongoDB 3-node Replica Set** — ONLY for persistent data (`AlertRepository`). No cluster coordination in Mongo.
- **Hand-built distributed coordination** — UDP gossip heartbeats + UDP Fast Leader Election, modeled after `com3800/stage5`
- **WebSocket** — Operator-facing push alerts (internal use; no browser client)
- **TCP ServerSocket** — Home Hub alert intake
- **HTTP REST** — Homeowner API + internal node-to-node routing
- **Nginx** — HTTP load balancer + TCP stream proxy for Hub (no WS proxying needed)
- **Java simulators** — `HomeownerSimulator` + `OperatorSimulator` replace browser UI; auto-drive the system for demos
- **Debug dashboard** — single `dashboard.html` polls `/internal/dashboard-state` every 2s; shows cluster state, leader, gossip, alert counts

## Architecture — Ports per Node
```
HTTP_PORT    = base           (node-1: 8080, node-2: 8081, node-3: 8082)
HUB_TCP_PORT = base + 1000    (node-1: 9080, node-2: 9081, node-3: 9082)
UDP_PORT     = base + 200     (node-1: 8280, node-2: 8281, node-3: 8282)
```

## Key Constraints
1. **MongoDB is data-only** — no `cluster_leader`, `cluster_nodes`, or `operator_sessions` collections
2. All cluster coordination is **peer-to-peer**: UDP gossip, UDP election, HTTP for cross-node alert push
3. Operator session map (`operatorId → nodeUrl`) lives **in-memory** on every node, updated via HTTP broadcasts
4. **No ZooKeeper, no Hazelcast, no Curator** — everything hand-built

## Cluster Coordination Design
- **Gossip** (`Gossiper.java`): each node sends heartbeat counters to a random peer every 3s via UDP. 30s silence = node dead.
- **Leader Election** (`LeaderElectionService.java`): ZK-style Fast Leader Election over UDP. Quorum = majority. Tiebreak = higher nodeId. Term numbers prevent split-brain.
- **Session Routing**: when operator WebSocket connects to node X, node X broadcasts `OPERATOR_SESSION_ADD` to all peers via HTTP POST `/internal/session-update`. All nodes maintain `Map<operatorId, nodeUrl>` in memory.
- **Alert Push**: leader checks `operatorNodeUrl` map; if remote, calls `POST /internal/push/{operatorId}` on the owning node.

## Reference Implementation
`../com3800/stage5/` — key files to reference:
- `Gossiper.java` — gossip heartbeat + failure detection pattern
- `LeaderElection.java` — Fast Leader Election algorithm
- `PeerServerImpl.java` — state machine (LOOKING/LEADING/FOLLOWING)
- `UDPMessageSender.java` / `UDPMessageReceiver.java` — UDP threading pattern

## Docker Quick Start
```bash
docker compose up --build          # start everything (waits ~20s for MongoDB RS init)
docker compose down -v             # stop + wipe volumes
docker kill hsms-monitoring-1-1   # simulate node failure (triggers re-election in ~30s)
```

## Test Data (seeded by mongo-init.js)
- Homeowner: `homeowner-1`
- Hub: `hub-1` (belongs to homeowner-1)
- Operator: `operator-1`
- System status: `homeowner-1` → ARMED

## Key Config (application.yml)
All cluster params live under `hsms.*` — gossip interval, fail interval, quorum finalize wait, etc.
Env vars: `NODE_ID`, `NODE_URL`, `HTTP_PORT`, `HUB_TCP_PORT`, `UDP_PORT`, `CLUSTER_PEERS`, `MONGO_URI`

## Package Map
```
code.model           — Alert, SystemStatus, OperatorDecision, + OperatorState, HubState, etc.
code.monitoring      — MonitoringService (interface), MonitoringServiceImpl, MongoAlertRepository
code.cluster         — UDPMessage, Vote, Gossiper, LeaderElectionService, ClusterManager, InternalNodeClient
code.hub             — HomeHubApi (interface), HubTcpServer, HubConnectionHandler
code.operator        — OperatorApi (interface), OperatorWebSocketHandler, OperatorWebSocketConfig, OperatorController
code.homeowner       — HomeownerApi (interface), HomeownerController
code.internal        — InternalController
code.messaging       — MessagingService (interface), MockMessagingService
code.config          — GlobalExceptionHandler
```

---

## Implementation Checklist

### ✅ Done
- [x] `pom.xml` — Java 21, Spring Boot 3.2.x, MongoDB, WebSocket, Testcontainers
- [x] `App.java` — Spring Boot main + `@EnableScheduling`
- [x] `application.yml` — all config (ports, gossip intervals, MongoDB URI, etc.)
- [x] Exception classes: `HomeownerNotFoundException`, `HubNotRegisteredException`, `DuplicateAlertException`, `AlertNotFoundException` (monitoring pkg), `OperatorNotFoundException`, `OperatorSessionException`, `AlertNotFoundException` (operator pkg), `MonitoringServiceException`, `MonitoringServiceUnreachableException`
- [x] `Alert.java` — added `assignedOperatorId` field + `@Document("alerts")` + `@Id`
- [x] `SystemStatus.java` — added `@Document("system_statuses")` + `@Id`
- [x] `OperatorDecision.java` — added `@Document("operator_decisions")` + `@Id`
- [x] `OperatorState.java` — new model: operatorId, available, currentAlertId
- [x] `HubState.java` — new model: hubId, connected
- [x] `Homeowner.java` — new model: homeownerId, name
- [x] `RegisteredHub.java` — new model: hubId, homeownerId
- [x] `MonitoringService.java` + `HomeownerApi.java` — fixed imports for cross-package exceptions

---

### 🔲 Step 1 — `MongoAlertRepository` (`code.monitoring`)
Implements `AlertRepository` interface using `MongoTemplate`.
- `saveAlert` / `updateAlert` / `findAlertById` / `findAlertsByHomeowner` / `findQueuedAlerts`
- `findSystemStatus` / `saveSystemStatus`
- `setOperatorAvailable` / `setOperatorUnavailable` / `isOperatorAvailable`
- `setOperatorCurrentAlert` / `getOperatorCurrentAlert`
- `setHubConnected` / `setHubDisconnected` / `isHubConnected`
- Startup: create indexes (unique alertId, homeownerId, status)
- Helper: `findHomeowner(id)`, `findRegisteredHub(id)` (used by MonitoringServiceImpl)

---

### 🔲 Step 2 — Cluster data classes (`code.cluster`)
Pure data / message envelope classes, no logic:
- `UDPMessageType.java` — enum: `ELECTION`, `GOSSIP`
- `UDPMessage.java` — `{type, senderId, senderUdpPort, payload}`, serialize/deserialize to/from byte[]
- `Vote.java` — `{proposedLeaderId, epoch}` (plain POJO, JSON-serializable)
- `ElectionNotification.java` — `Vote` + `{senderId, senderUrl}`
- `ClusterNode.java` — `{nodeId, nodeUrl, udpPort, alive}`
- `HeartbeatEntry.java` — `{counter, lastUpdated}` (used by Gossiper)

---

### 🔲 Step 3 — UDP infrastructure (`code.cluster`)
Two daemon threads that own UDP sockets:
- `UDPMessageSender.java` — takes from `LinkedBlockingQueue<UDPMessage>`, serializes, sends via `DatagramSocket`
- `UDPMessageReceiver.java` — bound to `UDP_PORT`, receive loop; routes `GOSSIP` → gossipQueue, `ELECTION` → electionQueue; drops packets from dead nodes

---

### 🔲 Step 4 — `Gossiper.java` (`code.cluster`)
Heartbeat-based failure detection (modeled on `com3800/stage5/Gossiper.java`):
- Maintains `heartbeatTable: Map<nodeId, HeartbeatEntry>`
- `@Scheduled` every `gossip-interval-ms`: increment own counter, pick random live peer, send GOSSIP UDP
- `processGossipMessage(payload)`: merge counters, update `lastUpdated`
- `checkForFailures()`: mark nodes dead if `now - lastUpdated > fail-interval-ms`; if dead node == currentLeader → trigger election

---

### 🔲 Step 5 — `LeaderElectionService.java` (`code.cluster`)
Fast Leader Election over UDP (modeled on `com3800/stage5/LeaderElection.java`):
- State machine: `LOOKING | LEADING | FOLLOWING`
- `startElection()`: epoch++, vote for self, broadcast to all live peers via UDP
- `onReceiveElection(notification)`: compare epochs + IDs, update vote if superseded, re-broadcast; check quorum
- Quorum = majority of live nodes; 3200ms finalize wait
- `becomeLeader()`: broadcast HTTP `POST /internal/cluster/new-leader`; rebuild operator session map from peers; scan MongoDB for orphaned IN_REVIEW alerts → reset to QUEUED; call `tryAssignNextQueuedAlert()`
- `becomeFollower(leaderId)`: update `currentLeaderId`
- Exposes: `isLeader()`, `getCurrentLeaderUrl()`

---

### 🔲 Step 6 — `ClusterManager.java` (`code.cluster`)
Spring `@Component` + `CommandLineRunner` that owns and starts all cluster threads:
- Parses `CLUSTER_PEERS` env var → builds `List<ClusterNode>`
- Starts `UDPMessageSender`, `UDPMessageReceiver`, `Gossiper`, `LeaderElectionService` as daemon threads
- Maintains in-memory `operatorSessionMap: Map<operatorId, nodeUrl>` (updated via session broadcasts)
- Methods: `isLeader()`, `getCurrentLeaderUrl()`, `getLiveNodes()`, `markNodeDead(nodeId)`, `addOperatorSession(operatorId, nodeUrl)`, `removeOperatorSession(operatorId)`, `getOperatorNodeUrl(operatorId)`

---

### 🔲 Step 7 — `InternalNodeClient.java` (`code.cluster`)
HTTP client (`RestTemplate`) for node-to-node calls:
- `broadcastNewLeader(nodeUrl, leaderId, epoch)`
- `broadcastSessionAdd(nodeUrl, operatorId, operatorNodeUrl)`
- `broadcastSessionRemove(nodeUrl, operatorId)`
- `forwardAlertPush(nodeUrl, operatorId, alert)`
- `fetchOperatorSessions(nodeUrl)` — called by new leader to rebuild session map

---

### 🔲 Step 8 — Messaging (`code.messaging`)
- `MessagingService.java` — interface: `dispatchEmergency(alert)`, `notifyHomeowner(homeownerId, reason, alert)`, `contactHomeownerForClarification(alert)`
- `MockMessagingService.java` — logs all calls to SLF4J; stores in `List<String>` (accessible via `/internal/notifications`); retry `LinkedBlockingQueue` drained every 10s by `@Scheduled`

---

### 🔲 Step 9 — `MonitoringServiceImpl.java` (`code.monitoring`)
Implements `MonitoringService` interface. The core business logic:
- `armSystem` / `disarmSystem` / `getSystemStatus` / `getAlertHistory`
- `receiveAlert`: dedup → arm check → hub check → save QUEUED → if leader: `tryAssignNextQueuedAlert()`
- `tryAssignNextQueuedAlert()` [leader only]: find oldest QUEUED alert + available operator → atomic MongoDB update (status=IN_REVIEW, assignedOperatorId) → route push (local WS or cross-node HTTP)
- `pushAlertToOperator`: ACK timeout (10s) → if no ACK → `markOperatorUnavailable` → requeue
- `processOperatorDecision`: validate session → save decision → update alert status → dispatch REAL_THREAT/UNCLEAR/FALSE_ALARM paths → notify messaging → try assign next
- `markOperatorAvailable` / `markOperatorUnavailable` (requeues any in-progress alert)
- `reportHubConnectionLost` / `reportHubReconnected` (batch dedup + notify)
- Queue timeout `@Scheduled` (every 60s): escalate old QUEUED alerts to messaging system

---

### 🔲 Step 10 — TCP Hub Server (`code.hub`)
- `HubTcpServer.java` — `CommandLineRunner`; opens `ServerSocket` on `HUB_TCP_PORT`; accept loop spawns `HubConnectionHandler` threads
- `HubConnectionHandler.java` — `Runnable`; framing: 4-byte length + UTF-8 JSON; handles `REGISTER`, `ALERT`, `BATCH`, `PING`, `PONG`; server-side keepalive: send PING every 30s; 3 missed PONGs → `reportHubConnectionLost`

---

### 🔲 Step 11 — WebSocket Operator Handler (`code.operator`)
- `OperatorWebSocketConfig.java` — `@EnableWebSocket`; registers `OperatorWebSocketHandler` at `/api/v1/operator/{operatorId}/ws`; handshake interceptor extracts `operatorId` from URI
- `OperatorWebSocketHandler.java` — `TextWebSocketHandler`; local maps: `sessions`, `missedPings`, `ackTimeouts`; on connect: register session + broadcast to peers; handle `REGISTER_AVAILABLE`, `REGISTER_UNAVAILABLE`, `ALERT_ACK`, `SUBMIT_DECISION`; on pong: reset miss counter; on close: deregister + broadcast + `markOperatorUnavailable`; `pushAlertToOperator(operatorId, alert)` — called by MonitoringService or InternalController

---

### 🔲 Step 12 — REST Controllers

**`HomeownerController.java`** (`code.homeowner`) — `@RestController /api/v1`:
- `POST /homeowner/{id}/arm` → `monitoringService.armSystem(id)`
- `POST /homeowner/{id}/disarm` → `monitoringService.disarmSystem(id)`
- `GET  /homeowner/{id}/status` → `monitoringService.getSystemStatus(id)`
- `GET  /homeowner/{id}/alerts` → `monitoringService.getAlertHistory(id)`

**`OperatorController.java`** (`code.operator`) — `@RestController /api/v1`:
- `POST /operator/{id}/decision` → `monitoringService.processOperatorDecision(decision)` [HTTP fallback]

**`InternalController.java`** (`code.internal`) — `@RestController /internal`:
- `POST /internal/heartbeat` → return `{leaderId, epoch}`
- `POST /internal/cluster/new-leader` → `clusterManager.onNewLeaderBroadcast(...)`
- `POST /internal/session-update` → `clusterManager.onSessionUpdate(...)`
- `GET  /internal/operator-sessions` → return locally connected operatorIds + `MY_URL`
- `POST /internal/push/{operatorId}` → `operatorWebSocketHandler.pushAlertToOperator(...)`
- `GET  /internal/notifications` → return `mockMessagingService.getSentNotifications()`

**`GlobalExceptionHandler.java`** (`code.config`) — `@ControllerAdvice`:
- Map each exception type to correct HTTP status (404, 401, 503)

---

### 🔲 Step 13 — Docker Infrastructure
- `Dockerfile` — multi-stage: Maven build → slim JRE image
- `docker-compose.yml` — mongo1/2/3 (replica set) + mongo-init + monitoring-1/2/3 + nginx
- `nginx/nginx.conf` — HTTP+WS upstream (ip_hash) + TCP stream proxy for Hub
- `scripts/mongo-init.js` — RS init + seed: homeowner-1, hub-1, operator-1, system_status ARMED

---

### 🔲 Step 14 — Simulators + Debug Dashboard ✅ DONE
**Simulators** (`code/src/main/java/code/simulator/`):
- `HomeownerSimulator.java` — `@Scheduled`; randomly ARM/DISARM `homeowner-1` every 30s (configurable via `hsms.sim.homeowner-interval-ms`)
- `OperatorSimulator.java` — registers `operator-1` as available on startup; polls every 5s; submits random decision (FALSE_ALARM 60%, REAL_THREAT 20%, UNCLEAR 20%) when assigned alert

**Dashboard** (`code/src/main/resources/static/dashboard.html`):
- Served at `http://localhost/dashboard.html`
- Polls `GET /internal/dashboard-state` every 2s
- Panels: cluster nodes + roles, election epoch/state, gossip heartbeat table, alert counts (QUEUED/IN_REVIEW), operator-1 state, recent messaging notifications

**Enable/disable**: `hsms.sim.enabled=true` in `application.yml`

---

### 🔲 Step 15 — Test Clients & Scripts
- `HubSimulator.java` (`src/test/java/code/simulator/`) — TCP client: REGISTER, send ALERT, PING, simulate disconnect + BATCH reconnect
- `scripts/test-scenario.sh` — end-to-end test using curl (no wscat; operator decisions are auto-driven by OperatorSimulator)

---

### 🔲 Step 16 — JUnit Tests (`src/test/java/code/`)
- `MonitoringServiceImplTest.java` — unit tests with Mockito: arm/disarm, alert intake, dedup, DISARMED drop, all 3 decision paths, queue timeout escalation
- `LeaderElectionServiceTest.java` — unit test election logic with mock UDP queues
- `GossiperTest.java` — unit test failure detection timing

---

### 🔲 Step 17 — `README.md`
- Prerequisites (Docker + Docker Compose only)
- Quick Start: `docker compose up --build`
- Full demo flow: system self-drives via simulators; open `http://localhost/dashboard.html` to watch; run HubSimulator manually for TCP demo
- Fault tolerance demos (kill leader, kill mongo node)
- Configuration reference (all env vars including `hsms.sim.*`)
- Spec links
- Note: UI diagrams in docs describe the full architecture; browser-facing frontends intentionally not implemented per professor guidance
