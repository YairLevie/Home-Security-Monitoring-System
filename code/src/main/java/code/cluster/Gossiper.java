package code.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

// Gossip-based failure detector. Each node gossips heartbeat counters to a random
// live peer every GOSSIP_INTERVAL. On receive, counters are merged (take-max).
// 30s silence → node declared dead. Dead leader → triggers election.
public class Gossiper extends Thread {

    private static final Logger log = LoggerFactory.getLogger(Gossiper.class);

    static final long GOSSIP_INTERVAL_MS  = 3_000;
    static final long FAIL_INTERVAL_MS    = 30_000;
    static final long CLEANUP_INTERVAL_MS = 60_000;

    private final String myNodeId;
    private final int    myUdpPort;
    private final Map<String, ClusterNode> peers;      // nodeId → ClusterNode (excludes self)
    private final UDPMessageSender sender;
    private final LinkedBlockingQueue<UDPMessage> gossipQueue;
    private final LeaderElectionService electionService;

    private final Map<String, HeartbeatEntry> heartbeatTable = new LinkedHashMap<>();
    private long myCounter = 0;
    private volatile String currentLeaderNodeId;

    public Gossiper(String myNodeId,
                    int myUdpPort,
                    Map<String, ClusterNode> peers,
                    UDPMessageSender sender,
                    LinkedBlockingQueue<UDPMessage> gossipQueue,
                    LeaderElectionService electionService) {
        this.myNodeId        = myNodeId;
        this.myUdpPort       = myUdpPort;
        this.peers           = peers;
        this.sender          = sender;
        this.gossipQueue     = gossipQueue;
        this.electionService = electionService;
        setDaemon(true);
        setName("gossiper");

        // Seed table: self + all configured peers
        heartbeatTable.put(myNodeId, new HeartbeatEntry(0, Instant.now()));
        for (String peerId : peers.keySet()) {
            heartbeatTable.put(peerId, new HeartbeatEntry(0, Instant.now()));
        }
    }

    public void setCurrentLeaderNodeId(String nodeId) {
        this.currentLeaderNodeId = nodeId;
    }

    @Override
    public void run() {
        long lastGossipMs   = System.currentTimeMillis();
        long lastCleanupMs  = System.currentTimeMillis();

        while (!isInterrupted()) {
            try {
                long now = System.currentTimeMillis();

                if (now - lastGossipMs >= GOSSIP_INTERVAL_MS) {
                    doGossip();
                    checkForFailures();
                    lastGossipMs = now;
                }

                if (now - lastCleanupMs >= CLEANUP_INTERVAL_MS) {
                    cleanupDeadEntries();
                    lastCleanupMs = now;
                }

                // Drain at most one gossip message per 100 ms tick
                UDPMessage msg = gossipQueue.poll(100, TimeUnit.MILLISECONDS);
                if (msg != null) {
                    processGossipMessage(msg);
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.warn("Gossiper error: {}", e.getMessage());
            }
        }
        log.info("Gossiper stopped");
    }

    private void doGossip() {
        // Increment own heartbeat
        myCounter++;
        heartbeatTable.put(myNodeId, new HeartbeatEntry(myCounter, Instant.now()));

        List<ClusterNode> alivePeers = alivePeerList();
        if (alivePeers.isEmpty()) return;

        ClusterNode target = alivePeers.get(new Random().nextInt(alivePeers.size()));

        // Serialize: "nodeId:counter,nodeId:counter,..."
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, HeartbeatEntry> e : heartbeatTable.entrySet()) {
            ClusterNode node = peers.get(e.getKey());
            boolean isPeerDead = node != null && !node.isAlive();
            if (!isPeerDead) {
                sb.append(e.getKey()).append(':').append(e.getValue().getCounter()).append(',');
            }
        }

        UDPMessage msg = new UDPMessage(UDPMessageType.GOSSIP, myNodeId, myUdpPort, sb.toString());
        try {
            sender.send(msg, target.getUdpAddress());
        } catch (Exception e) {
            log.warn("Failed to send gossip to {}: {}", target.getNodeId(), e.getMessage());
        }
    }

    private void processGossipMessage(UDPMessage msg) {
        String senderId = msg.getSenderId();
        ClusterNode senderNode = peers.get(senderId);
        if (senderNode != null && !senderNode.isAlive()) {
            return; // drop from dead node
        }

        String payload = msg.getPayload();
        if (payload == null || payload.isBlank()) return;

        Instant now = Instant.now();
        for (String entry : payload.split(",")) {
            if (entry.isBlank()) continue;
            String[] parts = entry.split(":");
            if (parts.length != 2) continue;
            try {
                String nodeId = parts[0].trim();
                long counter  = Long.parseLong(parts[1].trim());

                // Skip dead peers
                ClusterNode node = peers.get(nodeId);
                if (node != null && !node.isAlive()) continue;

                HeartbeatEntry existing = heartbeatTable.get(nodeId);
                if (existing == null) {
                    heartbeatTable.put(nodeId, new HeartbeatEntry(counter, now));
                } else if (counter > existing.getCounter()) {
                    existing.setCounter(counter);
                    existing.setLastUpdated(now);
                }
            } catch (NumberFormatException ignored) { /* malformed entry */ }
        }
    }

    private void checkForFailures() {
        Instant now = Instant.now();

        for (Map.Entry<String, HeartbeatEntry> entry : heartbeatTable.entrySet()) {
            String nodeId = entry.getKey();
            if (nodeId.equals(myNodeId)) continue;

            ClusterNode node = peers.get(nodeId);
            if (node == null || !node.isAlive()) continue;

            long silenceMs = Duration.between(entry.getValue().getLastUpdated(), now).toMillis();
            if (silenceMs > FAIL_INTERVAL_MS) {
                log.warn("No heartbeat from {} for {}ms — marking dead", nodeId, silenceMs);
                node.setAlive(false);

                if (nodeId.equals(currentLeaderNodeId)) {
                    log.info("Dead node {} was the leader — triggering election", nodeId);
                    electionService.startElection();
                }
            }
        }
    }

    private void cleanupDeadEntries() {
        // ClusterNode.alive is authoritative; this just trims stale heartbeat state.
        heartbeatTable.entrySet().removeIf(e -> {
            String nodeId = e.getKey();
            if (nodeId.equals(myNodeId)) return false;
            ClusterNode node = peers.get(nodeId);
            return node != null && !node.isAlive();
        });
    }

    private List<ClusterNode> alivePeerList() {
        List<ClusterNode> alive = new ArrayList<>();
        for (ClusterNode n : peers.values()) {
            if (n.isAlive()) alive.add(n);
        }
        return alive;
    }

    // package-private hooks for unit tests
    void checkForFailuresPublic()              { checkForFailures(); }
    void processGossipMessagePublic(UDPMessage msg) { processGossipMessage(msg); }
    HeartbeatEntry getHeartbeatEntryPublic(String nodeId) { return heartbeatTable.get(nodeId); }

    public Map<String, Map<String, Object>> getHeartbeatDiagnostics() {
        synchronized (heartbeatTable) {
            Instant now = Instant.now();
            Map<String, Map<String, Object>> out = new LinkedHashMap<>();
            for (Map.Entry<String, HeartbeatEntry> e : heartbeatTable.entrySet()) {
                HeartbeatEntry he = e.getValue();
                long silenceMs = Duration.between(he.getLastUpdated(), now).toMillis();
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("counter", he.getCounter());
                row.put("lastUpdated", he.getLastUpdated().toString());
                row.put("silenceMs", silenceMs);
                ClusterNode cn = peers.get(e.getKey());
                row.put("clusterNodeAlive", cn == null ? null : cn.isAlive());
                out.put(e.getKey(), row);
            }
            return out;
        }
    }
}
