package code.cluster;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Component;

import code.monitoring.MonitoringService;

// Starts and wires all cluster threads (UDP sender/receiver, gossiper, election).
// Also owns the in-memory operator session map (operatorId → nodeUrl) that all
// nodes keep in sync via HTTP broadcasts.
@Component
public class ClusterManager implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(ClusterManager.class);

    @Value("${hsms.node-id}")
    private String nodeId;

    @Value("${hsms.node-url}")
    private String nodeUrl;

    @Value("${hsms.udp-port}")
    private int udpPort;

    @Value("${hsms.cluster-peers}")
    private String clusterPeersConfig;

    // @Lazy breaks the circular dependency: ClusterManager → MonitoringService → ClusterManager
    @Autowired @Lazy
    private MonitoringService monitoringService;

    @Autowired @Lazy
    private InternalNodeClient internalNodeClient;

    private final ConcurrentHashMap<String, String> operatorSessionMap = new ConcurrentHashMap<>();

    private Map<String, ClusterNode> peers;
    private final Set<String> deadNodeIds = ConcurrentHashMap.newKeySet();

    private final LinkedBlockingQueue<UDPMessage>           gossipQueue   = new LinkedBlockingQueue<>();
    private final LinkedBlockingQueue<ElectionNotification> electionQueue = new LinkedBlockingQueue<>();

    private UDPMessageSender      udpSender;
    private UDPMessageReceiver    udpReceiver;
    private Gossiper              gossiper;
    private LeaderElectionService electionService;

    @Override
    public void run(String... args) throws Exception {
        peers = parsePeers(clusterPeersConfig);
        log.info("ClusterManager starting: nodeId={} udpPort={} peers={}", nodeId, udpPort, peers.keySet());

        udpSender = new UDPMessageSender();
        udpSender.start();

        udpReceiver = new UDPMessageReceiver(udpPort, gossipQueue, electionQueue, deadNodeIds);
        udpReceiver.start();

        long myNumericId = udpPort;

        electionService = new LeaderElectionService(
                myNumericId, nodeId, nodeUrl, udpPort, peers, udpSender, electionQueue);

        gossiper = new Gossiper(nodeId, udpPort, peers, udpSender, gossipQueue, electionService);

        // Wire callbacks before starting threads
        electionService.setOnBecomeLeader(() -> {
            gossiper.setCurrentLeaderNodeId(nodeId);
            onBecomeLeader();
        });
        electionService.setOnBecomeFollower(leaderId -> {
            gossiper.setCurrentLeaderNodeId(leaderId);
            onBecomeFollower(leaderId);
        });

        gossiper.start();
        electionService.start();

        log.info("All cluster threads started. Initial election in progress...");
    }

    private void onBecomeLeader() {
        log.info("Node {} became LEADER (epoch={})", nodeId, electionService.getEpoch());

        for (ClusterNode peer : getLivePeers()) {
            try {
                internalNodeClient.broadcastNewLeader(
                        peer.getNodeUrl(), nodeId, nodeUrl, electionService.getEpoch());
            } catch (Exception e) {
                log.warn("Failed to notify peer {} of new leader: {}", peer.getNodeId(), e.getMessage());
            }
        }

        rebuildOperatorSessionMap();

        // Reset any IN_REVIEW alerts whose operator is gone (left over from old leader)
        try {
            monitoringService.recoverOrphanedAlerts(new java.util.HashSet<>(operatorSessionMap.keySet()));
        } catch (Exception e) {
            log.warn("recoverOrphanedAlerts failed after becoming leader: {}", e.getMessage());
        }

        try {
            monitoringService.tryAssignNextQueuedAlert();
        } catch (Exception e) {
            log.warn("tryAssignNextQueuedAlert failed after becoming leader: {}", e.getMessage());
        }
    }

    private void onBecomeFollower(String leaderId) {
        log.info("Node {} became FOLLOWER — leader={}", nodeId, leaderId);
    }

    private void rebuildOperatorSessionMap() {
        // Keep local sessions — the operator's WebSocket may be connected to this node,
        // and those entries only exist in this JVM's map.
        final Map<String, String> localSnapshot = new HashMap<>(operatorSessionMap);

        operatorSessionMap.clear();
        operatorSessionMap.putAll(localSnapshot);
        for (ClusterNode peer : getLivePeers()) {
            try {
                Map<String, String> sessions = internalNodeClient.fetchOperatorSessions(peer.getNodeUrl());
                operatorSessionMap.putAll(sessions);
                log.debug("Fetched {} sessions from {}", sessions.size(), peer.getNodeId());
            } catch (Exception e) {
                log.warn("Failed to fetch sessions from {}: {}", peer.getNodeId(), e.getMessage());
            }
        }
        log.info("Rebuilt operator session map: {} entries (seeded local={})",
                operatorSessionMap.size(), localSnapshot.size());
    }

    public boolean isLeader() {
        return electionService != null && electionService.isLeader();
    }

    public String getCurrentLeaderUrl() {
        return electionService != null ? electionService.getCurrentLeaderUrl() : null;
    }

    public String getCurrentLeaderNodeId() {
        return electionService != null ? electionService.getCurrentLeaderNodeId() : null;
    }

    public String getMyNodeId()  { return nodeId;  }
    public String getMyNodeUrl() { return nodeUrl; }

    public List<ClusterNode> getLivePeers() {
        List<ClusterNode> live = new ArrayList<>();
        for (ClusterNode n : peers.values()) {
            if (n.isAlive()) live.add(n);
        }
        return live;
    }

    public Collection<ClusterNode> getPeerNodes() {
        if (peers == null) return List.of();
        return Collections.unmodifiableCollection(new ArrayList<>(peers.values()));
    }

    // Snapshot used by the debug dashboard
    public Map<String, Object> getLocalClusterDemoSnapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("nodeId", nodeId);
        m.put("nodeUrl", nodeUrl);
        m.put("udpPort", udpPort);
        if (electionService != null) {
            m.put("electionState", electionService.getServerState().name());
            m.put("isLeader", electionService.isLeader());
            m.put("epoch", electionService.getEpoch());
            m.put("leaderNodeId", electionService.getCurrentLeaderNodeId());
            m.put("leaderUrl", electionService.getCurrentLeaderUrl());
        }
        if (gossiper != null) {
            m.put("heartbeatTable", gossiper.getHeartbeatDiagnostics());
        }
        List<Map<String, Object>> peerRows = new ArrayList<>();
        if (peers != null) {
            for (ClusterNode n : peers.values()) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("nodeId", n.getNodeId());
                row.put("nodeUrl", n.getNodeUrl());
                row.put("udpPort", n.getUdpAddress().getPort());
                row.put("alive", n.isAlive());
                peerRows.add(row);
            }
        }
        m.put("peers", peerRows);
        m.put("deadNodeIdsMarked", new ArrayList<>(deadNodeIds));
        m.put("operatorSessions", getAllOperatorSessions());
        return m;
    }

    public void markNodeDead(String peerId) {
        deadNodeIds.add(peerId);
        ClusterNode node = peers.get(peerId);
        if (node != null) node.setAlive(false);
        log.info("Marked node {} as dead", peerId);
    }

    public void addOperatorSession(String operatorId, String operatorNodeUrl) {
        operatorSessionMap.put(operatorId, operatorNodeUrl);
    }

    public void removeOperatorSession(String operatorId) {
        operatorSessionMap.remove(operatorId);
    }

    // Returns the nodeUrl holding this operator's WebSocket, or null
    public String getOperatorNodeUrl(String operatorId) {
        return operatorSessionMap.get(operatorId);
    }

    public Map<String, String> getAllOperatorSessions() {
        return Collections.unmodifiableMap(new HashMap<>(operatorSessionMap));
    }

    // Called by InternalController when a peer broadcasts a new leader
    public void onNewLeaderBroadcast(String leaderId, String leaderUrl, long leaderEpoch) {
        gossiper.setCurrentLeaderNodeId(leaderId);
        electionService.onNewLeaderBroadcast(leaderId, leaderUrl, leaderEpoch);
    }

    // Called by InternalController when a peer broadcasts an operator session change
    public void onSessionUpdate(String type, String operatorId, String operatorNodeUrl) {
        if ("add".equalsIgnoreCase(type)) {
            operatorSessionMap.put(operatorId, operatorNodeUrl);
            log.debug("Session add: operator={} node={}", operatorId, operatorNodeUrl);
        } else if ("remove".equalsIgnoreCase(type)) {
            operatorSessionMap.remove(operatorId);
            log.debug("Session remove: operator={}", operatorId);
        }
    }

    // Parses CLUSTER_PEERS = "monitoring-1:8280,monitoring-2:8281,..."
    // host == nodeId of that peer; HTTP port is derived as udpPort - 200; self is skipped
    private Map<String, ClusterNode> parsePeers(String config) {
        Map<String, ClusterNode> result = new LinkedHashMap<>();
        if (config == null || config.isBlank()) return result;

        for (String entry : config.split(",")) {
            entry = entry.trim();
            if (entry.isBlank()) continue;

            String[] parts = entry.split(":");
            if (parts.length < 2) {
                log.warn("Malformed CLUSTER_PEERS entry: '{}'", entry);
                continue;
            }

            String host    = parts[0].trim();
            int    peerUdp = Integer.parseInt(parts[1].trim());

            if (peerUdp == udpPort) continue; // skip self

            int    peerHttp = peerUdp - 200;
            String peerUrl  = "http://" + host + ":" + peerHttp;

            InetSocketAddress udpAddr = new InetSocketAddress(host, peerUdp);
            ClusterNode node = new ClusterNode(host, peerUrl, udpAddr);
            result.put(host, node);
            log.debug("Registered peer: nodeId={} url={} udp={}", host, peerUrl, peerUdp);
        }
        return result;
    }
}
