package code.cluster;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for Gossiper failure detection logic.
 *
 * We do NOT start the Gossiper thread. Instead we call the package-visible
 * helpers directly so we can control time without real sleeps.
 *
 * Tested behaviors:
 *  - A peer whose heartbeat entry is older than FAIL_INTERVAL_MS is declared dead.
 *  - A peer that IS being updated regularly is NOT declared dead.
 *  - When the dead peer was the current leader, startElection() is triggered.
 *  - When the dead peer was NOT the leader, no election is triggered.
 */
class GossiperTest {

    private static final String MY_NODE   = "monitoring-1";
    private static final int    MY_PORT   = 8280;
    private static final String PEER2_ID  = "monitoring-2";
    private static final String PEER3_ID  = "monitoring-3";

    private Map<String, ClusterNode> peers;
    private ClusterNode peer2Node;
    private ClusterNode peer3Node;
    private TestElectionService electionService;
    private Gossiper gossiper;

    @BeforeEach
    void setUp() throws Exception {
        peers = new HashMap<>();
        peer2Node = new ClusterNode(PEER2_ID, "http://monitoring-2:8081",
                new InetSocketAddress("localhost", 8281));
        peer3Node = new ClusterNode(PEER3_ID, "http://monitoring-3:8082",
                new InetSocketAddress("localhost", 8282));
        peers.put(PEER2_ID, peer2Node);
        peers.put(PEER3_ID, peer3Node);

        electionService = new TestElectionService();

        UDPMessageSender noOpSender = new UDPMessageSender() {
            @Override public void send(UDPMessage msg, InetSocketAddress target) { /* no-op */ }
        };

        gossiper = new Gossiper(
                MY_NODE, MY_PORT, peers,
                noOpSender,
                new LinkedBlockingQueue<>(),
                electionService
        );
    }

    // ─── failure detection ────────────────────────────────────────────────────

    @Test
    void peerNotHeardFrom_isMarkedDead() {
        // Backdate peer2's lastUpdated well beyond FAIL_INTERVAL
        backdatePeer(PEER2_ID, Gossiper.FAIL_INTERVAL_MS + 5_000);

        gossiper.checkForFailuresPublic();

        assertFalse(peer2Node.isAlive(), "Peer2 should be declared dead");
    }

    @Test
    void peerHeardFromRecently_remainsAlive() {
        // peer3's lastUpdated is recent (just now) — should not be declared dead
        gossiper.checkForFailuresPublic();

        assertTrue(peer3Node.isAlive(), "Peer3 with recent heartbeat should remain alive");
    }

    @Test
    void deadPeerWasLeader_triggersElection() {
        gossiper.setCurrentLeaderNodeId(PEER2_ID);
        backdatePeer(PEER2_ID, Gossiper.FAIL_INTERVAL_MS + 5_000);

        gossiper.checkForFailuresPublic();

        assertTrue(electionService.electionStarted, "Election should be triggered when leader dies");
    }

    @Test
    void deadPeerWasNotLeader_noElectionTriggered() {
        gossiper.setCurrentLeaderNodeId(PEER3_ID); // peer3 is leader, peer2 dies
        backdatePeer(PEER2_ID, Gossiper.FAIL_INTERVAL_MS + 5_000);

        gossiper.checkForFailuresPublic();

        assertFalse(electionService.electionStarted,
                "Election should NOT be triggered when a non-leader peer dies");
    }

    @Test
    void alreadyDeadPeer_notProcessedAgain() {
        peer2Node.setAlive(false); // already dead
        backdatePeer(PEER2_ID, Gossiper.FAIL_INTERVAL_MS + 5_000);
        gossiper.setCurrentLeaderNodeId(PEER2_ID); // pretend it was leader

        gossiper.checkForFailuresPublic();

        // Since node is already dead, failure detection skips it → no election triggered
        assertFalse(electionService.electionStarted,
                "Already-dead peer should not re-trigger election");
    }

    // ─── gossip message merging ───────────────────────────────────────────────

    @Test
    void gossipMessage_higherCounterUpdatesEntry() {
        // Synthesize a GOSSIP message from peer2 with a high counter
        String payload = PEER2_ID + ":999,";
        UDPMessage gossipMsg = new UDPMessage(UDPMessageType.GOSSIP, PEER2_ID, 8281, payload);

        gossiper.processGossipMessagePublic(gossipMsg);

        HeartbeatEntry entry = gossiper.getHeartbeatEntryPublic(PEER2_ID);
        assertNotNull(entry);
        assertEquals(999L, entry.getCounter());
    }

    @Test
    void gossipMessage_lowerCounterIgnored() {
        // First set peer2 counter to 50
        String payload1 = PEER2_ID + ":50,";
        gossiper.processGossipMessagePublic(
                new UDPMessage(UDPMessageType.GOSSIP, PEER2_ID, 8281, payload1));

        // Then try to merge with counter 10 (stale)
        String payload2 = PEER2_ID + ":10,";
        gossiper.processGossipMessagePublic(
                new UDPMessage(UDPMessageType.GOSSIP, PEER2_ID, 8281, payload2));

        assertEquals(50L, gossiper.getHeartbeatEntryPublic(PEER2_ID).getCounter());
    }

    @Test
    void gossipMessage_fromDeadPeer_isDropped() {
        peer2Node.setAlive(false);
        String payload = PEER2_ID + ":9999,";
        UDPMessage msg = new UDPMessage(UDPMessageType.GOSSIP, PEER2_ID, 8281, payload);

        long counterBefore = gossiper.getHeartbeatEntryPublic(PEER2_ID).getCounter();
        gossiper.processGossipMessagePublic(msg);

        // Counter should not have been updated from a dead node
        assertEquals(counterBefore, gossiper.getHeartbeatEntryPublic(PEER2_ID).getCounter());
    }

    // ─── Helpers ─────────────────────────────────────────────────────────────

    /** Backdate the heartbeat entry for a peer to simulate missed gossip. */
    private void backdatePeer(String nodeId, long ageMs) {
        HeartbeatEntry entry = gossiper.getHeartbeatEntryPublic(nodeId);
        if (entry != null) {
            entry.setLastUpdated(Instant.now().minusMillis(ageMs));
        }
    }

    // ─── Test double for LeaderElectionService ────────────────────────────────

    /** Minimal LeaderElectionService subclass that records whether startElection() was called. */
    static class TestElectionService extends LeaderElectionService {

        boolean electionStarted = false;

        TestElectionService() throws Exception {
            super(
                8280L, "monitoring-1", "http://monitoring-1:8080",
                8280, new HashMap<>(),
                new UDPMessageSender() {
                    @Override public void send(UDPMessage msg, InetSocketAddress target) {}
                },
                new LinkedBlockingQueue<>()
            );
        }

        @Override
        public synchronized void startElection() {
            electionStarted = true;
        }
    }
}
