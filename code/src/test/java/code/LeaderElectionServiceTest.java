package code;

import code.cluster.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for LeaderElectionService.
 *
 * Tests the state machine, vote supersession logic, epoch handling, and the
 * onNewLeaderBroadcast shortcut — without starting the election thread's blocking loop.
 */
class LeaderElectionServiceTest {

    // Node under test: UDP port 8282 (highest → wins ties)
    private static final int    MY_UDP_PORT = 8282;
    private static final String MY_NODE_ID  = "monitoring-3";
    private static final String MY_NODE_URL = "http://monitoring-3:8082";

    // Two peers with lower UDP ports (lose in a tiebreak)
    private static final int    PEER1_PORT = 8280;
    private static final int    PEER2_PORT = 8281;
    private static final String PEER1_ID   = "monitoring-1";
    private static final String PEER2_ID   = "monitoring-2";

    private Map<String, ClusterNode> peers;
    private LinkedBlockingQueue<ElectionNotification> electionQueue;
    private UDPMessageSender mockSender;
    private LeaderElectionService service;

    @BeforeEach
    void setUp() throws Exception {
        peers = new HashMap<>();
        peers.put(PEER1_ID, new ClusterNode(PEER1_ID, "http://monitoring-1:8080",
                new InetSocketAddress("localhost", PEER1_PORT)));
        peers.put(PEER2_ID, new ClusterNode(PEER2_ID, "http://monitoring-2:8081",
                new InetSocketAddress("localhost", PEER2_PORT)));

        electionQueue = new LinkedBlockingQueue<>();

        // Subclass UDPMessageSender to suppress the DatagramSocket it normally opens
        mockSender = new UDPMessageSender() {
            @Override public void send(UDPMessage msg, InetSocketAddress target) { /* no-op */ }
        };

        service = new LeaderElectionService(
                MY_UDP_PORT, MY_NODE_ID, MY_NODE_URL,
                MY_UDP_PORT, peers, mockSender, electionQueue
        );
        // Don't start the thread — we call state-change methods directly
    }

    // ─── startElection ────────────────────────────────────────────────────────

    @Test
    void startElection_transitionsToLooking() {
        // Manually put the service in FOLLOWING first
        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 1L);
        assertEquals(LeaderElectionService.ServerState.FOLLOWING, service.getServerState());

        service.startElection();
        assertEquals(LeaderElectionService.ServerState.LOOKING, service.getServerState());
    }

    @Test
    void startElection_incrementsEpoch() {
        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 5L);
        long epochBefore = service.getEpoch();

        service.startElection();

        assertEquals(epochBefore + 1, service.getEpoch());
    }

    @Test
    void startElection_noopWhenAlreadyLooking() {
        // Service starts in LOOKING state (set in run() but also observable via startElection)
        // If already LOOKING, a second call should not increment epoch
        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 2L);
        service.startElection(); // → LOOKING, epoch = 3
        long epochAfterFirst = service.getEpoch();

        service.startElection(); // already LOOKING — should be no-op
        assertEquals(epochAfterFirst, service.getEpoch());
    }

    // ─── onNewLeaderBroadcast ─────────────────────────────────────────────────

    @Test
    void onNewLeaderBroadcast_transitionsToFollowing() {
        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 1L);

        assertEquals(LeaderElectionService.ServerState.FOLLOWING, service.getServerState());
        assertEquals(PEER1_ID, service.getCurrentLeaderNodeId());
    }

    @Test
    void onNewLeaderBroadcast_updatesEpochIfHigher() {
        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 10L);
        assertEquals(10L, service.getEpoch());
    }

    @Test
    void onNewLeaderBroadcast_doesNotLowerEpoch() {
        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 10L);
        service.onNewLeaderBroadcast(PEER2_ID, "http://monitoring-2:8081", 3L); // stale epoch
        assertEquals(10L, service.getEpoch()); // must not drop
    }

    @Test
    void onNewLeaderBroadcast_firesFollowerCallback() {
        AtomicBoolean callbackFired = new AtomicBoolean(false);
        service.setOnBecomeFollower(leaderId -> callbackFired.set(true));

        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 1L);

        assertTrue(callbackFired.get());
    }

    // ─── Vote supersession (Vote.supersedes) ─────────────────────────────────

    @Test
    void vote_higherEpochSupersedes() {
        Vote lower = new Vote(9000, 1);  // high ID, low epoch
        Vote higher = new Vote(8000, 2); // lower ID, higher epoch
        assertTrue(higher.supersedes(lower));
        assertFalse(lower.supersedes(higher));
    }

    @Test
    void vote_sameEpochHigherIdSupersedes() {
        Vote lower  = new Vote(8280, 1);
        Vote higher = new Vote(8282, 1);
        assertTrue(higher.supersedes(lower));
        assertFalse(lower.supersedes(higher));
    }

    @Test
    void vote_supersedes_nullOther() {
        Vote v = new Vote(8280, 1);
        assertTrue(v.supersedes(null));
    }

    @Test
    void vote_doesNotSupersedeSelf() {
        Vote v = new Vote(8282, 2);
        assertFalse(v.supersedes(v)); // same epoch + same id → not strictly greater
    }

    // ─── isLeader ────────────────────────────────────────────────────────────

    @Test
    void isLeader_falseWhenFollowing() {
        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 1L);
        assertFalse(service.isLeader());
    }

    @Test
    void isLeader_falseWhenLooking() {
        service.onNewLeaderBroadcast(PEER1_ID, "http://monitoring-1:8080", 1L);
        service.startElection();
        assertFalse(service.isLeader());
    }

    @Test
    void isLeader_trueWhenStateIsLeading() throws Exception {
        // LEADING is only set inside the private election loop, so we force it via reflection.
        var stateField = LeaderElectionService.class.getDeclaredField("state");
        stateField.setAccessible(true);
        stateField.set(service, LeaderElectionService.ServerState.LEADING);

        assertTrue(service.isLeader());
    }
}
