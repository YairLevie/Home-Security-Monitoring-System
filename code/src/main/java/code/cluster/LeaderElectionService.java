package code.cluster;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.ObjectMapper;

// States: LOOKING → vote for self, broadcast, collect votes → LEADING or FOLLOWING.
// Quorum = majority. Tiebreak = higher UDP port (numeric ID). Modeled on com3800/stage5.
public class LeaderElectionService extends Thread {

    public enum ServerState { LOOKING, LEADING, FOLLOWING }

    private static final Logger log = LoggerFactory.getLogger(LeaderElectionService.class);
    private static final int FINALIZE_WAIT_MS            = 3_200;
    private static final int MAX_NOTIFICATION_INTERVAL_MS = 30_000;

    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    private final long   myNumericId;   // == myUdpPort; used as election tiebreak ID
    private final String myNodeId;      // string name, e.g. "monitoring-1"
    private final String myNodeUrl;     // HTTP URL of this node
    private final int    myUdpPort;
    private final Map<String, ClusterNode> peers;  // nodeId → ClusterNode (excludes self)
    private final UDPMessageSender sender;
    private final LinkedBlockingQueue<ElectionNotification> electionQueue;

    private volatile ServerState state         = ServerState.LOOKING;
    private volatile long        epoch         = 0;
    private volatile long        proposedLeaderId;  // UDP port of current best candidate
    private final Map<String, ElectionNotification> receivedVotes = new HashMap<>();

    private volatile String currentLeaderNodeId;
    private volatile String currentLeaderUrl;

    private Runnable              onBecomeLeader;
    private Consumer<String>      onBecomeFollower;   // receives leaderId String

    public LeaderElectionService(long myNumericId,
                                  String myNodeId,
                                  String myNodeUrl,
                                  int myUdpPort,
                                  Map<String, ClusterNode> peers,
                                  UDPMessageSender sender,
                                  LinkedBlockingQueue<ElectionNotification> electionQueue) {
        this.myNumericId     = myNumericId;
        this.myNodeId        = myNodeId;
        this.myNodeUrl       = myNodeUrl;
        this.myUdpPort       = myUdpPort;
        this.peers           = peers;
        this.sender          = sender;
        this.electionQueue   = electionQueue;
        this.proposedLeaderId = myNumericId;
        setDaemon(true);
        setName("leader-election");
    }

    public void setOnBecomeLeader(Runnable cb)          { this.onBecomeLeader   = cb; }
    public void setOnBecomeFollower(Consumer<String> cb){ this.onBecomeFollower = cb; }

    public boolean     isLeader()              { return state == ServerState.LEADING;  }
    public ServerState getServerState()        { return state;                         }
    public long        getEpoch()              { return epoch;                         }
    public String      getCurrentLeaderNodeId(){ return currentLeaderNodeId;           }
    public String      getCurrentLeaderUrl()   { return currentLeaderUrl;              }

    /** Externally set leader info (called when this node is told who won). */
    public void setCurrentLeader(String nodeId, String nodeUrl) {
        this.currentLeaderNodeId = nodeId;
        this.currentLeaderUrl    = nodeUrl;
    }

    public synchronized void startElection() {
        if (state == ServerState.LOOKING) return;
        log.info("Election triggered (was {}), starting epoch {}", state, epoch + 1);
        state = ServerState.LOOKING;
        epoch++;
        proposedLeaderId = myNumericId;
        receivedVotes.clear();
        notifyAll();
    }

    public synchronized void onNewLeaderBroadcast(String leaderId, String leaderUrl, long leaderEpoch) {
        log.info("Received new-leader broadcast: leader={} epoch={}", leaderId, leaderEpoch);
        this.epoch               = Math.max(this.epoch, leaderEpoch);
        this.currentLeaderNodeId = leaderId;
        this.currentLeaderUrl    = leaderUrl;
        this.state               = ServerState.FOLLOWING;
        notifyAll();
        if (onBecomeFollower != null) onBecomeFollower.accept(leaderId);
    }

    @Override
    public void run() {
        synchronized (this) {
            state = ServerState.LOOKING;
            epoch = 1;
            proposedLeaderId = myNumericId;
        }

        while (!isInterrupted()) {
            try {
                synchronized (this) {
                    while (state != ServerState.LOOKING) {
                        wait(5_000);
                    }
                }

                if (state == ServerState.LOOKING) {
                    lookForLeader();
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Election loop error: {}", e.getMessage(), e);
            }
        }
        log.info("LeaderElectionService stopped");
    }

    private void lookForLeader() throws InterruptedException {
        log.info("lookForLeader() starting — epoch={} proposing={}", epoch, proposedLeaderId);

        synchronized (this) {
            receivedVotes.clear();
            receivedVotes.put(myNodeId, myNotification());
        }

        broadcastVote();

        int timeoutMs = 1_000;

        while (state == ServerState.LOOKING) {
            ElectionNotification n = electionQueue.poll(timeoutMs, TimeUnit.MILLISECONDS);

            if (n == null) {
                // No message — re-broadcast with exponential backoff
                broadcastVote();
                timeoutMs = Math.min(timeoutMs * 2, MAX_NOTIFICATION_INTERVAL_MS);
                continue;
            }

            timeoutMs = 1_000; // reset backoff on any message

            String senderId   = n.getSenderId();
            Vote   incomingV  = n.getVote();

            // Drop from dead peers
            ClusterNode senderNode = peers.get(senderId);
            if (senderNode != null && !senderNode.isAlive()) continue;

            long inEpoch  = incomingV.getEpoch();
            long inLeader = incomingV.getProposedLeaderId();

            // Stale epoch — ignore
            if (inEpoch < epoch) continue;

            boolean epochAdvanced = false;
            synchronized (this) {
                if (inEpoch > epoch) {
                    // Higher epoch: update ours, clear votes, re-seed with self
                    epoch = inEpoch;
                    receivedVotes.clear();
                    receivedVotes.put(myNodeId, myNotification());
                    epochAdvanced = true;
                }

                // Adopt better candidate
                if (epochAdvanced || supersedesCurrentVote(inLeader, inEpoch)) {
                    proposedLeaderId = inLeader;
                    receivedVotes.put(myNodeId, myNotification());
                    broadcastVote();
                }

                receivedVotes.put(senderId, n);
            }

            // Check quorum
            if (haveEnoughVotes()) {
                boolean foundBetter = waitForBetterVotes();
                if (!foundBetter) {
                    acceptWinner();
                    return;
                }
                // Found a better vote during finalization — restart loop
                broadcastVote();
            }
        }
    }

    // Returns true if a better vote arrived during the finalize window (restart election),
    // false if no better vote came in (current proposedLeaderId is confirmed winner).
    private boolean waitForBetterVotes() throws InterruptedException {
        long deadline = System.currentTimeMillis() + FINALIZE_WAIT_MS;
        while (System.currentTimeMillis() < deadline) {
            long remaining = deadline - System.currentTimeMillis();
            if (remaining <= 0) break;

            ElectionNotification n = electionQueue.poll(remaining, TimeUnit.MILLISECONDS);
            if (n == null) break;

            Vote v = n.getVote();
            String senderId = n.getSenderId();
            ClusterNode senderNode = peers.get(senderId);
            if (senderNode != null && !senderNode.isAlive()) continue;

            synchronized (this) {
                if (supersedesCurrentVote(v.getProposedLeaderId(), v.getEpoch())) {
                    // Better candidate arrived — put back and restart
                    electionQueue.put(n);
                    epoch            = Math.max(epoch, v.getEpoch());
                    proposedLeaderId = v.getProposedLeaderId();
                    receivedVotes.put(myNodeId, myNotification());
                    return true;
                }
                receivedVotes.put(senderId, n);
            }
        }
        return false;
    }

    private synchronized void acceptWinner() {
        electionQueue.clear();
        if (proposedLeaderId == myNumericId) {
            log.info("*** Became LEADER (epoch={}) ***", epoch);
            state                = ServerState.LEADING;
            currentLeaderNodeId  = myNodeId;
            currentLeaderUrl     = myNodeUrl;
            if (onBecomeLeader != null) onBecomeLeader.run();
        } else {
            String leaderNodeId = resolveNodeId(proposedLeaderId);
            String leaderUrl    = resolveNodeUrl(proposedLeaderId);
            log.info("Became FOLLOWER — leader={} epoch={}", leaderNodeId, epoch);
            state                = ServerState.FOLLOWING;
            currentLeaderNodeId  = leaderNodeId;
            currentLeaderUrl     = leaderUrl;
            if (onBecomeFollower != null) onBecomeFollower.accept(leaderNodeId);
        }
    }

    private synchronized boolean supersedesCurrentVote(long newId, long newEpoch) {
        return newEpoch > epoch || (newEpoch == epoch && newId > proposedLeaderId);
    }

    private synchronized boolean haveEnoughVotes() {
        int quorum = ((peers.size() + 1) / 2) + 1;  // majority of all configured nodes
        int count  = 0;
        for (ElectionNotification n : receivedVotes.values()) {
            if (n.getVote().getProposedLeaderId() == proposedLeaderId) count++;
        }
        return count >= quorum;
    }

    private synchronized ElectionNotification myNotification() {
        return new ElectionNotification(new Vote(proposedLeaderId, epoch), myNodeId, myNodeUrl);
    }

    private synchronized void broadcastVote() {
        ElectionPayload payload = new ElectionPayload(new Vote(proposedLeaderId, epoch), myNodeUrl);
        String json;
        try {
            json = MAPPER.writeValueAsString(payload);
        } catch (Exception e) {
            log.error("Failed to serialize election payload", e);
            return;
        }
        UDPMessage msg = new UDPMessage(UDPMessageType.ELECTION, myNodeId, myUdpPort, json);
        for (ClusterNode peer : peers.values()) {
            if (peer.isAlive()) {
                sender.send(msg, peer.getUdpAddress());
            }
        }
    }

    private String resolveNodeId(long numericId) {
        for (ClusterNode node : peers.values()) {
            if (node.getUdpAddress().getPort() == numericId) return node.getNodeId();
        }
        return String.valueOf(numericId);
    }

    private String resolveNodeUrl(long numericId) {
        for (ClusterNode node : peers.values()) {
            if (node.getUdpAddress().getPort() == numericId) return node.getNodeUrl();
        }
        return null;
    }

    // JSON payload inside an ELECTION UDPMessage — field names must match UDPMessageReceiver.ElectionPayload
    public static class ElectionPayload {
        private Vote   vote;
        private String senderUrl;

        public ElectionPayload() {}
        public ElectionPayload(Vote vote, String senderUrl) {
            this.vote      = vote;
            this.senderUrl = senderUrl;
        }
        public Vote   getVote()      { return vote;      }
        public void   setVote(Vote v){ this.vote = v;    }
        public String getSenderUrl() { return senderUrl; }
        public void   setSenderUrl(String u){ this.senderUrl = u; }
    }
}
