package code.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Daemon thread that listens on UDP_PORT and routes incoming datagrams to the
 * appropriate queue based on message type.
 *
 * GOSSIP  → gossipQueue   (consumed by Gossiper)
 * ELECTION → electionQueue (consumed by LeaderElectionService)
 *
 * Packets from known-dead nodes are silently dropped.
 *
 * Modeled after com3800/stage5 UDPMessageReceiver.java.
 */
public class UDPMessageReceiver extends Thread {

    private static final Logger log = LoggerFactory.getLogger(UDPMessageReceiver.class);
    private static final int BUFFER_SIZE = 65535;

    private final DatagramSocket socket;
    private final LinkedBlockingQueue<UDPMessage> gossipQueue;
    private final LinkedBlockingQueue<ElectionNotification> electionQueue;
    private final Set<String> deadNodes;         // nodeIds of known-dead peers

    public UDPMessageReceiver(int udpPort,
                               LinkedBlockingQueue<UDPMessage> gossipQueue,
                               LinkedBlockingQueue<ElectionNotification> electionQueue,
                               Set<String> deadNodes) throws Exception {
        this.socket = new DatagramSocket(udpPort);
        this.gossipQueue = gossipQueue;
        this.electionQueue = electionQueue;
        this.deadNodes = deadNodes;
        setDaemon(true);
        setName("udp-receiver");
    }

    @Override
    public void run() {
        byte[] buf = new byte[BUFFER_SIZE];
        while (!Thread.currentThread().isInterrupted()) {
            try {
                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                socket.receive(packet);

                UDPMessage msg = UDPMessage.fromBytes(packet.getData(), packet.getLength());

                // Drop messages from nodes we know are dead
                if (deadNodes.contains(msg.getSenderId())) {
                    continue;
                }

                switch (msg.getType()) {
                    case GOSSIP -> gossipQueue.offer(msg);
                    case ELECTION -> {
                        // Deserialize payload → ElectionNotification and route
                        ElectionNotification notification = parseElectionPayload(msg);
                        if (notification != null) {
                            electionQueue.offer(notification);
                        }
                    }
                }
            } catch (Exception e) {
                if (!socket.isClosed()) {
                    log.warn("UDP receive error: {}", e.getMessage());
                }
            }
        }
        socket.close();
    }

    private ElectionNotification parseElectionPayload(UDPMessage msg) {
        try {
            com.fasterxml.jackson.databind.ObjectMapper mapper =
                    new com.fasterxml.jackson.databind.ObjectMapper();
            ElectionPayload ep = mapper.readValue(msg.getPayload(), ElectionPayload.class);
            return new ElectionNotification(ep.getVote(), msg.getSenderId(), ep.getSenderUrl());
        } catch (Exception e) {
            log.warn("Failed to parse election payload from {}: {}", msg.getSenderId(), e.getMessage());
            return null;
        }
    }

    /** DTO for the JSON payload inside an ELECTION UDPMessage. */
    public static class ElectionPayload {
        private Vote vote;
        private String senderUrl;

        public Vote getVote() { return vote; }
        public void setVote(Vote vote) { this.vote = vote; }
        public String getSenderUrl() { return senderUrl; }
        public void setSenderUrl(String senderUrl) { this.senderUrl = senderUrl; }
    }
}
