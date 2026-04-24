package code.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Daemon thread that owns a single DatagramSocket for sending.
 * Callers enqueue OutboundMessage objects; this thread drains the queue and fires UDP packets.
 *
 * Modeled after com3800/stage5 UDPMessageSender.java.
 */
public class UDPMessageSender extends Thread {

    private static final Logger log = LoggerFactory.getLogger(UDPMessageSender.class);

    public record OutboundMessage(UDPMessage message, InetSocketAddress target) {}

    private final LinkedBlockingQueue<OutboundMessage> queue = new LinkedBlockingQueue<>();
    private final DatagramSocket socket;

    public UDPMessageSender() throws Exception {
        this.socket = new DatagramSocket();
        setDaemon(true);
        setName("udp-sender");
    }

    /** Enqueue a message for async sending. Non-blocking. */
    public void send(UDPMessage message, InetSocketAddress target) {
        queue.offer(new OutboundMessage(message, target));
    }

    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            try {
                OutboundMessage outbound = queue.take();
                byte[] data = outbound.message().toBytes();
                DatagramPacket packet = new DatagramPacket(
                        data, data.length,
                        outbound.target().getAddress(),
                        outbound.target().getPort());
                socket.send(packet);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.warn("UDP send failed: {}", e.getMessage());
            }
        }
        socket.close();
    }
}
