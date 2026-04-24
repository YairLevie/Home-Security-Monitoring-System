package code.hub;

import code.model.Alert;
import code.monitoring.MonitoringService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Handles a single Home Hub TCP connection.
 *
 * Framing: 4-byte big-endian length prefix + UTF-8 JSON body.
 *
 * Message types (Hub → Server):
 *   REGISTER  {hubId}              — verify registered; mark connected; send ACK
 *   ALERT     {alert: {...}}       — receive alert; send {type:"ACK", alertId}
 *   BATCH     {alerts: [...]}      — reconnect batch; send {type:"BATCH_ACK"}
 *   PING                           — send PONG; reset missed-ping counter
 *   PONG                           — reset missed-ping counter (reply to server PING)
 *
 * Server-side keepalive: send PING every hub-heartbeat-interval-s seconds.
 * After hub-missed-pings-threshold consecutive missed PONGs, close + reportHubConnectionLost.
 */
public class HubConnectionHandler implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(HubConnectionHandler.class);
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    private static final int HEARTBEAT_INTERVAL_S = 30;
    private static final int MISSED_THRESHOLD     = 3;

    private final Socket socket;
    private final MonitoringService monitoringService;

    private String hubId;
    private final AtomicInteger missedPings = new AtomicInteger(0);
    private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();

    public HubConnectionHandler(Socket socket, MonitoringService monitoringService) {
        this.socket = socket;
        this.monitoringService = monitoringService;
    }

    @Override
    public void run() {
        try (DataInputStream in  = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {

            while (!socket.isClosed()) {
                // Read framed message: 4-byte length + JSON body
                int length = in.readInt();
                byte[] body = new byte[length];
                in.readFully(body);

                JsonNode msg = MAPPER.readTree(body);
                String type = msg.path("type").asText();

                switch (type) {
                    case "REGISTER" -> handleRegister(msg, out);
                    case "ALERT"    -> handleAlert(msg, out);
                    case "BATCH"    -> handleBatch(msg, out);
                    case "PING"     -> sendFrame(out, pong());
                    case "PONG"     -> missedPings.set(0);
                    default         -> log.warn("Unknown hub message type: {}", type);
                }
            }

        } catch (EOFException e) {
            log.info("Hub {} disconnected (EOF)", hubId);
        } catch (Exception e) {
            log.warn("Hub {} connection error [closed={}]: {} — {}", hubId, socket.isClosed(),
                    e.getClass().getSimpleName(), e.getMessage());
        } finally {
            pingScheduler.shutdownNow();
            reportLostIfRegistered();
            try { socket.close(); } catch (Exception ignored) {}
        }
    }

    // -------------------------------------------------------------------------

    private void handleRegister(JsonNode msg, DataOutputStream out) throws Exception {
        hubId = msg.path("hubId").asText();
        log.info("Hub {} registered", hubId);
        monitoringService.reportHubReconnected(hubId, List.of()); // mark connected
        sendFrame(out, ack("REGISTER_ACK", null));
        startPingLoop(out);
    }

    private void handleAlert(JsonNode msg, DataOutputStream out) throws Exception {
        Alert alert = MAPPER.treeToValue(msg.get("alert"), Alert.class);
        String alertId = monitoringService.receiveAlert(alert);
        sendFrame(out, ack("ACK", alertId));
    }

    private void handleBatch(JsonNode msg, DataOutputStream out) throws Exception {
        List<Alert> buffered = new ArrayList<>();
        for (JsonNode node : msg.path("alerts")) {
            buffered.add(MAPPER.treeToValue(node, Alert.class));
        }
        monitoringService.reportHubReconnected(hubId, buffered);
        sendFrame(out, ack("BATCH_ACK", null));
    }

    private void startPingLoop(DataOutputStream out) {
        pingScheduler.scheduleAtFixedRate(() -> {
            try {
                int missed = missedPings.incrementAndGet();
                if (missed > MISSED_THRESHOLD) {
                    log.warn("Hub {} missed {} pings — closing connection", hubId, missed);
                    socket.close();
                    return;
                }
                sendFrame(out, ping());
            } catch (Exception e) {
                log.debug("Ping to hub {} failed: {}", hubId, e.getMessage());
            }
        }, HEARTBEAT_INTERVAL_S, HEARTBEAT_INTERVAL_S, TimeUnit.SECONDS);
    }

    private void reportLostIfRegistered() {
        if (hubId != null) {
            try {
                monitoringService.reportHubConnectionLost(hubId);
            } catch (Exception e) {
                log.warn("reportHubConnectionLost failed for {}: {}", hubId, e.getMessage());
            }
        }
    }

    // -------------------------------------------------------------------------
    // Framing helpers
    // -------------------------------------------------------------------------

    private static void sendFrame(DataOutputStream out, byte[] json) throws IOException {
        synchronized (out) {
            out.writeInt(json.length);
            out.write(json);
            out.flush();
        }
    }

    private static byte[] ack(String type, String alertId) throws Exception {
        ObjectNode node = MAPPER.createObjectNode().put("type", type);
        if (alertId != null) node.put("alertId", alertId);
        return MAPPER.writeValueAsBytes(node);
    }

    private static byte[] ping() throws Exception {
        return MAPPER.writeValueAsBytes(MAPPER.createObjectNode().put("type", "PING"));
    }

    private static byte[] pong() throws Exception {
        return MAPPER.writeValueAsBytes(MAPPER.createObjectNode().put("type", "PONG"));
    }
}
