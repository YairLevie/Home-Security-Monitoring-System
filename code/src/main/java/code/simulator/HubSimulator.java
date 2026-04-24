package code.simulator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/**
 * HubSimulator — two concurrent TCP clients simulating hub-1 (homeowner-1) and
 * hub-2 (homeowner-2). Each sends 5 alerts for a total of 10, then pings 3x.
 *
 * Connects to localhost:9090 (Nginx TCP stream proxy → HubTcpServer).
 * Framing: 4-byte big-endian length + UTF-8 JSON.
 *
 * Run: java -cp code/target/hsms-1.0-SNAPSHOT.jar code.simulator.HubSimulator [host] [port]
 */
public class HubSimulator {

    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    // hub-1 belongs to homeowner-1 (Alice Smith)
    private static final String[][] HUB1_ALERTS = {
        { "MOTION_DETECTED", "Front Door",      "HIGH"     },
        { "GLASS_BREAK",     "Living Room",     "CRITICAL" },
        { "DOOR_OPEN",       "Back Door",       "MEDIUM"   },
        { "SMOKE_DETECTED",  "Kitchen",         "CRITICAL" },
        { "MOTION_DETECTED", "Garage",          "LOW"      },
    };

    // hub-2 belongs to homeowner-2 (Bob Jones)
    private static final String[][] HUB2_ALERTS = {
        { "GLASS_BREAK",     "Basement Window", "CRITICAL" },
        { "MOTION_DETECTED", "Master Bedroom",  "HIGH"     },
        { "DOOR_OPEN",       "Side Entrance",   "MEDIUM"   },
        { "SMOKE_DETECTED",  "Upstairs Hall",   "CRITICAL" },
        { "MOTION_DETECTED", "Backyard",        "LOW"      },
    };

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "localhost";
        int    port = args.length > 1 ? Integer.parseInt(args[1]) : 9090;

        log("=== HSMS Hub Simulator ===");
        log("Simulating hub-1 (homeowner-1/Alice) and hub-2 (homeowner-2/Bob) → %s:%d", host, port);

        Thread t1 = new Thread(() -> {
            try { runHub("hub-1", "homeowner-1", HUB1_ALERTS, host, port, 0); }
            catch (Exception e) { log("[hub-1] ERROR: %s", e.getMessage()); }
        }, "hub-1-thread");

        Thread t2 = new Thread(() -> {
            try { runHub("hub-2", "homeowner-2", HUB2_ALERTS, host, port, 800); }
            catch (Exception e) { log("[hub-2] ERROR: %s", e.getMessage()); }
        }, "hub-2-thread");

        t1.start();
        t2.start();
        t1.join();
        t2.join();

        log("\n=== Simulation complete. Watch http://localhost/dashboard.html for results. ===");
    }

    private static void runHub(String hubId, String homeownerId, String[][] alerts,
                                String host, int port, long startDelayMs) throws Exception {
        if (startDelayMs > 0) Thread.sleep(startDelayMs);

        try (Socket sock = new Socket(host, port);
             DataInputStream  in  = new DataInputStream(new BufferedInputStream(sock.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(sock.getOutputStream()))) {

            send(out, register(hubId));
            JsonNode ack = recv(in);
            log("[%s] REGISTER → %s", hubId, ack);

            for (String[] alert : alerts) {
                String alertId  = "sim-" + hubId + "-" + UUID.randomUUID().toString().substring(0, 6);
                String alertJson = buildAlert(alertId, hubId, homeownerId, alert[0], alert[1], alert[2]);
                send(out, alertMsg(alertJson));
                log("[%s → %s] ALERT %-16s %-10s %-8s → %s",
                    hubId, homeownerId, alert[1], alert[0], alert[2], recv(in));
                Thread.sleep(400);
            }

            log("[%s] Pinging 3× ...", hubId);
            for (int i = 0; i < 3; i++) {
                Thread.sleep(5_000);
                send(out, ping());
                log("[%s] PING → %s", hubId, recv(in));
            }
        }
    }

    private static byte[] register(String hubId) throws Exception {
        return json(MAPPER.createObjectNode().put("type", "REGISTER").put("hubId", hubId));
    }

    private static byte[] alertMsg(String alertJson) throws Exception {
        ObjectNode msg = MAPPER.createObjectNode();
        msg.put("type", "ALERT");
        msg.set("alert", MAPPER.readTree(alertJson));
        return json(msg);
    }

    private static byte[] ping() throws Exception {
        return json(MAPPER.createObjectNode().put("type", "PING"));
    }

    private static String buildAlert(String alertId, String hubId, String homeownerId,
                                     String eventType, String location, String severity) {
        return String.format(
            "{\"alertId\":\"%s\",\"hubId\":\"%s\",\"homeownerId\":\"%s\"," +
            "\"timestamp\":\"%s\",\"eventType\":\"%s\",\"location\":\"%s\"," +
            "\"severity\":\"%s\",\"status\":\"QUEUED\"}",
            alertId, hubId, homeownerId, Instant.now(), eventType, location, severity
        );
    }

    private static void send(DataOutputStream out, byte[] payload) throws IOException {
        out.writeInt(payload.length);
        out.write(payload);
        out.flush();
    }

    private static JsonNode recv(DataInputStream in) throws IOException {
        int length = in.readInt();
        byte[] body = new byte[length];
        in.readFully(body);
        try {
            return MAPPER.readTree(body);
        } catch (Exception e) {
            return MAPPER.createObjectNode().put("raw", new String(body, StandardCharsets.UTF_8));
        }
    }

    private static byte[] json(ObjectNode node) throws Exception {
        return MAPPER.writeValueAsBytes(node);
    }

    private static void log(String fmt, Object... args) {
        System.out.printf("[%s] %s%n", Instant.now().toString().substring(11, 23), String.format(fmt, args));
    }
}
