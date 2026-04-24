package code.operator;

import code.cluster.ClusterManager;
import code.cluster.InternalNodeClient;
import code.model.Alert;
import code.model.OperatorDecision;
import code.monitoring.MonitoringService;
import code.monitoring.MonitoringServiceImpl;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.*;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manages operator WebSocket connections.
 *
 * Inbound message types (Operator → Server):
 *   ALERT_ACK            — optional; cancels leader ACK timeout (same as server-side notify after push)
 *   SUBMIT_DECISION      — operator submits a decision for the current alert
 *
 * Outbound:
 *   ALERT_PUSH {alert}   — server pushes an alert to the operator
 *
 * ACK timeouts are scheduled only on the cluster leader; this node forwards delivery
 * notifications to the leader when the WebSocket lives here but this JVM is not the leader.
 */
@Component
public class OperatorWebSocketHandler extends TextWebSocketHandler
        implements MonitoringServiceImpl.OperatorPushPort {

    private static final Logger log = LoggerFactory.getLogger(OperatorWebSocketHandler.class);
    private static final ObjectMapper MAPPER = new ObjectMapper().findAndRegisterModules();

    @Autowired private MonitoringService monitoringService;
    @Autowired private MonitoringServiceImpl monitoringServiceImpl;
    @Autowired private ClusterManager clusterManager;
    @Autowired private InternalNodeClient internalNodeClient;

    private final ConcurrentHashMap<String, WebSocketSession> sessions    = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicInteger>    missedPings = new ConcurrentHashMap<>();

    @PostConstruct
    public void init() {
        monitoringServiceImpl.setOperatorPushPort(this);
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        String operatorId = extractOperatorId(session);
        if (operatorId == null) {
            log.warn("WebSocket connection without operatorId — closing");
            closeQuietly(session);
            return;
        }

        sessions.put(operatorId, session);
        missedPings.put(operatorId, new AtomicInteger(0));

        String myUrl = clusterManager.getMyNodeUrl();
        clusterManager.addOperatorSession(operatorId, myUrl);

        for (var peer : clusterManager.getLivePeers()) {
            internalNodeClient.broadcastSessionAdd(peer.getNodeUrl(), operatorId, myUrl);
        }

        log.info("Operator {} connected (node={})", operatorId, myUrl);

        // Defer markOperatorAvailable until after afterConnectionEstablished returns (Tomcat WS state).
        CompletableFuture.runAsync(() -> {
            try {
                monitoringService.markOperatorAvailable(operatorId);
                log.info("Operator {} marked available", operatorId);
            } catch (Exception e) {
                log.warn("markOperatorAvailable failed for {}: {}", operatorId, e.getMessage());
            }
        });
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String operatorId = extractOperatorId(session);
        if (operatorId == null) return;

        sessions.remove(operatorId);
        missedPings.remove(operatorId);

        clusterManager.removeOperatorSession(operatorId);
        for (var peer : clusterManager.getLivePeers()) {
            internalNodeClient.broadcastSessionRemove(peer.getNodeUrl(), operatorId);
        }

        try {
            monitoringService.markOperatorUnavailable(operatorId);
        } catch (Exception e) {
            log.warn("markOperatorUnavailable failed for {}: {}", operatorId, e.getMessage());
        }

        log.info("Operator {} disconnected ({})", operatorId, status);
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        log.warn("Transport error for session {}: {}", session.getId(), exception.getMessage());
        closeQuietly(session);
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        String operatorId = extractOperatorId(session);
        if (operatorId == null) return;

        JsonNode payload = MAPPER.readTree(message.getPayload());
        String type = payload.path("type").asText();

        switch (type) {
            case "ALERT_ACK" -> notifyLeaderPushDelivered(operatorId);
            case "SUBMIT_DECISION" -> {
                OperatorDecision decision = MAPPER.treeToValue(payload.get("decision"), OperatorDecision.class);
                monitoringService.processOperatorDecision(decision);
                log.info("Decision submitted by operator {}: {}", operatorId, decision.getDecision());
            }
            default -> log.warn("Unknown message type '{}' from operator {}", type, operatorId);
        }
    }

    @Override
    public void handlePongMessage(WebSocketSession session, PongMessage message) {
        String operatorId = extractOperatorId(session);
        if (operatorId != null) {
            AtomicInteger counter = missedPings.get(operatorId);
            if (counter != null) counter.set(0);
        }
    }

    @Override
    public void push(String operatorId, Alert alert) {
        WebSocketSession session = sessions.get(operatorId);
        if (session == null || !session.isOpen()) {
            log.warn("Cannot push to operator {} — no active session", operatorId);
            return;
        }
        try {
            ObjectNode msg = MAPPER.createObjectNode();
            msg.put("type", "ALERT_PUSH");
            msg.set("alert", MAPPER.valueToTree(alert));
            session.sendMessage(new TextMessage(MAPPER.writeValueAsString(msg)));
            log.info("Pushed alert {} to operator {}", alert.getAlertId(), operatorId);
            notifyLeaderPushDelivered(operatorId);
        } catch (IOException e) {
            log.warn("Failed to push alert to operator {}: {}", operatorId, e.getMessage());
        }
    }

    /**
     * Leader owns the ACK timeout map; cancel it on the leader after a successful local push
     * or when the browser sends ALERT_ACK here.
     */
    private void notifyLeaderPushDelivered(String operatorId) {
        if (clusterManager.isLeader()) {
            monitoringService.notifyOperatorAlertPushDelivered(operatorId);
            return;
        }
        String leaderUrl = clusterManager.getCurrentLeaderUrl();
        if (leaderUrl != null && !leaderUrl.isBlank()
                && !leaderUrl.equals(clusterManager.getMyNodeUrl())) {
            internalNodeClient.forwardOperatorPushAck(leaderUrl, operatorId);
        } else {
            monitoringService.notifyOperatorAlertPushDelivered(operatorId);
        }
    }

    private static String extractOperatorId(WebSocketSession session) {
        Map<String, Object> attrs = session.getAttributes();
        Object id = attrs.get("operatorId");
        return id != null ? id.toString() : null;
    }

    private static void closeQuietly(WebSocketSession session) {
        try { session.close(); } catch (Exception ignored) {}
    }
}
