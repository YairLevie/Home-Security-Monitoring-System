package code.cluster;

import code.hub.MonitoringServiceUnreachableException;
import code.model.Alert;
import code.model.OperatorDecision;
import code.monitoring.AlertNotFoundException;
import code.operator.OperatorSessionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

import java.util.Collections;
import java.util.Map;

/**
 * HTTP client for node-to-node internal calls.
 * All endpoints are on /internal/** and are NOT exposed publicly.
 */
@Component
public class InternalNodeClient {

    private static final Logger log = LoggerFactory.getLogger(InternalNodeClient.class);

    private final RestTemplate rest = new RestTemplate();

    // ---- Leader election ----------------------------------------------------

    /** Tell peer that nodeId/nodeUrl is the new leader for the given epoch. */
    public void broadcastNewLeader(String peerUrl, String leaderId, String leaderUrl, long epoch) {
        try {
            Map<String, Object> body = Map.of(
                    "leaderId",   leaderId,
                    "leaderUrl",  leaderUrl,
                    "epoch",      epoch);
            rest.postForObject(peerUrl + "/internal/cluster/new-leader", body, Void.class);
        } catch (Exception e) {
            log.warn("broadcastNewLeader to {} failed: {}", peerUrl, e.getMessage());
        }
    }

    // ---- Operator session updates -------------------------------------------

    public void broadcastSessionAdd(String peerUrl, String operatorId, String operatorNodeUrl) {
        try {
            Map<String, String> body = Map.of(
                    "type",            "add",
                    "operatorId",      operatorId,
                    "operatorNodeUrl", operatorNodeUrl);
            rest.postForObject(peerUrl + "/internal/session-update", body, Void.class);
        } catch (Exception e) {
            log.warn("broadcastSessionAdd to {} failed: {}", peerUrl, e.getMessage());
        }
    }

    public void broadcastSessionRemove(String peerUrl, String operatorId) {
        try {
            Map<String, String> body = Map.of(
                    "type",       "remove",
                    "operatorId", operatorId);
            rest.postForObject(peerUrl + "/internal/session-update", body, Void.class);
        } catch (Exception e) {
            log.warn("broadcastSessionRemove to {} failed: {}", peerUrl, e.getMessage());
        }
    }

    // ---- Alert push forwarding ----------------------------------------------

    /** Tell the leader that the operator's WebSocket node finished delivering the pushed alert. */
    public void forwardOperatorPushAck(String leaderUrl, String operatorId) {
        try {
            rest.postForObject(leaderUrl + "/internal/operator-ack",
                    Map.of("operatorId", operatorId), Void.class);
        } catch (Exception e) {
            log.warn("forwardOperatorPushAck to {} failed: {}", leaderUrl, e.getMessage());
        }
    }

    /** Ask peerUrl to push alert to the operator whose WebSocket lives there. */
    public void forwardAlertPush(String peerUrl, String operatorId, Alert alert) {
        try {
            rest.postForObject(peerUrl + "/internal/push/" + operatorId, alert, Void.class);
        } catch (Exception e) {
            log.warn("forwardAlertPush to {} for operator {} failed: {}", peerUrl, operatorId, e.getMessage());
        }
    }

    /** Forward an operator decision to the current leader for canonical processing. */
    public void forwardOperatorDecision(String leaderUrl, OperatorDecision decision) {
        try {
            rest.postForObject(leaderUrl + "/internal/operator-decision", decision, Void.class);
        } catch (HttpStatusCodeException e) {
            int sc = e.getStatusCode().value();
            String body = e.getResponseBodyAsString();
            log.warn("Leader {} returned HTTP {} for operator decision: {}", leaderUrl, sc, body);
            if (sc == 401) {
                throw new OperatorSessionException(parseApiError(body));
            }
            if (sc == 404) {
                throw new AlertNotFoundException(decision.getAlertId());
            }
            throw new MonitoringServiceUnreachableException(
                    "Leader returned HTTP " + sc + ": " + shortMsg(body), e);
        } catch (RestClientException e) {
            log.warn("forwardOperatorDecision to {} failed: {}", leaderUrl, e.getMessage());
            throw new MonitoringServiceUnreachableException(
                    "Cannot reach leader at " + leaderUrl + ": " + e.getMessage(), e);
        }
    }

    private static String shortMsg(String body) {
        if (body == null || body.isBlank()) {
            return "Rejected by leader";
        }
        return body.length() > 400 ? body.substring(0, 400) + "…" : body;
    }

    /** Pulls {@code "error":"..."} from a small JSON body if present. */
    private static String parseApiError(String body) {
        if (body == null || body.isBlank()) {
            return "Session rejected by leader";
        }
        int key = body.indexOf("\"error\"");
        if (key < 0) {
            return shortMsg(body);
        }
        int colon = body.indexOf(':', key);
        if (colon < 0) return shortMsg(body);
        int start = body.indexOf('"', colon + 1);
        if (start < 0) return shortMsg(body);
        int end = body.indexOf('"', start + 1);
        if (end <= start) return shortMsg(body);
        return body.substring(start + 1, end);
    }

    // ---- Session map rebuild (new leader calls this on each peer) -----------

    /**
     * Returns the operator session map from peer: operatorId → nodeUrl.
     * Peer returns GET /internal/operator-sessions as Map<String,String>.
     */
    @SuppressWarnings("unchecked")
    public Map<String, String> fetchOperatorSessions(String peerUrl) {
        try {
            Map<?, ?> raw = rest.getForObject(peerUrl + "/internal/operator-sessions", Map.class);
            if (raw == null) return Collections.emptyMap();
            Map<String, String> result = new java.util.HashMap<>();
            raw.forEach((k, v) -> result.put(String.valueOf(k), String.valueOf(v)));
            return result;
        } catch (Exception e) {
            log.warn("fetchOperatorSessions from {} failed: {}", peerUrl, e.getMessage());
            return Collections.emptyMap();
        }
    }
}
