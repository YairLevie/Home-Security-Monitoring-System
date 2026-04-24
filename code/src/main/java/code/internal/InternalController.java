package code.internal;

import code.cluster.ClusterManager;
import code.messaging.MockMessagingService;
import code.model.Alert;
import code.model.OperatorDecision;
import code.monitoring.MongoAlertRepository;
import code.monitoring.MonitoringService;
import code.operator.OperatorWebSocketHandler;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Internal node-to-node HTTP endpoints. NOT exposed publicly (protected by docker network only).
 */
@RestController
@RequestMapping("/internal")
public class InternalController {

    @Autowired private ClusterManager clusterManager;
    @Autowired private MonitoringService monitoringService;
    @Autowired private MongoAlertRepository alertRepository;
    @Autowired private OperatorWebSocketHandler operatorWebSocketHandler;
    @Autowired private MockMessagingService messagingService;

    // ---- Leader election ----------------------------------------------------

    @PostMapping("/cluster/new-leader")
    public void newLeader(@RequestBody Map<String, Object> body) {
        String leaderId  = (String) body.get("leaderId");
        String leaderUrl = (String) body.get("leaderUrl");
        long   epoch     = ((Number) body.get("epoch")).longValue();
        clusterManager.onNewLeaderBroadcast(leaderId, leaderUrl, epoch);
    }

    // ---- Operator session sync ----------------------------------------------

    @PostMapping("/session-update")
    public void sessionUpdate(@RequestBody Map<String, String> body) {
        clusterManager.onSessionUpdate(
                body.get("type"),
                body.get("operatorId"),
                body.get("operatorNodeUrl"));
    }

    @GetMapping("/operator-sessions")
    public Map<String, String> operatorSessions() {
        return clusterManager.getAllOperatorSessions();
    }

    // ---- Alert push forwarding ----------------------------------------------

    @PostMapping("/push/{operatorId}")
    public void pushAlert(@PathVariable String operatorId, @RequestBody Alert alert) throws Exception {
        monitoringService.pushAlertToOperator(operatorId, alert);
    }

    /** Leader-only: cancel post-push ACK timeout after WS node confirms delivery. */
    @PostMapping("/operator-ack")
    public void operatorPushAck(@RequestBody Map<String, String> body) {
        String operatorId = body.get("operatorId");
        if (operatorId != null) {
            monitoringService.notifyOperatorAlertPushDelivered(operatorId);
        }
    }

    @PostMapping("/operator-decision")
    public void submitOperatorDecision(@RequestBody OperatorDecision decision) throws Exception {
        monitoringService.processOperatorDecision(decision);
    }

    // ---- Operator availability (called by peer on session events) -----------

    @PostMapping("/operator/{operatorId}/available")
    public void markAvailable(@PathVariable String operatorId) throws Exception {
        monitoringService.markOperatorAvailable(operatorId);
    }

    @PostMapping("/operator/{operatorId}/unavailable")
    public void markUnavailable(@PathVariable String operatorId) throws Exception {
        monitoringService.markOperatorUnavailable(operatorId);
    }

    // ---- Diagnostics --------------------------------------------------------

    @GetMapping("/notifications")
    public List<String> notifications() {
        return messagingService.getSentNotifications();
    }

    @DeleteMapping("/notifications")
    public void clearNotifications() {
        messagingService.clearNotifications();
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of(
                "nodeId",   clusterManager.getMyNodeId(),
                "nodeUrl",  clusterManager.getMyNodeUrl(),
                "isLeader", clusterManager.isLeader(),
                "leader",   String.valueOf(clusterManager.getCurrentLeaderNodeId()));
    }

    /** Aggregated snapshot for the debug dashboard at /dashboard.html.
     *  Always served from the leader so notifications and operator state are consistent. */
    @GetMapping("/dashboard-state")
    public Map<String, Object> dashboardState() {
        // Forward to leader if we are not it — ensures in-memory notifications are consistent
        if (!clusterManager.isLeader()) {
            String leaderUrl = clusterManager.getCurrentLeaderUrl();
            if (leaderUrl != null && !leaderUrl.isBlank()
                    && !leaderUrl.equals(clusterManager.getMyNodeUrl())) {
                try {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> leaderData = new RestTemplate()
                            .getForObject(leaderUrl + "/internal/dashboard-state", Map.class);
                    if (leaderData != null) return leaderData;
                } catch (Exception e) {
                    // Leader unreachable — fall through and serve local data
                }
            }
        }

        Map<String, Object> out = new LinkedHashMap<>();

        // Cluster / election / gossip state from this node's perspective
        out.put("cluster", clusterManager.getLocalClusterDemoSnapshot());

        // Alert counts by status
        Map<String, Long> alertCounts = new LinkedHashMap<>();
        alertCounts.put("QUEUED",      (long) alertRepository.findQueuedAlerts().size());
        alertCounts.put("IN_REVIEW",   (long) alertRepository.findInReviewAlerts().size());
        out.put("alertCounts", alertCounts);

        // Both operator states
        out.put("operatorStates", List.of(
                monitoringService.getOperatorQueueStatus("operator-1"),
                monitoringService.getOperatorQueueStatus("operator-2")));

        // Homeowner widgets: system status + recent alert history (last 15) for each homeowner
        List<Map<String, Object>> homeowners = new java.util.ArrayList<>();
        for (String hwId : List.of("homeowner-1", "homeowner-2")) {
            Map<String, Object> hw = new LinkedHashMap<>();
            hw.put("homeownerId", hwId);
            try {
                hw.put("systemStatus", monitoringService.getSystemStatus(hwId));
                List<code.model.Alert> history = monitoringService.getAlertHistory(hwId);
                // history is sorted newest-first; take the first 15
                hw.put("recentAlerts",
                        history.size() <= 15 ? history : history.subList(0, 15));
            } catch (Exception e) {
                hw.put("error", e.getMessage());
            }
            homeowners.add(hw);
        }
        out.put("homeowners", homeowners);

        // Last 20 messaging notifications
        List<String> notes = messagingService.getSentNotifications();
        out.put("recentNotifications",
                notes.size() <= 20 ? notes : notes.subList(notes.size() - 20, notes.size()));

        return out;
    }
}
