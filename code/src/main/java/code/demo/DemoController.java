package code.demo;

import code.cluster.ClusterManager;
import code.cluster.ClusterNode;
import code.messaging.MockMessagingService;
import code.model.Alert;
import code.monitoring.HomeownerNotFoundException;
import code.monitoring.MonitoringService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Read-only JSON for the single-page demo dashboard. Describes live cluster + messaging
 * state without requiring the full operator/homeowner UIs.
 */
@RestController
@RequestMapping("/api/v1/demo")
public class DemoController {

    private final RestTemplate http = new RestTemplate();

    @Autowired private ClusterManager clusterManager;
    @Autowired private MonitoringService monitoringService;
    @Autowired private MockMessagingService mockMessaging;

    /** Snapshot of this JVM only (fast; other nodes fetch the same path on peers). */
    @GetMapping("/local")
    public Map<String, Object> localSnapshot() {
        Map<String, Object> map = new LinkedHashMap<>(clusterManager.getLocalClusterDemoSnapshot());
        map.put("snapshotTime", Instant.now().toString());
        appendBusinessTail(map);
        return map;
    }

    /** This node plus HTTP pull of every peer's {@code /local} — one browser poll hits nginx once. */
    @GetMapping("/cluster")
    public Map<String, Object> clusterSnapshot() {
        Map<String, Object> root = new LinkedHashMap<>();
        root.put("aggregatedAt", Instant.now().toString());
        root.put("self", localSnapshot());

        List<Map<String, Object>> peerBlocks = new ArrayList<>();
        for (ClusterNode peer : clusterManager.getPeerNodes()) {
            Map<String, Object> block = new LinkedHashMap<>();
            block.put("nodeId", peer.getNodeId());
            block.put("nodeUrl", peer.getNodeUrl());
            try {
                @SuppressWarnings("unchecked")
                Map<String, Object> snap = http.getForObject(peer.getNodeUrl() + "/api/v1/demo/local", Map.class);
                block.put("reachable", true);
                block.put("snapshot", snap);
            } catch (Exception e) {
                block.put("reachable", false);
                block.put("error", e.getMessage());
            }
            peerBlocks.add(block);
        }
        root.put("peers", peerBlocks);
        return root;
    }

    private void appendBusinessTail(Map<String, Object> map) {
        try {
            List<Alert> alerts = monitoringService.getAlertHistory("homeowner-1");
            map.put("recentAlertCount", alerts.size());
            List<Map<String, String>> sample = new ArrayList<>();
            for (int i = 0; i < Math.min(6, alerts.size()); i++) {
                Alert a = alerts.get(i);
                sample.add(Map.of(
                        "alertId", a.getAlertId(),
                        "status", a.getStatus().name(),
                        "assignedOperatorId", a.getAssignedOperatorId() != null ? a.getAssignedOperatorId() : "—"));
            }
            map.put("recentAlertsSample", sample);
        } catch (HomeownerNotFoundException e) {
            map.put("alertsNote", "homeowner-1 not in DB on this deployment");
        } catch (Exception e) {
            map.put("alertsError", e.getMessage());
        }

        List<String> all = mockMessaging.getSentNotifications();
        int from = Math.max(0, all.size() - 20);
        map.put("messagingNotificationsTail", all.subList(from, all.size()));
    }
}
