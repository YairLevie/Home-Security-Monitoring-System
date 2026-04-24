package code.operator;

import code.model.OperatorDecision;
import code.monitoring.MonitoringService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/** HTTP fallback for operator decisions (when WebSocket is unavailable). */
@RestController
@RequestMapping("/api/v1")
public class OperatorController {

    @Autowired
    private MonitoringService monitoringService;

    @GetMapping("/operator/{operatorId}/queue-status")
    public Map<String, Object> queueStatus(@PathVariable String operatorId) {
        return monitoringService.getOperatorQueueStatus(operatorId);
    }

    @PostMapping("/operator/{operatorId}/decision")
    public Map<String, Object> submitDecision(@PathVariable String operatorId,
                               @RequestBody OperatorDecision decision) throws Exception {
        if (!operatorId.equals(decision.getOperatorId())) {
            throw new IllegalArgumentException("operatorId in path must match body");
        }
        monitoringService.processOperatorDecision(decision);
        return Map.of(
                "ok", true,
                "alertId", decision.getAlertId(),
                "decision", decision.getDecision().name()
        );
    }
}
