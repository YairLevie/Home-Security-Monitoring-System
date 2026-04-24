package code.simulator;

import code.model.OperatorDecision;
import code.model.OperatorDecision.Decision;
import code.monitoring.MonitoringService;
import code.operator.OperatorNotFoundException;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Simulates operators by registering them as available on startup and automatically
 * submitting weighted-random decisions for any alert assigned to them.
 * One instance per operator ID; Spring creates one bean per entry in hsms.sim.operator-ids.
 */
@Component
@ConditionalOnProperty(name = "hsms.sim.enabled", havingValue = "true", matchIfMissing = false)
public class OperatorSimulator {

    private static final Logger log = LoggerFactory.getLogger(OperatorSimulator.class);

    // Weighted: FALSE_ALARM(60%), REAL_THREAT(20%), UNCLEAR(20%)
    private static final Decision[] WEIGHTED_DECISIONS = {
        Decision.FALSE_ALARM, Decision.FALSE_ALARM, Decision.FALSE_ALARM,
        Decision.REAL_THREAT,
        Decision.UNCLEAR
    };

    private final MonitoringService monitoringService;
    private final List<String> operatorIds;
    private final Random rng = new Random();

    public OperatorSimulator(MonitoringService monitoringService,
                             @Value("${hsms.sim.operator-ids:operator-1,operator-2}") String operatorIdsCsv) {
        this.monitoringService = monitoringService;
        this.operatorIds = List.of(operatorIdsCsv.split(","));
    }

    @PostConstruct
    public void init() {
        for (String operatorId : operatorIds) {
            try {
                monitoringService.markOperatorAvailable(operatorId.trim());
                log.info("[SIM-Operator] {} registered as AVAILABLE", operatorId);
            } catch (OperatorNotFoundException e) {
                log.warn("[SIM-Operator] {} not found in DB at startup — will retry on first tick", operatorId);
            }
        }
    }

    @Scheduled(fixedDelayString = "${hsms.sim.operator-poll-interval-ms:5000}",
               initialDelayString = "10000")
    public void tick() {
        for (String operatorId : operatorIds) {
            tickForOperator(operatorId.trim());
        }
    }

    private void tickForOperator(String operatorId) {
        String currentAlertId = null;
        try {
            Map<String, Object> status = monitoringService.getOperatorQueueStatus(operatorId);
            currentAlertId = (String) status.get("currentReviewAlertId");

            if (currentAlertId != null) {
                Decision decision = WEIGHTED_DECISIONS[rng.nextInt(WEIGHTED_DECISIONS.length)];
                OperatorDecision od = new OperatorDecision(
                        currentAlertId, operatorId, decision, Instant.now(), "auto-simulated");
                monitoringService.processOperatorDecision(od);
                log.info("[SIM-Operator] {} submitted {} for alert={}", operatorId, decision, currentAlertId);
                // processOperatorDecision already marks the operator unavailable; re-register
                // here so the next queued alert is picked up immediately.
                monitoringService.markOperatorAvailable(operatorId);
            } else {
                // No alert assigned — poke the leader to drain the queue in case alerts
                // arrived at follower nodes between ticks. Only safe to call when we know
                // currentAlertId is null so we don't race with a concurrent assignment.
                monitoringService.markOperatorAvailable(operatorId);
                log.debug("[SIM-Operator] {} idle — re-registered as AVAILABLE", operatorId);
            }
        } catch (OperatorNotFoundException e) {
            log.warn("[SIM-Operator] {} not found — skipping", operatorId);
        } catch (Exception e) {
            // Decision already processed by another node's simulator, or alert was requeued.
            log.debug("[SIM-Operator] {} tick race on alert={}: {}", operatorId, currentAlertId, e.getMessage());
        }
    }
}
