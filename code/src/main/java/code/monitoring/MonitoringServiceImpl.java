package code.monitoring;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import code.cluster.ClusterManager;
import code.cluster.InternalNodeClient;
import code.messaging.MessagingService;
import code.model.Alert;
import code.model.OperatorDecision;
import code.model.OperatorState;
import code.model.SystemStatus;
import code.monitoring.MonitoringServiceImpl.OperatorPushPort;
import code.operator.OperatorNotFoundException;
import code.operator.OperatorSessionException;

@Service
public class MonitoringServiceImpl implements MonitoringService {

    private static final Logger log = LoggerFactory.getLogger(MonitoringServiceImpl.class);

    private final MongoAlertRepository repo;
    private final ClusterManager clusterManager;
    private final InternalNodeClient internalNodeClient;
    private final MessagingService messaging;

    @Value("${hsms.operator-ack-timeout-ms:10000}")
    private long operatorAckTimeoutMs;

    @Value("${hsms.queue-timeout-minutes:5}")
    private long queueTimeoutMinutes;

    // ACK timeout futures: operatorId → scheduled task
    private final ConcurrentHashMap<String, ScheduledFuture<?>> ackTimeouts = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4);

    // Injected by OperatorWebSocketHandler after construction (avoids circular Spring dep)
    private volatile OperatorPushPort operatorPushPort;

    @Autowired
    public MonitoringServiceImpl(MongoAlertRepository repo,
                                  ClusterManager clusterManager,
                                  InternalNodeClient internalNodeClient,
                                  MessagingService messaging) {
        this.repo              = repo;
        this.clusterManager    = clusterManager;
        this.internalNodeClient = internalNodeClient;
        this.messaging         = messaging;
    }

    /** Called by OperatorWebSocketHandler to wire the local WebSocket push capability. */
    public void setOperatorPushPort(OperatorPushPort port) {
        this.operatorPushPort = port;
    }

    /**
     * Minimal interface so MonitoringServiceImpl can push alerts to a local WebSocket session
     * without a circular Spring dependency on OperatorWebSocketHandler.
     */
    public interface OperatorPushPort {
        void push(String operatorId, Alert alert);
    }

    @Override
    public SystemStatus armSystem(String homeownerId) throws HomeownerNotFoundException {
        requireHomeowner(homeownerId);
        SystemStatus status = new SystemStatus(homeownerId, SystemStatus.ArmState.ARMED, Instant.now());
        repo.saveSystemStatus(status);
        log.info("System ARMED for homeowner={}", homeownerId);
        return status;
    }

    @Override
    public SystemStatus disarmSystem(String homeownerId) throws HomeownerNotFoundException {
        requireHomeowner(homeownerId);
        SystemStatus status = new SystemStatus(homeownerId, SystemStatus.ArmState.DISARMED, Instant.now());
        repo.saveSystemStatus(status);
        log.info("System DISARMED for homeowner={}", homeownerId);
        return status;
    }

    @Override
    public SystemStatus getSystemStatus(String homeownerId) throws HomeownerNotFoundException {
        requireHomeowner(homeownerId);
        return repo.findSystemStatus(homeownerId)
                .orElseThrow(() -> new HomeownerNotFoundException(homeownerId));
    }

    @Override
    public List<Alert> getAlertHistory(String homeownerId) throws HomeownerNotFoundException {
        requireHomeowner(homeownerId);
        return repo.findAlertsByHomeowner(homeownerId);
    }

    @Override
    public String receiveAlert(Alert alert) throws HubNotRegisteredException {
        // 1. Dedup
        if (repo.findAlertById(alert.getAlertId()).isPresent()) {
            log.debug("Duplicate alert {} — returning existing ACK", alert.getAlertId());
            return alert.getAlertId();
        }

        // 2. Hub registration check
        repo.findRegisteredHub(alert.getHubId())
                .orElseThrow(() -> new HubNotRegisteredException(alert.getHubId()));

        // 3. Arm check — silently drop if disarmed
        Optional<SystemStatus> statusOpt = repo.findSystemStatus(alert.getHomeownerId());
        if (statusOpt.isPresent() &&
                statusOpt.get().getArmState() == SystemStatus.ArmState.DISARMED) {
            log.info("Alert {} dropped — system is DISARMED for homeowner={}",
                    alert.getAlertId(), alert.getHomeownerId());
            return alert.getAlertId();
        }

        // 4. Persist
        alert.setStatus(Alert.Status.QUEUED);
        repo.saveAlert(alert);
        log.info("Alert {} queued for homeowner={}", alert.getAlertId(), alert.getHomeownerId());

        // 5. Leader assigns immediately; followers let leader pick it up via gossip/election
        if (clusterManager.isLeader()) {
            tryAssignNextQueuedAlert();
        }

        return alert.getAlertId();
    }

    @Override
    public synchronized void tryAssignNextQueuedAlert() {
        if (!clusterManager.isLeader()) return;

        List<Alert> queued = repo.findQueuedAlerts();
        if (queued.isEmpty()) return;

        Optional<String> operatorOpt = repo.findAvailableOperator();
        if (operatorOpt.isEmpty()) {
            log.debug("No available operator — {} alert(s) remain QUEUED", queued.size());
            return;
        }

        Alert alert      = queued.get(0);
        String operatorId = operatorOpt.get();

        boolean assigned = repo.atomicAssignOperatorToAlert(alert.getAlertId(), operatorId);
        if (!assigned) {
            log.warn("Atomic assignment failed for alert={} operator={} — retrying next cycle",
                    alert.getAlertId(), operatorId);
            return;
        }

        log.info("Assigned alert={} to operator={}", alert.getAlertId(), operatorId);

        // Refresh alert from DB (now IN_REVIEW with assignedOperatorId)
        Alert assigned_alert = repo.findAlertById(alert.getAlertId()).orElse(alert);

        // Route push: local WebSocket or cross-node HTTP
        String operatorNodeUrl = clusterManager.getOperatorNodeUrl(operatorId);
        if (operatorNodeUrl == null || operatorNodeUrl.equals(clusterManager.getMyNodeUrl())) {
            pushLocalOrQueue(operatorId, assigned_alert);
        } else {
            internalNodeClient.forwardAlertPush(operatorNodeUrl, operatorId, assigned_alert);
        }

        // Schedule ACK timeout
        scheduleAckTimeout(operatorId, assigned_alert.getAlertId());
    }

    private void pushLocalOrQueue(String operatorId, Alert alert) {
        if (operatorPushPort != null) {
            operatorPushPort.push(operatorId, alert);
        } else {
            log.warn("No OperatorPushPort wired — cannot push alert {} to operator {}",
                    alert.getAlertId(), operatorId);
        }
    }

    @Override
    public void pushAlertToOperator(String operatorId, Alert alert)
            throws OperatorNotFoundException, OperatorSessionException {
        // Only the leader schedules ACK timeouts (tryAssignNextQueuedAlert). Remote nodes
        // must not schedule a second timer — it would never be cancelled correctly.
        pushLocalOrQueue(operatorId, alert);
    }

    @Override
    public void notifyOperatorAlertPushDelivered(String operatorId) {
        onAlertAck(operatorId);
    }

    private void scheduleAckTimeout(String operatorId, String alertId) {
        // Cancel any existing timeout for this operator
        cancelAckTimeout(operatorId);

        ScheduledFuture<?> future = scheduler.schedule(() -> {
            log.warn("ACK timeout for operator={} alert={} — marking unavailable", operatorId, alertId);
            try {
                markOperatorUnavailable(operatorId);
            } catch (Exception e) {
                log.error("Error during ACK timeout handling: {}", e.getMessage());
            }
        }, operatorAckTimeoutMs, TimeUnit.MILLISECONDS);

        ackTimeouts.put(operatorId, future);
    }

    /** Called by OperatorWebSocketHandler when ALERT_ACK is received. */
    public void onAlertAck(String operatorId) {
        cancelAckTimeout(operatorId);
        log.debug("ACK received from operator={}", operatorId);
    }

    private void cancelAckTimeout(String operatorId) {
        ScheduledFuture<?> existing = ackTimeouts.remove(operatorId);
        if (existing != null) existing.cancel(false);
    }

    @Override
    public void processOperatorDecision(OperatorDecision decision)
            throws AlertNotFoundException, OperatorNotFoundException, OperatorSessionException {
        // Canonicalize decision handling on leader so queue draining remains consistent
        // regardless of which node received the HTTP/WS request.
        if (!clusterManager.isLeader()) {
            String leaderUrl = clusterManager.getCurrentLeaderUrl();
            // If we are not the leader, route to the known leader. (If leader URL is unknown (single-node / tests / startup race), process locally to avoid breaking the hot path; queue draining still no-ops for followers.
            if (leaderUrl != null && !leaderUrl.isBlank()
                    && !leaderUrl.equals(clusterManager.getMyNodeUrl())) {
                internalNodeClient.forwardOperatorDecision(leaderUrl, decision);
                return;
            }
        }

        Alert alert = repo.findAlertById(decision.getAlertId())
                .orElseThrow(() -> new AlertNotFoundException(decision.getAlertId()));

        // Verify the operator is still the assigned one
        if (!decision.getOperatorId().equals(alert.getAssignedOperatorId())) {
            throw new OperatorSessionException(
                    "Operator " + decision.getOperatorId() + " is not assigned to alert " + alert.getAlertId());
        }

        cancelAckTimeout(decision.getOperatorId());

        // Update alert status
        Alert.Status newStatus = switch (decision.getDecision()) {
            case REAL_THREAT  -> Alert.Status.REAL_THREAT;
            case FALSE_ALARM  -> Alert.Status.FALSE_ALARM;
            case UNCLEAR      -> Alert.Status.UNCLEAR;
        };
        alert.setStatus(newStatus);
        // Final decision completes operator ownership of this alert
        alert.setAssignedOperatorId(null);
        repo.updateAlert(alert);

        // Clear operator
        repo.setOperatorCurrentAlert(decision.getOperatorId(), null);
        // After a completed review, operator is opted out of the queue until they opt in again (reconnect).
        repo.setOperatorUnavailable(decision.getOperatorId());

        log.info("Decision {} recorded for alert={} by operator={}",
                decision.getDecision(), alert.getAlertId(), decision.getOperatorId());

        // Branch on decision
        switch (decision.getDecision()) {
            case REAL_THREAT -> {
                safeMessaging(() -> messaging.dispatchEmergency(alert));
                safeMessaging(() -> messaging.notifyHomeowner(alert.getHomeownerId(), "THREAT", alert));
            }
            case UNCLEAR ->
                safeMessaging(() -> messaging.contactHomeownerForClarification(alert));
            case FALSE_ALARM ->
                log.info("FALSE_ALARM for alert={} — no notification sent", alert.getAlertId());
        }

        // Try to assign the next waiting alert
        if (clusterManager.isLeader()) {
            tryAssignNextQueuedAlert();
        }
    }

    @Override
    public void markOperatorAvailable(String operatorId) throws OperatorNotFoundException {
        repo.setOperatorAvailable(operatorId);
        log.info("Operator {} marked AVAILABLE", operatorId);
        if (clusterManager.isLeader()) {
            tryAssignNextQueuedAlert();
        }
    }

    @Override
    public Map<String, Object> getOperatorQueueStatus(String operatorId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("operatorId", operatorId);
        Optional<OperatorState> opt = repo.findOperatorState(operatorId);
        if (opt.isEmpty()) {
            m.put("optedInToQueue", false);
            m.put("currentReviewAlertId", null);
            return m;
        }
        OperatorState s = opt.get();
        m.put("optedInToQueue", s.isAvailable());
        m.put("currentReviewAlertId", s.getCurrentAlertId());
        return m;
    }

    @Override
    public void markOperatorUnavailable(String operatorId) throws OperatorNotFoundException {
        cancelAckTimeout(operatorId);

        // Requeue any alert currently assigned to this operator
        Optional<String> currentAlert = repo.getOperatorCurrentAlert(operatorId);
        currentAlert.ifPresent(alertId -> {
            repo.requeueAlert(alertId, operatorId);
            log.info("Requeued alert={} from unavailable operator={}", alertId, operatorId);
        });

        repo.setOperatorUnavailable(operatorId);
        log.info("Operator {} marked UNAVAILABLE", operatorId);

        if (clusterManager.isLeader()) {
            tryAssignNextQueuedAlert();
        }
    }

    @Override
    public void reportHubConnectionLost(String hubId) throws HubNotRegisteredException {
        repo.findRegisteredHub(hubId)
                .orElseThrow(() -> new HubNotRegisteredException(hubId));
        repo.setHubDisconnected(hubId);
        log.warn("Hub {} connection LOST", hubId);
        //IMPORTANT NOTE:
        // HUB_DISCONNECTED notification intentionally suppressed from messaging log. 
        //  TCP disconnects fire on every clean simulator exit and clutter the dashboard.
    }

    @Override
    public String reportHubReconnected(String hubId, List<Alert> bufferedAlerts)
            throws HubNotRegisteredException {
        repo.findRegisteredHub(hubId)
                .orElseThrow(() -> new HubNotRegisteredException(hubId));
        repo.setHubConnected(hubId);
        log.info("Hub {} reconnected with {} buffered alerts", hubId, bufferedAlerts.size());

        // Process buffered alerts (dedup handles duplicates)
        for (Alert alert : bufferedAlerts) {
            try {
                receiveAlert(alert);
            } catch (Exception e) {
                log.warn("Error processing buffered alert {}: {}", alert.getAlertId(), e.getMessage());
            }
        }
        return "BATCH_ACK:" + hubId;
    }

    @Scheduled(fixedRate = 60_000)
    // Catch-all: ensures alerts queued at follower nodes get assigned even when no
    // operator-available event fires on the leader after the alert arrives.
    @Scheduled(fixedDelay = 3000)
    public void periodicQueueDrain() {
        if (clusterManager.isLeader()) {
            tryAssignNextQueuedAlert();
        }
    }

    public void escalateOldQueuedAlerts() {
        if (!clusterManager.isLeader()) return;

        Instant cutoff = Instant.now().minus(queueTimeoutMinutes, ChronoUnit.MINUTES);
        List<Alert> queued = repo.findQueuedAlerts();
        for (Alert alert : queued) {
            if (alert.getTimestamp() != null && alert.getTimestamp().isBefore(cutoff)) {
                log.warn("Alert {} has been QUEUED for >{}min — escalating",
                        alert.getAlertId(), queueTimeoutMinutes);
                safeMessaging(() -> messaging.notifyHomeowner(alert.getHomeownerId(), "ESCALATED", alert));
            }
        }
    }

    // Periodic scan: requeue IN_REVIEW alerts whose operator no longer has them as currentAlertId.
    @Scheduled(fixedDelay = 10_000)
    public void periodicOrphanScan() {
        if (!clusterManager.isLeader()) return;
        List<Alert> inReview = repo.findInReviewAlerts();
        for (Alert alert : inReview) {
            String operatorId = alert.getAssignedOperatorId();
            if (operatorId == null) {
                alert.setStatus(Alert.Status.QUEUED);
                try { repo.updateAlert(alert); } catch (Exception ignored) {}
                continue;
            }
            String currentAlertId = repo.getOperatorCurrentAlert(operatorId).orElse(null);
            if (!alert.getAlertId().equals(currentAlertId)) {
                log.info("Orphan scan: requeueing alert={} (operator={} currentAlert={})",
                        alert.getAlertId(), operatorId, currentAlertId);
                repo.requeueAlert(alert.getAlertId(), operatorId);
            }
        }
    }

    // Called by ClusterManager.onBecomeLeader() to reset IN_REVIEW alerts whose operator
    // is no longer connected (operator session map won't include them after re-election).
    public void recoverOrphanedAlerts(Set<String> activeOperatorIds) {
        List<Alert> inReview = repo.findInReviewAlerts();
        for (Alert alert : inReview) {
            String operatorId = alert.getAssignedOperatorId();
            if (operatorId == null || !activeOperatorIds.contains(operatorId)) {
                log.info("Recovering orphaned alert={} (operator={} no longer active)",
                        alert.getAlertId(), operatorId);
                if (operatorId != null) {
                    repo.requeueAlert(alert.getAlertId(), operatorId);
                } else {
                    alert.setStatus(Alert.Status.QUEUED);
                    try { repo.updateAlert(alert); } catch (Exception ignored) {}
                }
            }
        }
    }

    private void requireHomeowner(String homeownerId) throws HomeownerNotFoundException {
        if (!repo.homeownerExists(homeownerId)) {
            throw new HomeownerNotFoundException(homeownerId);
        }
    }

    private void safeMessaging(Runnable action) {
        try {
            action.run();
        } catch (Exception e) {
            log.warn("Messaging failed (will be retried): {}", e.getMessage());
        }
    }
}
