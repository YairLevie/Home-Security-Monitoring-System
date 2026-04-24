package code.messaging;

import code.model.Alert;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * Mock implementation of MessagingService.
 * All calls are logged at INFO and stored in an in-memory list accessible via
 * GET /internal/notifications.
 *
 * When hsms.messaging.simulate-down=true, calls throw RuntimeException and
 * are queued for retry.  The retry queue is drained every 10 s.
 */
@Service
public class MockMessagingService implements MessagingService {

    private static final Logger log = LoggerFactory.getLogger(MockMessagingService.class);

    @Value("${hsms.messaging.simulate-down:false}")
    private boolean simulateDown;

    private final List<String> sentNotifications = Collections.synchronizedList(new ArrayList<>());
    private final LinkedBlockingQueue<Runnable> retryQueue = new LinkedBlockingQueue<>();

    // -------------------------------------------------------------------------

    @Override
    public void dispatchEmergency(Alert alert) {
        send("EMERGENCY dispatch for alert=" + alert.getAlertId()
                + " homeowner=" + alert.getHomeownerId(), () -> dispatchEmergency(alert));
    }

    @Override
    public void notifyHomeowner(String homeownerId, String reason, Alert alert) {
        String alertId = alert != null ? alert.getAlertId() : "n/a";
        send("NOTIFY homeowner=" + homeownerId + " reason=" + reason + " alert=" + alertId,
                () -> notifyHomeowner(homeownerId, reason, alert));
    }

    @Override
    public void contactHomeownerForClarification(Alert alert) {
        send("CLARIFICATION REQUEST homeowner=" + alert.getHomeownerId()
                + " alert=" + alert.getAlertId(), () -> contactHomeownerForClarification(alert));
    }

    // -------------------------------------------------------------------------

    private void send(String message, Runnable retry) {
        if (simulateDown) {
            log.warn("MessagingService is DOWN — queuing: {}", message);
            retryQueue.offer(retry);
            throw new RuntimeException("MessagingService unavailable (simulate-down=true)");
        }
        String entry = Instant.now() + " | " + message;
        log.info("[MESSAGING] {}", entry);
        sentNotifications.add(entry);
    }

    /** Drain the retry queue every 10 s. */
    @Scheduled(fixedDelay = 10_000)
    public void retryFailed() {
        if (simulateDown) return;
        Runnable task;
        while ((task = retryQueue.poll()) != null) {
            try {
                task.run();
            } catch (Exception e) {
                log.warn("Retry still failed: {}", e.getMessage());
            }
        }
    }

    /** Exposed via GET /internal/notifications. */
    public List<String> getSentNotifications() {
        return Collections.unmodifiableList(sentNotifications);
    }

    /** Exposed via DELETE /internal/notifications — clears the in-memory log. */
    public void clearNotifications() {
        sentNotifications.clear();
    }
}
