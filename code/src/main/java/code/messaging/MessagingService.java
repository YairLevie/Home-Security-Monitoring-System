package code.messaging;

import code.model.Alert;

/**
 * Abstracts outbound notifications to homeowners and emergency services.
 * The only implementation in this project is MockMessagingService (logs + retry buffer).
 */
public interface MessagingService {

    /** Dispatch emergency services for a confirmed real threat. */
    void dispatchEmergency(Alert alert);

    /** Notify the homeowner with a reason string (e.g. "THREAT", "ESCALATED", "HUB_DISCONNECTED"). */
    void notifyHomeowner(String homeownerId, String reason, Alert alert);

    /** Contact the homeowner for clarification (UNCLEAR decision path). */
    void contactHomeownerForClarification(Alert alert);
}
