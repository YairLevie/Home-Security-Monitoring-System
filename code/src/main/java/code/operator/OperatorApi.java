package code.operator;

import code.model.Alert;
import code.model.OperatorDecision;

/**
 * Public API exposed by the Operator-Facing API component to the Operator Web Application.
 *
 * (All operations require the caller to be authenticated as a verified Security Operator.
 * Authentication is not modelled here.)
 *
 * Alert delivery uses a push model over a persistent WebSocket connection. The Monitoring
 * Service maintains a map of which node holds each operator's WebSocket connection and
 * pushes alerts directly to the operator when they are assigned. The Operator Web Application
 * must send an application-level ACK back over the WebSocket to confirm receipt; if no ACK
 * is received within the timeout window, the alert is treated as undelivered and reassigned.
 *
 * Availability signalling and decision submission are also sent over the WebSocket connection.
 *
 * Heartbeat/liveness: The Operator Web Application sends periodic ping frames over the
 * WebSocket. If the Monitoring Service misses N consecutive pings, the operator is declared
 * disconnected, their in-progress alert is reset to QUEUED, and the operator's session is
 * invalidated. The operator must reconnect and re-register to resume receiving alerts.
 *
 * Base URL: {@code /api/v1}
 * WebSocket endpoint: {@code ws://host/api/v1/operator/{operatorId}/ws}
 */
public interface OperatorApi {

    /**
     * Called by the Operator Web Application immediately after the WebSocket connection is
     * established. Registers the operator as available and ready to receive alerts.
     *
     * The Monitoring Service propagates this availability state cluster-wide so that any node
     * can factor this operator into routing decisions. No alerts will be pushed to the operator
     * until this method is called.
     *
     * Transport: WebSocket message over the operator's established connection.
     * Message type: {@code REGISTER_AVAILABLE}
     *
     * @param operatorId unique identifier of the operator
     * @throws OperatorNotFoundException if no operator exists with the given ID
     */
    void registerAvailable(String operatorId) throws OperatorNotFoundException;

    /**
     * Marks the operator as unavailable, removing them from the alert routing pool.
     *
     * If the operator currently has an alert in IN_REVIEW, that alert is reset to QUEUED
     * and reassigned to the next available operator by the Monitoring Service.
     *
     * Transport: WebSocket message over the operator's established connection.
     * Message type: {@code REGISTER_UNAVAILABLE}
     *
     * @param operatorId unique identifier of the operator
     * @throws OperatorNotFoundException if no operator exists with the given ID
     */
    void registerUnavailable(String operatorId) throws OperatorNotFoundException;

    /**
     * Sends an application-level acknowledgement to the Monitoring Service confirming that
     * an alert pushed over the WebSocket was received and displayed to the operator.
     *
     * The Monitoring Service does not consider an alert delivered until this ACK is received.
     * If no ACK arrives within the configured timeout window, the alert is treated as
     * undelivered and reassigned to the next available operator.
     *
     * Transport: WebSocket message over the operator's established connection.
     * Message type: {@code ALERT_ACK}
     *
     * @param operatorId unique identifier of the operator sending the ACK
     * @param alertId    unique identifier of the alert being acknowledged
     * @throws OperatorNotFoundException if no operator exists with the given ID
     * @throws AlertNotFoundException    if no alert exists with the given ID
     * @throws OperatorSessionException  if the operator's session is no longer valid
     *                                   (e.g. the alert was already reassigned before the ACK arrived)
     */
    void acknowledgeAlert(String operatorId, String alertId)
            throws OperatorNotFoundException, AlertNotFoundException, OperatorSessionException;

    /**
     * Submits the operator's decision on a previously received and acknowledged alert.
     *
     * The operator must still be the assigned operator for the alert at the time of submission.
     * If the operator's session was invalidated during review (connection dropped and alert
     * was reassigned), this call is rejected with {@link OperatorSessionException}.
     *
     * The Monitoring Service acts on the decision immediately:
     * <ul>
     *   <li>REAL_THREAT: dispatches emergency services and notifies the homeowner via the
     *       Messaging System</li>
     *   <li>FALSE_ALARM: logs the alert for homeowner review; no further action taken</li>
     *   <li>UNCLEAR: contacts the homeowner via the Messaging System with full situation
     *       details so they can decide next steps</li>
     * </ul>
     *
     * Transport: WebSocket message over the operator's established connection.
     * Message type: {@code SUBMIT_DECISION}
     *
     * Fallback HTTP endpoint (for submission if WebSocket is unavailable):
     * {@code POST /api/v1/operator/{operatorId}/decision}
     * Request body: OperatorDecision as JSON.
     * Response: {@code 200 OK} on success.
     *
     * @param decision the OperatorDecision to submit, including alert ID, operator ID, and outcome
     * @throws OperatorNotFoundException if no operator exists with the given ID (HTTP 404 Not Found)
     * @throws AlertNotFoundException    if the alert referenced in the decision does not exist
     *                                   (HTTP 404 Not Found)
     * @throws OperatorSessionException  if the operator's session is no longer valid; this occurs
     *                                   when the operator's connection dropped mid-review, the alert
     *                                   was reassigned, and the original operator later attempts to
     *                                   submit a decision (HTTP 401 Unauthorized)
     */
    void submitDecision(OperatorDecision decision)
            throws OperatorNotFoundException, AlertNotFoundException, OperatorSessionException;
}