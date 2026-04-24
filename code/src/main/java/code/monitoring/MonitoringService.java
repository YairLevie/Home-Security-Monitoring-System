package code.monitoring;

import code.model.Alert;
import code.model.OperatorDecision;
import code.model.SystemStatus;
import code.operator.OperatorNotFoundException;
import code.operator.OperatorSessionException;

import java.util.List;
import java.util.Map;

/**
 * Internal API of the Monitoring Service, the central component of the system.
 *
 * This interface defines the operations that the Monitoring Service exposes to the
 * Homeowner-Facing API, the Operator-Facing API, and the Home Hub API. It is responsible for:
 * <ul>
 *   <li>Maintaining the armed/disarmed state per homeowner</li>
 *   <li>Receiving and queuing alerts from Home Hubs</li>
 *   <li>Routing and pushing alerts to available Security Operators via WebSocket</li>
 *   <li>Acting on operator decisions (notify homeowner, contact emergency services)</li>
 *   <li>Tracking operator availability and reassigning alerts on connection loss</li>
 *   <li>Tracking Home Hub connectivity during outages</li>
 * </ul>
 *
 * Alert routing uses a push model. When an alert is assigned to an operator, the leader
 * node pushes it over the operator's persistent WebSocket connection. The leader maintains
 * a map of which node holds each operator's connection. Assignment is leader-coordinated
 * to prevent race conditions: only the leader decides which operator receives each alert,
 * ensuring no operator is double-assigned.
 *
 * At-least-once delivery: an alert is not considered delivered to an operator until the
 * Operator Web Application sends an application-level ACK back over the WebSocket. If no ACK
 * is received within the timeout window, the alert is treated as undelivered and reassigned.
 *
 * (Does not model authentication or transport concerns.)
 *
 * Base URL: {@code /internal/v1} — reachable only by the Homeowner-Facing API,
 * Operator-Facing API, and Home Hub API; it is NOT exposed publicly.
 */
public interface MonitoringService {

    // -------------------------------------------------------------------------
    // System State: called by Homeowner-Facing API
    // -------------------------------------------------------------------------

    /**
     * Sets the monitoring system for the given homeowner to ARMED state.
     * While armed, alerts from the homeowner's Home Hub are processed normally.
     *
     * The new state is persisted and replicated across all database nodes before confirmation
     * is returned. All Monitoring Service nodes are notified of the state change immediately
     * to ensure no node holds a stale DISARMED state.
     *
     * HTTP: {@code POST /internal/v1/system/{homeownerId}/arm}
     * Response: {@code 200 OK} with updated SystemStatus as JSON body.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return updated SystemStatus confirming the ARMED state
     * @throws HomeownerNotFoundException if no homeowner exists with the given ID (HTTP 404)
     */
    SystemStatus armSystem(String homeownerId) throws HomeownerNotFoundException;

    /**
     * Sets the monitoring system for the given homeowner to DISARMED state.
     * While disarmed, alerts from the homeowner's Home Hub are silently ignored.
     *
     * The new state is persisted and replicated across all database nodes before confirmation
     * is returned. All Monitoring Service nodes are notified of the state change immediately.
     *
     * HTTP: {@code POST /internal/v1/system/{homeownerId}/disarm}
     * Response: {@code 200 OK} with updated SystemStatus as JSON body.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return updated SystemStatus confirming the DISARMED state
     * @throws HomeownerNotFoundException if no homeowner exists with the given ID (HTTP 404)
     */
    SystemStatus disarmSystem(String homeownerId) throws HomeownerNotFoundException;

    /**
     * Returns the current armed/disarmed status for the given homeowner.
     *
     * Reads from the primary database replica to guarantee freshness. A stale read here
     * could return DISARMED immediately after the homeowner armed the system.
     *
     * HTTP: {@code GET /internal/v1/system/{homeownerId}/status}
     * Response: {@code 200 OK} with SystemStatus as JSON body.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return current SystemStatus snapshot
     * @throws HomeownerNotFoundException if no homeowner exists with the given ID (HTTP 404)
     */
    SystemStatus getSystemStatus(String homeownerId) throws HomeownerNotFoundException;

    /**
     * Returns the full alert history for the given homeowner, most recent first.
     *
     * History reads are not time-sensitive and may be served from any replica to reduce
     * load on the primary.
     *
     * HTTP: {@code GET /internal/v1/system/{homeownerId}/alerts}
     * Response: {@code 200 OK} with a JSON array of Alert objects.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return list of all Alert objects for this homeowner; empty list if none exist
     * @throws HomeownerNotFoundException if no homeowner exists with the given ID (HTTP 404)
     */
    List<Alert> getAlertHistory(String homeownerId) throws HomeownerNotFoundException;


    // -------------------------------------------------------------------------
    // Alert Intake: called by Home Hub over TCP
    // -------------------------------------------------------------------------

    /**
     * Receives an alert from a Home Hub and queues it for operator review.
     *
     * Before the ACK is sent, the alert is replicated to other Monitoring Service nodes so
     * that a crash of the receiving node immediately after ACKing does not lose the alert.
     * The alert is persisted to the Alert Database with status QUEUED.
     *
     * If the homeowner's system is DISARMED, the alert is logged and silently dropped.
     * If all operators are busy, the alert remains QUEUED. If the queue timeout elapses
     * before an operator becomes available, the homeowner is notified directly via the
     * Messaging System.
     *
     * Deduplication: the Monitoring Service checks the incoming alert ID against
     * already-persisted alerts before processing, to handle the case where the Home Hub
     * retransmits after not receiving an ACK.
     *
     * Transport: TCP (not HTTP). Alerts are JSON-serialized and sent over a persistent TCP
     * stream. The ACK is returned as plain text on the same connection.
     *
     * @param alert the Alert received from the Home Hub
     * @return acknowledgement token (e.g. the alert ID) confirming receipt
     * @throws HubNotRegisteredException if the hub ID in the alert is not registered
     */
    String receiveAlert(Alert alert) throws HubNotRegisteredException;


    // -------------------------------------------------------------------------
    // Alert Routing: called internally by the leader node
    // -------------------------------------------------------------------------

    /**
     * Pushes an alert to the assigned operator over their persistent WebSocket connection.
     *
     * This method is called by the leader node after it has atomically selected an operator
     * and persisted the assignment (status set to IN_REVIEW) to the database. The leader
     * maintains a map of which Monitoring Service node holds each operator's WebSocket
     * connection and forwards the push to the correct node if necessary.
     *
     * At-least-once delivery: the alert is not considered delivered until the Operator Web
     * Application sends an application-level ACK back over the WebSocket. If no ACK is
     * received within the timeout window, the alert is treated as undelivered and reassigned
     * to the next available operator.
     *
     * If the WebSocket connection has dropped since the operator registered, this is detected
     * via the missing ACK and triggers the same reassignment path.
     *
     * Transport: internal call between Monitoring Service nodes; delivery itself is via
     * WebSocket to the Operator Web Application.
     *
     * @param operatorId unique identifier of the operator to push the alert to
     * @param alert      the Alert to push
     * @throws OperatorNotFoundException if no operator exists with the given ID
     * @throws OperatorSessionException  if the operator's WebSocket session is no longer active
     */
    void pushAlertToOperator(String operatorId, Alert alert)
            throws OperatorNotFoundException, OperatorSessionException;

    /**
     * Cancels the leader-scheduled post-push ACK timeout after the WebSocket node has
     * successfully written the alert to the browser, or forwarded an application-level ACK.
     * Must be invoked on the leader (see internal {@code /internal/operator-ack} forwarding).
     */
    void notifyOperatorAlertPushDelivered(String operatorId);

    /**
     * Records and acts on an operator's decision for a reviewed alert.
     *
     * The decision is persisted and replicated before confirmation is returned and before
     * the resolution path is triggered. The submitting operator must still be the assigned
     * operator for this alert; if their session was invalidated during review, this call is
     * rejected with {@link OperatorSessionException}.
     *
     * Outcomes:
     * <ul>
     *   <li>REAL_THREAT: dispatches emergency services and notifies homeowner via Messaging
     *       System; incident is logged for insurance and legal purposes</li>
     *   <li>FALSE_ALARM: logs the decision for homeowner review; no further action</li>
     *   <li>UNCLEAR: notifies homeowner via Messaging System with full situation details
     *       so they can decide next steps</li>
     * </ul>
     *
     * For REAL_THREAT and UNCLEAR paths, if the Messaging System is unreachable, the
     * notification is buffered locally and retried when the system comes back online.
     *
     * HTTP: {@code POST /internal/v1/operator/{operatorId}/decision}
     * Request body: OperatorDecision as JSON.
     * Response: {@code 200 OK} on success.
     *
     * @param decision the operator's OperatorDecision
     * @throws AlertNotFoundException    if the referenced alert does not exist (HTTP 404)
     * @throws OperatorNotFoundException if the referenced operator does not exist (HTTP 404)
     * @throws OperatorSessionException  if the operator is no longer the assigned operator
     *                                   for this alert (HTTP 401)
     */
    void processOperatorDecision(OperatorDecision decision)
            throws AlertNotFoundException, OperatorNotFoundException, OperatorSessionException;


    // -------------------------------------------------------------------------
    // Operator Availability: called by Operator-Facing API
    // -------------------------------------------------------------------------

    /**
     * Registers the operator as available to receive alerts.
     *
     * Availability state is propagated cluster-wide immediately so that any Monitoring
     * Service node can factor this operator into routing decisions.
     *
     * HTTP: {@code POST /internal/v1/operator/{operatorId}/available}
     * Response: {@code 200 OK} on success.
     *
     * @param operatorId unique identifier of the operator
     * @throws OperatorNotFoundException if no operator exists with the given ID (HTTP 404)
     */
    void markOperatorAvailable(String operatorId) throws OperatorNotFoundException;

    /**
     * Marks the operator as unavailable.
     *
     * If the operator is currently reviewing an alert, that alert is reset to QUEUED and
     * reassigned to the next available operator. The reset is atomic and replicated; if the
     * node crashes mid-reset, a recovery process detects alerts stuck in IN_REVIEW with no
     * active confirmed WebSocket delivery and requeues them automatically.
     *
     * Availability state is propagated cluster-wide immediately.
     *
     * HTTP: {@code POST /internal/v1/operator/{operatorId}/unavailable}
     * Response: {@code 200 OK} on success.
     *
     * @param operatorId unique identifier of the operator
     * @throws OperatorNotFoundException if no operator exists with the given ID (HTTP 404)
     */
    void markOperatorUnavailable(String operatorId) throws OperatorNotFoundException;

    /**
     * Read-only snapshot of this operator's persisted queue state for the dashboard
     * (whether they are opted in for assignment and which alert they hold, if any).
     */
    Map<String, Object> getOperatorQueueStatus(String operatorId);


    // -------------------------------------------------------------------------
    // Hub Connectivity: called internally by the connection manager
    // -------------------------------------------------------------------------

    /**
     * Records that a Home Hub has lost its TCP connection to the Monitoring Service.
     *
     * This state change is replicated across all nodes immediately. The Monitoring Service
     * notifies the homeowner via the Messaging System (buffering the notification if the
     * Messaging System is itself unavailable) and begins monitoring for reconnection.
     *
     * Transport: called internally by the connection manager when a heartbeat timeout is
     * detected on the Hub's TCP connection; not invoked via HTTP.
     *
     * @param hubId unique identifier of the Home Hub
     * @throws HubNotRegisteredException if the hub ID is not registered
     */
    void reportHubConnectionLost(String hubId) throws HubNotRegisteredException;

    /**
     * Records that a previously disconnected Home Hub has reconnected and processes the
     * alerts it buffered during the outage.
     *
     * Buffered alerts are deduplicated by alert ID and processed in the order they were
     * captured, each going through the standard {@link #receiveAlert} flow. Buffered alerts
     * are processed with lower priority than live incoming alerts to avoid flooding the
     * operator queue all at once.
     *
     * A single ACK is returned for the entire batch. The hub connected state is replicated
     * cluster-wide so all nodes resume normal alert processing for this hub.
     *
     * Transport: called internally when the Hub re-establishes its TCP connection and
     * flushes its buffered alert batch; not invoked via HTTP.
     * Response: ACK as plain string confirming receipt of the batch.
     *
     * @param hubId          unique identifier of the Home Hub
     * @param bufferedAlerts ordered list of alerts buffered during the outage
     * @return acknowledgement token confirming receipt of the buffered batch
     * @throws HubNotRegisteredException if the hub ID is not registered
     */
    String reportHubReconnected(String hubId, List<Alert> bufferedAlerts)
            throws HubNotRegisteredException;

    // -------------------------------------------------------------------------
    // Internal: leader-only alert assignment trigger
    // -------------------------------------------------------------------------

    /**
     * Attempts to assign the oldest QUEUED alert to an available operator.
     * Only the current leader should call this. No-op if no QUEUED alerts or no
     * available operators exist.
     */
    void tryAssignNextQueuedAlert();

    void recoverOrphanedAlerts(java.util.Set<String> activeOperatorIds);
}