package code.monitoring;

import code.model.Alert;
import code.model.SystemStatus;

import java.util.List;
import java.util.Optional;

/**
 * Persistence interface for the Alert Database.
 *
 * This is the data store for the Monitoring Service. It contains:
 * Alerts: from intake through operator review to resolution
 * System arm state: per homeowner, ARMED or DISARMED
 * Operator state: availability and current alert assignment
 * Hub connection state: connected or disconnected, per hub
 *

 */



public interface AlertRepository {

    /**
     * Persists a new alert. The alert must have a unique alertId.
     *
     * @param alert the Alert to save
     * @throws DuplicateAlertException if an alert with the same ID already exists
     */
    void saveAlert(Alert alert) throws DuplicateAlertException;

    /**
     * Updates an existing alert, replacing the stored record with the provided object. Typically used to update Alert.Status
     *
     * @param alert the updated Alert
     * @throws AlertNotFoundException if no alert exists with the given ID
     */
    void updateAlert(Alert alert) throws AlertNotFoundException;

    /**
     * Returns the alert with the given ID, if it exists.
     *
     * @param alertId unique identifier of the alert
     * @return an Optional containing the alert, or empty if not found
     */
    Optional<Alert> findAlertById(String alertId);

    /**
     * Returns all alerts associated with the given homeowner, ordered from most recent to oldest.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return list of alerts; empty if none exist
     */
    List<Alert> findAlertsByHomeowner(String homeownerId);

    /**
     * Returns all alerts currently in Alert.Status.Queued state, ordered from oldest to newest (FIFO processing order).
     *
     * @return list of queued alerts; empty if the queue is empty
     */
    List<Alert> findQueuedAlerts();

  


    /**
     * Returns the current SystemStatus for the given homeowner.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return an Optional containing the status, or empty if not found
     */
    Optional<SystemStatus> findSystemStatus(String homeownerId);

    /**
     * Saves or updates the SystemStatus for the given homeowner.
     *
     * @param status the system status to persist
     */
    void saveSystemStatus(SystemStatus status);




    /**
     * Records that an operator is available to receive alerts.
     *
     * @param operatorId unique identifier of the operator
     */
    void setOperatorAvailable(String operatorId);

    /**
     * Records that an operator is unavailable.
     *
     * @param operatorId unique identifier of the operator
     */
    void setOperatorUnavailable(String operatorId);

    /**
     * Returns whether the given operator is currently marked as available.
     *
     * @param operatorId unique identifier of the operator
     * @return true if available, false if unavailable or not found
     */
    boolean isOperatorAvailable(String operatorId);


    /**
     * Records the alert currently assigned to an operator for review.
     *
     * @param operatorId unique identifier of the operator
     * @param alertId    unique identifier of the alert assigned to them, or null to clear the assignment
     */
    void setOperatorCurrentAlert(String operatorId, String alertId);

    /**
     * Returns the ID of the alert currently assigned to the given operator, if any.
     *
     * @param operatorId unique identifier of the operator
     * @return an Optional containing the alert ID, or empty if none assigned
     */
    Optional<String> getOperatorCurrentAlert(String operatorId);




    /**
     * Records that the given Home Hub has lost its connection.
     *
     * @param hubId unique identifier of the Home Hub
     */
    void setHubDisconnected(String hubId);

    /**
     * Records that the given Home Hub has reconnected.
     *
     * @param hubId unique identifier of the Home Hub
     */
    void setHubConnected(String hubId);

    /**
     * Returns whether the given Home Hub is currently connected.
     *
     * @param hubId unique identifier of the Home Hub
     * @return true if connected, false if disconnected or not found
     */
    boolean isHubConnected(String hubId);
}
