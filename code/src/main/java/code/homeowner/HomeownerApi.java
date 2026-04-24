package code.homeowner;

import code.model.Alert;
import code.model.SystemStatus;
import code.monitoring.HomeownerNotFoundException;

import java.util.List;

/**
 * Public API exposed by the Homeowner-Facing API component to the Homeowner Web and Mobile Application.
 * 
 * Communicates with the Monitoring Service internally to read and update system state.
 *
 * (Operations require the caller to be authenticated as the homeowner identified by homeownerId. Authentication is handled at the
 * transport layer and isn't modelled here.)
 *
 * Base URL: {@code /api/v1}
 */
public interface HomeownerApi {

    /**
     * Arms the monitoring system for the given homeowner.
     *
     * Once armed, any alerts received from the associated Home Hub will be processed and routed to a Security Operator for review.
     *
     * HTTP: {POST /api/v1/homeowner/{homeownerId}/arm}
     * Response: {200 OK} with updated SystemStatus as JSON body.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return the updated SystemStatus confirming the ARMED state
     * @throws HomeownerNotFoundException if no homeowner exists with the given ID    (HTTP 404 Not Found)
     * @throws MonitoringServiceException if the Monitoring Service cannot be reached (HTTP 503 Service Unavailable)
     */
    SystemStatus armSystem(String homeownerId) throws HomeownerNotFoundException, MonitoringServiceException;

    /**
     * Disarms the monitoring system for the given homeowner.
     *
     * Once disarmed, alerts received from the associated Home Hub will be silently ignored until the system is armed again.
     *
     * HTTP: {POST /api/v1/homeowner/{homeownerId}/disarm}
     * Response: {200 OK} with updated SystemStatus as JSON body.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return the updated SystemStatus confirming the DISARMED state
     * @throws HomeownerNotFoundException if no homeowner exists with the given ID (HTTP 404 Not Found)
     * @throws MonitoringServiceException if the Monitoring Service cannot be reached (HTTP  503 Service Unavailable)
     */
    SystemStatus disarmSystem(String homeownerId) throws HomeownerNotFoundException, MonitoringServiceException;

    /**
     * Returns the current armed/disarmed status of the homeowner's system.
     *
     * HTTP: {GET /api/v1/homeowner/{homeownerId}/status}
     * Response: {200 OK} with SystemStatus as JSON body.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return a SystemStatus snapshot reflecting the current state
     * @throws HomeownerNotFoundException if no homeowner exists with the given ID (HTTP 404 Not Found)
     * @throws MonitoringServiceException if the Monitoring Service cannot be reached (HTTP 503 Service Unavailable)
     */
    SystemStatus getSystemStatus(String homeownerId) throws HomeownerNotFoundException, MonitoringServiceException;

    /**
     * Returns the full alert history for the given homeowner, ordered from most recent to oldest.
     * Includes alerts in all states (queued, reviewed, resolved).
     *
     * HTTP: {GET /api/v1/homeowner/{homeownerId}/alerts}
     * Response: {200 OK} with a JSON array of Alert objects, most recent first.
     *
     * @param homeownerId unique identifier of the homeowner
     * @return list of Alert objects, most recent first; empty list if none exist
     * @throws HomeownerNotFoundException if no homeowner exists with the given ID (HTTP 404 Not Found)
     * @throws MonitoringServiceException if the Monitoring Service cannot be reached (HTTP 503 Service Unavailable)
     */
    List<Alert> getAlertHistory(String homeownerId) throws HomeownerNotFoundException, MonitoringServiceException;
}