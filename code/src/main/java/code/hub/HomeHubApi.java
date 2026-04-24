package code.hub;

import code.model.Alert;

import java.util.List;

/**
 * API exposed by the Home Hub to the Monitoring Service.
 *
 * The Home Hub is a physical device installed in the homeowner's property. 
 * It monitors motion sensors and communicates detected events to the Monitoring Service over TCP. 
 * This interface models the operations the Hub performs as a client of the Monitoring Service.
 *
 * Transport: all communication use a  TCP connection between the Hub and the Monitoring Service. Messages are JSON-serialized and
 * sent over the TCP stream. The Hub initiates the connection on startup and attempts to reconnect automatically if the connection drops.
 *
 * Reliability: the Hub must receive an ACK for every alert it sends.
 * If no ACK is received within ACK_TIMEOUT_MS, the Hub retries the send.
 * This is the application-level reliability layer on top of TCP.
 *
 * Buffer: if the Hub loses its connection to the Monitoring Service, it continues working locally and buffers triggered alerts up to MAX_BUFFER_SIZE. 
 * When the connection is restored, buffered alerts are flushed in order via sendBufferedAlerts.
 */
public interface HomeHubApi {

    /** max number of alerts the Hub will buffer during a connection outage. will need to finetune and think through- but this is more of a HomeHub Issue than a Monitoring Service Issue I believe */
    int MAX_BUFFER_SIZE = 1000000;

    /** time in millis the Hub waits for an ACK before resending an alert. */
    long ACK_TIMEOUT_MS = 5_000;

    /**
     * Sends a newly detected alert to the Monitoring Service over TCP.
     *
     * This call blocks until an ACK is received from the Monitoring Service or the ACK_TIMEOUT_MS elapses. 
     * If the timeout elapses, the caller should retry by calling this method again.
     *
     * Transport: JSON-serialized Alert sent over the TCP stream.
     * Response: ACK token as a plain string sent back over the same TCP connection.
     *
     * @param alert the Alert representing the detected motion event
     * @return the acknowledgement token returned by the Monitoring Service
     * @throws MonitoringServiceUnreachableException if the Monitoring Service cannot be reached after the ACK timeout
     */
    String sendAlert(Alert alert) throws MonitoringServiceUnreachableException;

    /**
     * Flushes all buffered alerts to the Monitoring Service after a reconnection.
     *
     * Should be called immediately after the TCP connection to the Monitoring Service is restored. 
     * Alerts are sent in the order they were buffered.
     * The Monitoring Service returns a single ACK for the entire batch. (cumalitive ack)
     *
     * If the buffer exceeds MAX_BUFFER_SIZE, the oldest alerts are dropped to make room for newer ones before this call is made.
     *
     * Transport: JSON-serialized list of Alert objects sent as a batch over the re-established TCP stream.
     * Response: ACK confirming the entire batch was received.
     *
     * @param bufferedAlerts ordered list of alerts buffered during the outage, oldest first
     * @return acknowledgement token confirming the batch was received
     * @throws MonitoringServiceUnreachableException if the connection is lost gain before the batch is fully sent
     */
    String sendBufferedAlerts(List<Alert> bufferedAlerts) throws MonitoringServiceUnreachableException;

    /**
     * Checks whether the Home Hub currently has an active TCP connection to the Monitoring Service.
     *
     * @return true if connected, false if connection is lost
     */
    boolean isConnected();

    /**
     * Returns the number of alerts currently held in the local buffer, pending delivery to the Monitoring Service.
     *
     * @return number of buffered alerts; 0 if the buffer is empty
     */
    int getBufferedAlertCount();
}