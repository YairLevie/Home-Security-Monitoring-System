package code.hub;

public class MonitoringServiceUnreachableException extends RuntimeException {
    public MonitoringServiceUnreachableException(String message) {
        super(message);
    }

    public MonitoringServiceUnreachableException(String message, Throwable cause) {
        super(message, cause);
    }
}
