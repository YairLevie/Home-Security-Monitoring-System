package code.homeowner;

public class MonitoringServiceException extends RuntimeException {
    public MonitoringServiceException(String message) {
        super(message);
    }

    public MonitoringServiceException(String message, Throwable cause) {
        super(message, cause);
    }
}
