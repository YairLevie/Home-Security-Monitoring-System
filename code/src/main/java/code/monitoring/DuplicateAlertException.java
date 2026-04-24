package code.monitoring;

public class DuplicateAlertException extends RuntimeException {
    public DuplicateAlertException(String alertId) {
        super("Duplicate alert: " + alertId);
    }
}
