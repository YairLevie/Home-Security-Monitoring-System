package code.monitoring;

public class HubNotRegisteredException extends RuntimeException {
    public HubNotRegisteredException(String hubId) {
        super("Hub not registered: " + hubId);
    }
}
