package code.monitoring;

public class HomeownerNotFoundException extends RuntimeException {
    public HomeownerNotFoundException(String homeownerId) {
        super("Homeowner not found: " + homeownerId);
    }
}
