package code.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * Persisted availability state of a Security Operator.
 * Stored in MongoDB so the state survives node crashes.
 * Cluster-level session info (which node holds the WebSocket) is in-memory only.
 */
@Document(collection = "operator_states")
public class OperatorState {

    @Id
    private String operatorId;
    private boolean available;
    private String currentAlertId;  // null if no alert currently assigned

    public OperatorState() {}

    public OperatorState(String operatorId) {
        this.operatorId = operatorId;
        this.available = false;
        this.currentAlertId = null;
    }

    public String getOperatorId() { return operatorId; }
    public void setOperatorId(String operatorId) { this.operatorId = operatorId; }

    public boolean isAvailable() { return available; }
    public void setAvailable(boolean available) { this.available = available; }

    public String getCurrentAlertId() { return currentAlertId; }
    public void setCurrentAlertId(String currentAlertId) { this.currentAlertId = currentAlertId; }
}
