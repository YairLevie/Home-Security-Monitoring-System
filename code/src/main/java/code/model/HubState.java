package code.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * Persisted connectivity state of a Home Hub.
 */
@Document(collection = "hub_states")
public class HubState {

    @Id
    private String hubId;
    private boolean connected;

    public HubState() {}

    public HubState(String hubId, boolean connected) {
        this.hubId = hubId;
        this.connected = connected;
    }

    public String getHubId() { return hubId; }
    public void setHubId(String hubId) { this.hubId = hubId; }

    public boolean isConnected() { return connected; }
    public void setConnected(boolean connected) { this.connected = connected; }
}
