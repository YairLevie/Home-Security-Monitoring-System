package code.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * A hub registered to a homeowner. Seeded in MongoDB at startup via mongo-init.js.
 */
@Document(collection = "hubs")
public class RegisteredHub {

    @Id
    private String hubId;
    private String homeownerId;

    public RegisteredHub() {}

    public RegisteredHub(String hubId, String homeownerId) {
        this.hubId = hubId;
        this.homeownerId = homeownerId;
    }

    public String getHubId() { return hubId; }
    public void setHubId(String hubId) { this.hubId = hubId; }

    public String getHomeownerId() { return homeownerId; }
    public void setHomeownerId(String homeownerId) { this.homeownerId = homeownerId; }
}
