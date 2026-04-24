package code.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

/**
 * A registered homeowner. Seeded in MongoDB at startup via mongo-init.js.
 */
@Document(collection = "homeowners")
public class Homeowner {

    @Id
    private String homeownerId;
    private String name;

    public Homeowner() {}

    public Homeowner(String homeownerId, String name) {
        this.homeownerId = homeownerId;
        this.name = name;
    }

    public String getHomeownerId() { return homeownerId; }
    public void setHomeownerId(String homeownerId) { this.homeownerId = homeownerId; }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
}
