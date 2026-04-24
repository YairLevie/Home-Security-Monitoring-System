package code.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

/**
 * Represents the current armed/disarmed state of a homeowner's monitoring system, along with metadata about when the state last changed.
 */
@Document(collection = "system_statuses")
public class SystemStatus {

    /**
     * The armed state of the monitoring system.
     */
    public enum ArmState {
        /**
         * System is armed. Alerts received from the Home Hub will be processed and routed to operators.
         */
        ARMED,
        /**
         * System is disarmed. Alerts received from the Home Hub will be ignored until the system is armed again.
         */
        DISARMED
    }

    @Id
    private final String homeownerId;
    private final ArmState armState;
    private final Instant lastChanged;

    /**
     * Constructs a SystemStatus snapshot.
     *
     * @param homeownerId identifier of the homeowner this status belongs to
     * @param armState    current armed/disarmed state
     * @param lastChanged time at which the state was last changed
     */
    public SystemStatus(String homeownerId, ArmState armState, Instant lastChanged) {
        this.homeownerId = homeownerId;
        this.armState = armState;
        this.lastChanged = lastChanged;
    }

    /** @return identifier of the homeowner this status belongs to */
    public String getHomeownerId() { 
        return homeownerId; 
    }

    /** @return current armed/disarmed state of the monitoring system */
    public ArmState getArmState() { 
        return armState; 
    }

    /** @return time at which the arm state was last changed */
    public Instant getLastChanged() { 
        return lastChanged; 
    }
}
