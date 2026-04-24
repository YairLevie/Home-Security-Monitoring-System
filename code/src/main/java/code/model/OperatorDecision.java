package code.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

/**
 * Represents a Security Operator's decision on a reviewed alert.
 * Submitted via the Operator Web Application after the operator has reviewed the alert details and live camera feeds.
 */
@Document(collection = "operator_decisions")
@JsonIgnoreProperties(ignoreUnknown = true)
public class OperatorDecision {

    /**
     * The set of decisions an operator can submit for a reviewed alert.
     */
    public enum Decision {
        /** The operator confirmed the alert represents a genuine intrusion. */
        REAL_THREAT,
        /** The operator determined the alert was a false alarm. */
        FALSE_ALARM,
        /**
         * The situation was unclear. The homeowner will be contacted to decide next steps.
         */
        UNCLEAR
    }

    @Id
    private final String alertId;
    private final String operatorId;
    private final Decision decision;
    private final Instant decidedAt;
    private final String notes;

    /**
     * Constructs an OperatorDecision.
     *
     * @param alertId    identifier of the alert being decided on
     * @param operatorId identifier of the operator submitting the decision
     * @param decision   the operator's assessment of the alert
     * @param decidedAt  time at which the decision was submitted
     * @param notes      optional free-text notes from the operator (may be null)
     */
    @JsonCreator
    public OperatorDecision(@JsonProperty("alertId")    String   alertId,
                            @JsonProperty("operatorId") String   operatorId,
                            @JsonProperty("decision")   Decision decision,
                            @JsonProperty("decidedAt")  Instant  decidedAt,
                            @JsonProperty("notes")      String   notes) {
        this.alertId = alertId;
        this.operatorId = operatorId;
        this.decision = decision;
        this.decidedAt = decidedAt;
        this.notes = notes;
    }

    /** @return identifier of the alert this decision applies to */
    public String getAlertId() {
        return alertId;
    }

    /** @return identifier of the operator who submitted this decision */
    public String getOperatorId() {
        return operatorId;
    }

    /** @return the operator's assessment */
    public Decision getDecision() {
        return decision;
    }

    /** @return time at which the decision was submitted */
    public Instant getDecidedAt() {
        return decidedAt;
    }

    /** @return optional operator notes, or null if none provided */
    public String getNotes() {
        return notes;
    }
}
