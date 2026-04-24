package code.monitoring;

import code.model.*;
import com.mongodb.client.result.UpdateResult;
import jakarta.annotation.PostConstruct;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.index.Index;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

// The only class that talks to MongoDB. Cluster coordination state lives in-memory, not here.
@Repository
public class MongoAlertRepository implements AlertRepository {

    private final MongoTemplate mongo;

    public MongoAlertRepository(MongoTemplate mongo) {
        this.mongo = mongo;
    }

    @PostConstruct
    public void createIndexes() {
        // alertId is @Id → maps to MongoDB _id → already unique; do NOT add .unique() on _id
        // Only add lookup indexes for query performance
        mongo.indexOps(Alert.class)
                .ensureIndex(new Index("homeownerId", Sort.Direction.ASC));
        mongo.indexOps(Alert.class)
                .ensureIndex(new Index("status", Sort.Direction.ASC));
    }

    @Override
    public void saveAlert(Alert alert) throws DuplicateAlertException {
        try {
            mongo.insert(alert);
        } catch (org.springframework.dao.DuplicateKeyException e) {
            throw new DuplicateAlertException(alert.getAlertId());
        }
    }

    @Override
    public void updateAlert(Alert alert) throws AlertNotFoundException {
        Query query = Query.query(Criteria.where("_id").is(alert.getAlertId()));
        if (!mongo.exists(query, Alert.class)) {
            throw new AlertNotFoundException(alert.getAlertId());
        }
        mongo.save(alert);
    }

    @Override
    public Optional<Alert> findAlertById(String alertId) {
        return Optional.ofNullable(mongo.findById(alertId, Alert.class));
    }

    @Override
    public List<Alert> findAlertsByHomeowner(String homeownerId) {
        Query query = Query.query(Criteria.where("homeownerId").is(homeownerId))
                .with(Sort.by(Sort.Direction.DESC, "timestamp"));
        return mongo.find(query, Alert.class);
    }

    @Override
    public List<Alert> findQueuedAlerts() {
        Query query = Query.query(Criteria.where("status").is(Alert.Status.QUEUED.name()))
                .with(Sort.by(Sort.Direction.ASC, "timestamp"));
        return mongo.find(query, Alert.class);
    }

    @Override
    public Optional<SystemStatus> findSystemStatus(String homeownerId) {
        return Optional.ofNullable(mongo.findById(homeownerId, SystemStatus.class));
    }

    @Override
    public void saveSystemStatus(SystemStatus status) {
        mongo.save(status);
    }

    public Optional<OperatorState> findOperatorState(String operatorId) {
        return Optional.ofNullable(mongo.findById(operatorId, OperatorState.class));
    }

    @Override
    public void setOperatorAvailable(String operatorId) {
        // When an operator becomes available, they must not still be "busy" in Mongo.
        // A previous update may have set currentAlertId; without unsetting, findAvailableOperator()
        // (available=true AND currentAlertId is null) can spuriously fail, and markOperatorUnavailable
        // may immediately requeue the *next* alert thinking the operator is busy/unavailable.
        upsertOperatorState(operatorId, new Update().set("available", true).unset("currentAlertId"));
    }

    @Override
    public void setOperatorUnavailable(String operatorId) {
        upsertOperatorState(operatorId, new Update().set("available", false));
    }

    @Override
    public boolean isOperatorAvailable(String operatorId) {
        OperatorState state = mongo.findById(operatorId, OperatorState.class);
        return state != null && state.isAvailable();
    }

    @Override
    public void setOperatorCurrentAlert(String operatorId, String alertId) {
        upsertOperatorState(operatorId, new Update().set("currentAlertId", alertId));
    }

    @Override
    public Optional<String> getOperatorCurrentAlert(String operatorId) {
        OperatorState state = mongo.findById(operatorId, OperatorState.class);
        if (state == null) return Optional.empty();
        return Optional.ofNullable(state.getCurrentAlertId());
    }

    @Override
    public void setHubConnected(String hubId) {
        upsertHubState(hubId, new Update().set("connected", true));
    }

    @Override
    public void setHubDisconnected(String hubId) {
        upsertHubState(hubId, new Update().set("connected", false));
    }

    @Override
    public boolean isHubConnected(String hubId) {
        HubState state = mongo.findById(hubId, HubState.class);
        return state != null && state.isConnected();
    }

    public boolean homeownerExists(String homeownerId) {
        return mongo.exists(Query.query(Criteria.where("_id").is(homeownerId)), Homeowner.class);
    }

    public Optional<RegisteredHub> findRegisteredHub(String hubId) {
        return Optional.ofNullable(mongo.findById(hubId, RegisteredHub.class));
    }

    public boolean atomicAssignOperatorToAlert(String alertId, String operatorId) {
        // Update alert: only if still QUEUED
        Query alertQuery = Query.query(
                Criteria.where("_id").is(alertId).and("status").is(Alert.Status.QUEUED.name()));
        Update alertUpdate = new Update()
                .set("status", Alert.Status.IN_REVIEW.name())
                .set("assignedOperatorId", operatorId);
        UpdateResult alertResult = mongo.updateFirst(alertQuery, alertUpdate, Alert.class);

        if (alertResult.getMatchedCount() == 0) {
            return false; // alert was taken by another leader node (race condition guard)
        }

        // Update operator: only if still available with no current alert
        Query opQuery = Query.query(
                Criteria.where("_id").is(operatorId)
                        .and("available").is(true)
                        .and("currentAlertId").is(null));
        Update opUpdate = new Update()
                .set("available", false)
                .set("currentAlertId", alertId);
        UpdateResult opResult = mongo.updateFirst(opQuery, opUpdate, OperatorState.class);

        if (opResult.getMatchedCount() == 0) {
            // Operator was grabbed by someone else — roll back the alert update
            Query rollback = Query.query(Criteria.where("_id").is(alertId));
            mongo.updateFirst(rollback,
                    new Update().set("status", Alert.Status.QUEUED.name()).unset("assignedOperatorId"),
                    Alert.class);
            return false;
        }

        return true;
    }

    public void requeueAlert(String alertId, String operatorId) {
        // Reset alert
        Query alertQuery = Query.query(Criteria.where("_id").is(alertId));
        mongo.updateFirst(alertQuery,
                new Update().set("status", Alert.Status.QUEUED.name()).unset("assignedOperatorId"),
                Alert.class);
        // Clear operator
        upsertOperatorState(operatorId,
                new Update().set("available", false).set("currentAlertId", null));
    }

    public Optional<String> findAvailableOperator() {
        Query query = Query.query(
                Criteria.where("available").is(true).and("currentAlertId").is(null));
        OperatorState state = mongo.findOne(query, OperatorState.class);
        return state == null ? Optional.empty() : Optional.of(state.getOperatorId());
    }

    public List<Alert> findInReviewAlerts() {
        Query query = Query.query(Criteria.where("status").is(Alert.Status.IN_REVIEW.name()));
        return mongo.find(query, Alert.class);
    }

    private void upsertOperatorState(String operatorId, Update update) {
        Query query = Query.query(Criteria.where("_id").is(operatorId));
        update.setOnInsert("operatorId", operatorId);
        mongo.upsert(query, update, OperatorState.class);
    }

    private void upsertHubState(String hubId, Update update) {
        Query query = Query.query(Criteria.where("_id").is(hubId));
        update.setOnInsert("hubId", hubId);
        mongo.upsert(query, update, HubState.class);
    }
}
