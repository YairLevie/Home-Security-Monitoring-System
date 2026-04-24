package code;

import code.cluster.ClusterManager;
import code.cluster.InternalNodeClient;
import code.messaging.MessagingService;
import code.model.*;
import code.monitoring.*;
import code.operator.OperatorSessionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for MonitoringServiceImpl.
 * All external dependencies (repo, cluster, messaging) are mocked with Mockito.
 */
@ExtendWith(MockitoExtension.class)
class MonitoringServiceImplTest {

    @Mock MongoAlertRepository repo;
    @Mock ClusterManager clusterManager;
    @Mock InternalNodeClient internalNodeClient;
    @Mock MessagingService messaging;

    MonitoringServiceImpl service;

    private static final String HOMEOWNER  = "homeowner-1";
    private static final String HOMEOWNER2 = "homeowner-2";
    private static final String HUB        = "hub-1";
    private static final String OPERATOR   = "operator-1";
    private static final String OPERATOR2  = "operator-2";
    private static final String ALERT_ID   = "alert-abc";
    private static final String ALERT_ID2  = "alert-def";

    @BeforeEach
    void setUp() {
        service = new MonitoringServiceImpl(repo, clusterManager, internalNodeClient, messaging);
    }

    // =========================================================================
    // ARM / DISARM
    // =========================================================================

    @Nested
    class ArmDisarm {

        @Test
        void armSystem_savesArmedStatus() throws Exception {
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(true);

            SystemStatus result = service.armSystem(HOMEOWNER);

            assertEquals(SystemStatus.ArmState.ARMED, result.getArmState());
            verify(repo).saveSystemStatus(argThat(s -> s.getArmState() == SystemStatus.ArmState.ARMED));
        }

        @Test
        void disarmSystem_savesDisarmedStatus() throws Exception {
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(true);

            SystemStatus result = service.disarmSystem(HOMEOWNER);

            assertEquals(SystemStatus.ArmState.DISARMED, result.getArmState());
            verify(repo).saveSystemStatus(argThat(s -> s.getArmState() == SystemStatus.ArmState.DISARMED));
        }

        @Test
        void armSystem_throwsWhenHomeownerNotFound() {
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(false);
            assertThrows(HomeownerNotFoundException.class, () -> service.armSystem(HOMEOWNER));
        }

        @Test
        void disarmSystem_throwsWhenHomeownerNotFound() {
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(false);
            assertThrows(HomeownerNotFoundException.class, () -> service.disarmSystem(HOMEOWNER));
        }
    }

    // =========================================================================
    // GET STATUS / HISTORY
    // =========================================================================

    @Nested
    class StatusAndHistory {

        @Test
        void getSystemStatus_returnsPersistedStatus() throws Exception {
            SystemStatus armed = new SystemStatus(HOMEOWNER, SystemStatus.ArmState.ARMED, Instant.now());
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(true);
            when(repo.findSystemStatus(HOMEOWNER)).thenReturn(Optional.of(armed));

            SystemStatus result = service.getSystemStatus(HOMEOWNER);

            assertEquals(SystemStatus.ArmState.ARMED, result.getArmState());
        }

        @Test
        void getSystemStatus_throwsWhenNoRecordFound() {
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(true);
            when(repo.findSystemStatus(HOMEOWNER)).thenReturn(Optional.empty());
            assertThrows(HomeownerNotFoundException.class, () -> service.getSystemStatus(HOMEOWNER));
        }

        @Test
        void getSystemStatus_throwsWhenHomeownerNotFound() {
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(false);
            assertThrows(HomeownerNotFoundException.class, () -> service.getSystemStatus(HOMEOWNER));
        }

        @Test
        void getAlertHistory_returnsAlertsForHomeowner() throws Exception {
            Alert a1 = makeAlert(ALERT_ID);
            Alert a2 = makeAlert(ALERT_ID2);
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(true);
            when(repo.findAlertsByHomeowner(HOMEOWNER)).thenReturn(List.of(a1, a2));

            List<Alert> history = service.getAlertHistory(HOMEOWNER);

            assertEquals(2, history.size());
        }

        @Test
        void getAlertHistory_throwsWhenHomeownerNotFound() {
            when(repo.homeownerExists(HOMEOWNER)).thenReturn(false);
            assertThrows(HomeownerNotFoundException.class, () -> service.getAlertHistory(HOMEOWNER));
        }
    }

    // =========================================================================
    // RECEIVE ALERT
    // =========================================================================

    @Nested
    class ReceiveAlert {

        @Test
        void dedup_returnsExistingIdWithoutSaving() throws Exception {
            Alert alert = makeAlert(ALERT_ID);
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.of(alert));

            String result = service.receiveAlert(alert);

            assertEquals(ALERT_ID, result);
            verify(repo, never()).saveAlert(any());
        }

        @Test
        void dropsAlertWhenSystemDisarmed() throws Exception {
            Alert alert = makeAlert(ALERT_ID);
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.empty());
            when(repo.findRegisteredHub(HUB)).thenReturn(Optional.of(new RegisteredHub(HUB, HOMEOWNER)));
            SystemStatus disarmed = new SystemStatus(HOMEOWNER, SystemStatus.ArmState.DISARMED, Instant.now());
            when(repo.findSystemStatus(HOMEOWNER)).thenReturn(Optional.of(disarmed));

            String result = service.receiveAlert(alert);

            assertEquals(ALERT_ID, result);
            verify(repo, never()).saveAlert(any());
        }

        @Test
        void throwsWhenHubNotRegistered() {
            Alert alert = makeAlert(ALERT_ID);
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.empty());
            when(repo.findRegisteredHub(HUB)).thenReturn(Optional.empty());

            assertThrows(HubNotRegisteredException.class, () -> service.receiveAlert(alert));
        }

        @Test
        void savesAndTriggersAssignOnLeader() throws Exception {
            Alert alert = makeAlert(ALERT_ID);
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.empty());
            when(repo.findRegisteredHub(HUB)).thenReturn(Optional.of(new RegisteredHub(HUB, HOMEOWNER)));
            when(repo.findSystemStatus(HOMEOWNER)).thenReturn(Optional.empty()); // no record = treat as armed
            when(clusterManager.isLeader()).thenReturn(true);
            when(repo.findQueuedAlerts()).thenReturn(List.of());

            service.receiveAlert(alert);

            verify(repo).saveAlert(alert);
            verify(repo).findQueuedAlerts(); // leader path was taken
        }

        @Test
        void savesWithoutAssignOnFollower() throws Exception {
            Alert alert = makeAlert(ALERT_ID);
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.empty());
            when(repo.findRegisteredHub(HUB)).thenReturn(Optional.of(new RegisteredHub(HUB, HOMEOWNER)));
            when(repo.findSystemStatus(HOMEOWNER)).thenReturn(Optional.empty());
            when(clusterManager.isLeader()).thenReturn(false);

            service.receiveAlert(alert);

            verify(repo).saveAlert(alert);
            verify(repo, never()).findQueuedAlerts(); // leader-only path skipped
        }
    }

    // =========================================================================
    // TRY ASSIGN NEXT QUEUED ALERT
    // =========================================================================

    @Nested
    class TryAssignNextQueuedAlert {

        @Test
        void noOpWhenNotLeader() {
            when(clusterManager.isLeader()).thenReturn(false);
            service.tryAssignNextQueuedAlert();
            verify(repo, never()).findQueuedAlerts();
        }

        @Test
        void noOpWhenQueueEmpty() {
            when(clusterManager.isLeader()).thenReturn(true);
            when(repo.findQueuedAlerts()).thenReturn(List.of());
            service.tryAssignNextQueuedAlert();
            verify(repo, never()).findAvailableOperator();
        }

        @Test
        void noOpWhenNoOperatorAvailable() {
            when(clusterManager.isLeader()).thenReturn(true);
            when(repo.findQueuedAlerts()).thenReturn(List.of(makeAlert(ALERT_ID)));
            when(repo.findAvailableOperator()).thenReturn(Optional.empty());
            service.tryAssignNextQueuedAlert();
            verify(repo, never()).atomicAssignOperatorToAlert(any(), any());
        }

        @Test
        void callsAtomicAssignWhenAlertAndOperatorAvailable() {
            when(clusterManager.isLeader()).thenReturn(true);
            when(repo.findQueuedAlerts()).thenReturn(List.of(makeAlert(ALERT_ID)));
            when(repo.findAvailableOperator()).thenReturn(Optional.of(OPERATOR));
            when(repo.atomicAssignOperatorToAlert(ALERT_ID, OPERATOR)).thenReturn(false); // race — skip push

            service.tryAssignNextQueuedAlert();

            verify(repo).atomicAssignOperatorToAlert(ALERT_ID, OPERATOR);
        }
    }

    // =========================================================================
    // OPERATOR DECISIONS
    // =========================================================================

    @Nested
    class OperatorDecisions {

        @Test
        void realThreat_dispatchesEmergencyAndNotifiesHomeowner() throws Exception {
            Alert alert = armedAlert();
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.of(alert));
            when(clusterManager.isLeader()).thenReturn(true);

            service.processOperatorDecision(decision(OperatorDecision.Decision.REAL_THREAT));

            verify(messaging).dispatchEmergency(alert);
            verify(messaging).notifyHomeowner(eq(HOMEOWNER), eq("THREAT"), eq(alert));
            verify(repo).updateAlert(argThat(a -> a.getStatus() == Alert.Status.REAL_THREAT));
            verify(repo).setOperatorUnavailable(OPERATOR);
        }

        @Test
        void falseAlarm_noMessagingSent() throws Exception {
            Alert alert = armedAlert();
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.of(alert));
            when(clusterManager.isLeader()).thenReturn(true);

            service.processOperatorDecision(decision(OperatorDecision.Decision.FALSE_ALARM));

            verifyNoInteractions(messaging);
            verify(repo).updateAlert(argThat(a -> a.getStatus() == Alert.Status.FALSE_ALARM));
            verify(repo).setOperatorUnavailable(OPERATOR);
        }

        @Test
        void unclear_contactsHomeownerForClarification() throws Exception {
            Alert alert = armedAlert();
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.of(alert));
            when(clusterManager.isLeader()).thenReturn(true);

            service.processOperatorDecision(decision(OperatorDecision.Decision.UNCLEAR));

            verify(messaging).contactHomeownerForClarification(alert);
            verify(repo).updateAlert(argThat(a -> a.getStatus() == Alert.Status.UNCLEAR));
            verify(repo).setOperatorUnavailable(OPERATOR);
        }

        @Test
        void wrongOperator_throwsSessionException() {
            Alert alert = makeAlert(ALERT_ID);
            alert.setAssignedOperatorId(OPERATOR2); // different operator owns this alert
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.of(alert));

            assertThrows(OperatorSessionException.class,
                    () -> service.processOperatorDecision(decision(OperatorDecision.Decision.FALSE_ALARM)));
        }

        @Test
        void alertNotFound_throwsAlertNotFoundException() {
            when(repo.findAlertById(ALERT_ID)).thenReturn(Optional.empty());

            assertThrows(AlertNotFoundException.class,
                    () -> service.processOperatorDecision(decision(OperatorDecision.Decision.FALSE_ALARM)));
        }

        @Test
        void nonLeader_forwardsToLeaderWhenUrlKnown() throws Exception {
            when(clusterManager.isLeader()).thenReturn(false);
            when(clusterManager.getCurrentLeaderUrl()).thenReturn("http://monitoring-2:8081");
            when(clusterManager.getMyNodeUrl()).thenReturn("http://monitoring-1:8080");

            service.processOperatorDecision(decision(OperatorDecision.Decision.FALSE_ALARM));

            verify(internalNodeClient).forwardOperatorDecision(eq("http://monitoring-2:8081"), any());
            verifyNoInteractions(messaging);
        }
    }

    // =========================================================================
    // MARK OPERATOR AVAILABLE / UNAVAILABLE
    // =========================================================================

    @Nested
    class OperatorAvailability {

        @Test
        void markAvailable_setsAvailableAndTriggersAssignOnLeader() throws Exception {
            when(clusterManager.isLeader()).thenReturn(true);
            when(repo.findQueuedAlerts()).thenReturn(List.of());

            service.markOperatorAvailable(OPERATOR);

            verify(repo).setOperatorAvailable(OPERATOR);
            verify(repo).findQueuedAlerts(); // leader triggered tryAssign
        }

        @Test
        void markAvailable_setsAvailableWithoutAssignOnFollower() throws Exception {
            when(clusterManager.isLeader()).thenReturn(false);

            service.markOperatorAvailable(OPERATOR);

            verify(repo).setOperatorAvailable(OPERATOR);
            verify(repo, never()).findQueuedAlerts();
        }

        @Test
        void markUnavailable_requeuesCurrentAlert() throws Exception {
            when(repo.getOperatorCurrentAlert(OPERATOR)).thenReturn(Optional.of(ALERT_ID));

            service.markOperatorUnavailable(OPERATOR);

            verify(repo).requeueAlert(ALERT_ID, OPERATOR);
            verify(repo).setOperatorUnavailable(OPERATOR);
        }

        @Test
        void markUnavailable_noRequeueWhenNoCurrentAlert() throws Exception {
            when(repo.getOperatorCurrentAlert(OPERATOR)).thenReturn(Optional.empty());

            service.markOperatorUnavailable(OPERATOR);

            verify(repo, never()).requeueAlert(any(), any());
            verify(repo).setOperatorUnavailable(OPERATOR);
        }
    }

    // =========================================================================
    // ORPHAN RECOVERY
    // =========================================================================

    @Nested
    class OrphanRecovery {

        @Test
        void recoverOrphanedAlerts_requeuesAlertWhoseOperatorIsNotActive() {
            Alert orphaned = inReviewAlert(ALERT_ID, OPERATOR);
            when(repo.findInReviewAlerts()).thenReturn(List.of(orphaned));

            service.recoverOrphanedAlerts(Set.of(OPERATOR2)); // OPERATOR not active

            verify(repo).requeueAlert(ALERT_ID, OPERATOR);
        }

        @Test
        void recoverOrphanedAlerts_skipsAlertWhoseOperatorIsStillActive() {
            Alert active = inReviewAlert(ALERT_ID, OPERATOR);
            when(repo.findInReviewAlerts()).thenReturn(List.of(active));

            service.recoverOrphanedAlerts(Set.of(OPERATOR)); // OPERATOR is active

            verify(repo, never()).requeueAlert(any(), any());
        }

        @Test
        void recoverOrphanedAlerts_resetsAlertWithNullOperator() {
            Alert noOperator = inReviewAlert(ALERT_ID, null);
            when(repo.findInReviewAlerts()).thenReturn(List.of(noOperator));

            service.recoverOrphanedAlerts(Set.of(OPERATOR));

            // No assignedOperatorId → falls into the null branch: updateAlert directly
            verify(repo, never()).requeueAlert(any(), any());
            verify(repo).updateAlert(argThat(a -> a.getStatus() == Alert.Status.QUEUED));
        }

        @Test
        void periodicOrphanScan_noOpWhenNotLeader() {
            when(clusterManager.isLeader()).thenReturn(false);

            service.periodicOrphanScan();

            verify(repo, never()).findInReviewAlerts();
        }

        @Test
        void periodicOrphanScan_requeuesAlertWhenCurrentAlertIdMismatch() {
            when(clusterManager.isLeader()).thenReturn(true);
            Alert stale = inReviewAlert(ALERT_ID, OPERATOR);
            when(repo.findInReviewAlerts()).thenReturn(List.of(stale));
            when(repo.getOperatorCurrentAlert(OPERATOR)).thenReturn(Optional.of(ALERT_ID2)); // mismatch

            service.periodicOrphanScan();

            verify(repo).requeueAlert(ALERT_ID, OPERATOR);
        }

        @Test
        void periodicOrphanScan_skipsAlertWhenCurrentAlertIdMatches() {
            when(clusterManager.isLeader()).thenReturn(true);
            Alert current = inReviewAlert(ALERT_ID, OPERATOR);
            when(repo.findInReviewAlerts()).thenReturn(List.of(current));
            when(repo.getOperatorCurrentAlert(OPERATOR)).thenReturn(Optional.of(ALERT_ID)); // match

            service.periodicOrphanScan();

            verify(repo, never()).requeueAlert(any(), any());
        }
    }

    // =========================================================================
    // QUEUE TIMEOUT ESCALATION
    // =========================================================================

    @Nested
    class QueueEscalation {

        @Test
        void escalate_noOpWhenNotLeader() {
            when(clusterManager.isLeader()).thenReturn(false);

            service.escalateOldQueuedAlerts();

            verify(repo, never()).findQueuedAlerts();
        }

        @Test
        void escalate_notifiesHomeownerForOldQueuedAlert() {
            when(clusterManager.isLeader()).thenReturn(true);
            // timestamp in the past → older than the 0-minute cutoff used in unit test context
            Alert old = makeAlertAt(ALERT_ID, Instant.now().minusSeconds(10));
            when(repo.findQueuedAlerts()).thenReturn(List.of(old));

            service.escalateOldQueuedAlerts();

            verify(messaging).notifyHomeowner(eq(HOMEOWNER), eq("ESCALATED"), eq(old));
        }

        @Test
        void escalate_noNotificationForRecentAlert() {
            when(clusterManager.isLeader()).thenReturn(true);
            // timestamp in the future → not before the cutoff
            Alert recent = makeAlertAt(ALERT_ID, Instant.now().plusSeconds(60));
            when(repo.findQueuedAlerts()).thenReturn(List.of(recent));

            service.escalateOldQueuedAlerts();

            verifyNoInteractions(messaging);
        }
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    private Alert makeAlert(String id) {
        return makeAlertAt(id, Instant.now());
    }

    private Alert makeAlertAt(String id, Instant timestamp) {
        Alert a = new Alert(id, HUB, HOMEOWNER, timestamp);
        a.setStatus(Alert.Status.QUEUED);
        return a;
    }

    /** An alert already assigned to OPERATOR and in review. */
    private Alert armedAlert() {
        Alert a = makeAlert(ALERT_ID);
        a.setAssignedOperatorId(OPERATOR);
        a.setStatus(Alert.Status.IN_REVIEW);
        return a;
    }

    /** An IN_REVIEW alert assigned to the given operator (null allowed). */
    private Alert inReviewAlert(String id, String operatorId) {
        Alert a = makeAlert(id);
        a.setStatus(Alert.Status.IN_REVIEW);
        a.setAssignedOperatorId(operatorId);
        return a;
    }

    private OperatorDecision decision(OperatorDecision.Decision d) {
        return new OperatorDecision(ALERT_ID, OPERATOR, d, Instant.now(), "test");
    }
}
