package code.simulator;

import code.cluster.ClusterManager;
import code.monitoring.HomeownerNotFoundException;
import code.monitoring.MonitoringService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.TaskScheduler;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.time.Instant;
import java.util.List;

/**
 * Cycles each homeowner: ARMED for armedMs, then DISARMED for disarmedMs.
 * Only the current leader node performs ARM/DISARM to avoid all 5 nodes fighting.
 * homeowner-2 starts its cycle offset by half armedMs so the two don't flip in sync.
 * Default: 3 minutes armed, 1 minute disarmed.
 */
@Component
@ConditionalOnProperty(name = "hsms.sim.enabled", havingValue = "true", matchIfMissing = false)
public class HomeownerSimulator {

    private static final Logger log = LoggerFactory.getLogger(HomeownerSimulator.class);

    private static final List<String> HOMEOWNER_IDS = List.of("homeowner-1", "homeowner-2");

    @Autowired private MonitoringService monitoringService;
    @Autowired private ClusterManager clusterManager;
    @Autowired private TaskScheduler taskScheduler;

    @Value("${hsms.sim.homeowner-armed-ms:180000}")
    private long armedMs;

    @Value("${hsms.sim.homeowner-disarmed-ms:60000}")
    private long disarmedMs;

    @PostConstruct
    public void start() {
        for (int i = 0; i < HOMEOWNER_IDS.size(); i++) {
            String id = HOMEOWNER_IDS.get(i);
            long offsetMs = i * (armedMs / 2);
            if (offsetMs == 0) {
                arm(id);
                scheduleDisarm(id);
            } else {
                taskScheduler.schedule(() -> { arm(id); scheduleDisarm(id); },
                        Instant.now().plusMillis(offsetMs));
            }
        }
    }

    private void arm(String homeownerId) {
        if (!clusterManager.isLeader()) return;
        try {
            monitoringService.armSystem(homeownerId);
            log.info("[SIM-Homeowner] {} ARMED — disarms in {}s", homeownerId, armedMs / 1000);
        } catch (HomeownerNotFoundException e) {
            log.warn("[SIM-Homeowner] {} not found", homeownerId);
        }
    }

    private void disarm(String homeownerId) {
        if (!clusterManager.isLeader()) return;
        try {
            monitoringService.disarmSystem(homeownerId);
            log.info("[SIM-Homeowner] {} DISARMED — re-arms in {}s", homeownerId, disarmedMs / 1000);
        } catch (HomeownerNotFoundException e) {
            log.warn("[SIM-Homeowner] {} not found", homeownerId);
        }
    }

    private void scheduleArm(String homeownerId) {
        taskScheduler.schedule(() -> { arm(homeownerId); scheduleDisarm(homeownerId); },
                Instant.now().plusMillis(disarmedMs));
    }

    private void scheduleDisarm(String homeownerId) {
        taskScheduler.schedule(() -> { disarm(homeownerId); scheduleArm(homeownerId); },
                Instant.now().plusMillis(armedMs));
    }
}
