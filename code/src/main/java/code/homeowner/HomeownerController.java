package code.homeowner;

import code.model.Alert;
import code.model.SystemStatus;
import code.monitoring.MonitoringService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1")
public class HomeownerController {

    @Autowired
    private MonitoringService monitoringService;

    @PostMapping("/homeowner/{homeownerId}/arm")
    public SystemStatus arm(@PathVariable String homeownerId) throws Exception {
        return monitoringService.armSystem(homeownerId);
    }

    @PostMapping("/homeowner/{homeownerId}/disarm")
    public SystemStatus disarm(@PathVariable String homeownerId) throws Exception {
        return monitoringService.disarmSystem(homeownerId);
    }

    @GetMapping("/homeowner/{homeownerId}/status")
    public SystemStatus status(@PathVariable String homeownerId) throws Exception {
        return monitoringService.getSystemStatus(homeownerId);
    }

    @GetMapping("/homeowner/{homeownerId}/alerts")
    public List<Alert> alerts(@PathVariable String homeownerId) throws Exception {
        return monitoringService.getAlertHistory(homeownerId);
    }
}
