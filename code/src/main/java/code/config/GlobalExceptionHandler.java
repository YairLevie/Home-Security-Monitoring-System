package code.config;

import code.hub.MonitoringServiceUnreachableException;
import code.monitoring.AlertNotFoundException;
import code.monitoring.DuplicateAlertException;
import code.monitoring.HomeownerNotFoundException;
import code.monitoring.HubNotRegisteredException;
import code.operator.OperatorNotFoundException;
import code.operator.OperatorSessionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(HomeownerNotFoundException.class)
    public ResponseEntity<Map<String, String>> homeownerNotFound(HomeownerNotFoundException e) {
        return error(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(HubNotRegisteredException.class)
    public ResponseEntity<Map<String, String>> hubNotRegistered(HubNotRegisteredException e) {
        return error(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(AlertNotFoundException.class)
    public ResponseEntity<Map<String, String>> alertNotFound(AlertNotFoundException e) {
        return error(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(DuplicateAlertException.class)
    public ResponseEntity<Map<String, String>> duplicateAlert(DuplicateAlertException e) {
        return error(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(OperatorNotFoundException.class)
    public ResponseEntity<Map<String, String>> operatorNotFound(OperatorNotFoundException e) {
        return error(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(OperatorSessionException.class)
    public ResponseEntity<Map<String, String>> operatorSession(OperatorSessionException e) {
        return error(HttpStatus.UNAUTHORIZED, e.getMessage());
    }

    @ExceptionHandler(MonitoringServiceUnreachableException.class)
    public ResponseEntity<Map<String, String>> serviceUnreachable(MonitoringServiceUnreachableException e) {
        return error(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> badRequest(IllegalArgumentException e) {
        return error(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, String>> generic(Exception e) {
        log.error("Unhandled exception: {}", e.getMessage(), e);
        return error(HttpStatus.INTERNAL_SERVER_ERROR, "Internal server error");
    }

    private static ResponseEntity<Map<String, String>> error(HttpStatus status, String message) {
        return ResponseEntity.status(status).body(Map.of("error", message));
    }
}
