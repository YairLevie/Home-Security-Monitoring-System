package code.hub;

import code.monitoring.MonitoringService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.net.ServerSocket;
import java.net.Socket;

/**
 * TCP server that accepts Home Hub connections on HUB_TCP_PORT.
 * Each accepted connection is handed to a HubConnectionHandler thread.
 */
@Component
public class HubTcpServer implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(HubTcpServer.class);

    @Value("${hsms.hub-tcp-port:9080}")
    private int hubTcpPort;

    @Autowired
    private MonitoringService monitoringService;

    @Override
    public void run(String... args) {
        Thread serverThread = new Thread(() -> {
            try (ServerSocket serverSocket = new ServerSocket(hubTcpPort)) {
                log.info("Hub TCP server listening on port {}", hubTcpPort);
                while (!Thread.currentThread().isInterrupted()) {
                    Socket client = serverSocket.accept();
                    log.debug("Hub connection accepted from {}", client.getRemoteSocketAddress());
                    Thread handler = new Thread(new HubConnectionHandler(client, monitoringService));
                    handler.setDaemon(true);
                    handler.setName("hub-conn-" + client.getPort());
                    handler.start();
                }
            } catch (Exception e) {
                log.error("Hub TCP server error: {}", e.getMessage(), e);
            }
        }, "hub-tcp-server");
        serverThread.setDaemon(true);
        serverThread.start();
    }
}
