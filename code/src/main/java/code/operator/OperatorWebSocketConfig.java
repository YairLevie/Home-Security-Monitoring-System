package code.operator;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.server.ServerHttpRequest;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.web.socket.WebSocketExtension;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import org.springframework.web.socket.server.HandshakeInterceptor;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Registers the operator WebSocket endpoint at /api/v1/operator/{operatorId}/ws.
 * A handshake interceptor extracts operatorId from the URI path and stores it
 * as a session attribute so OperatorWebSocketHandler can access it without
 * parsing URIs repeatedly.
 */
@Configuration
@EnableWebSocket
public class OperatorWebSocketConfig implements WebSocketConfigurer {

    @Autowired
    private OperatorWebSocketHandler handler;

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        // Reject permessage-deflate and other extensions so frames are never compressed.
        DefaultHandshakeHandler noExtensionsHandler = new DefaultHandshakeHandler() {
            @Override
            protected List<WebSocketExtension> filterRequestedExtensions(
                    ServerHttpRequest request,
                    List<WebSocketExtension> requestedExtensions,
                    List<WebSocketExtension> supportedExtensions) {
                return Collections.emptyList();
            }
        };

        registry.addHandler(handler, "/api/v1/operator/*/ws")
                .addInterceptors(new OperatorIdInterceptor())
                .setHandshakeHandler(noExtensionsHandler)
                .setAllowedOrigins("*");
    }

    /** Extracts operatorId from the URI path segment before the /ws suffix. */
    static class OperatorIdInterceptor implements HandshakeInterceptor {

        @Override
        public boolean beforeHandshake(ServerHttpRequest request, ServerHttpResponse response,
                                       WebSocketHandler wsHandler, Map<String, Object> attributes) {
            String path = request.getURI().getPath();
            // path = /api/v1/operator/{operatorId}/ws
            String[] parts = path.split("/");
            // parts: ["", "api", "v1", "operator", "<operatorId>", "ws"]
            if (parts.length >= 6) {
                attributes.put("operatorId", parts[4]);
            }
            return true;
        }

        @Override
        public void afterHandshake(ServerHttpRequest request, ServerHttpResponse response,
                                   WebSocketHandler wsHandler, Exception exception) {}
    }
}
