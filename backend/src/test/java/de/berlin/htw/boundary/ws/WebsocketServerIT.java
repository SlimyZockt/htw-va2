package de.berlin.htw.boundary.ws;

import static org.junit.jupiter.api.Assertions.*;

import java.net.URI;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;

import io.quarkus.test.junit.QuarkusTest;
import jakarta.websocket.ClientEndpoint;
import jakarta.websocket.ContainerProvider;
import jakarta.websocket.OnMessage;
import jakarta.websocket.OnOpen;
import jakarta.websocket.Session;
import jakarta.websocket.WebSocketContainer;

@QuarkusTest
public class WebsocketServerIT {

    private static final String WS_URL = "ws://localhost:8080/quotes";

    @Test
    public void testWebSocketConnection() throws Exception {
        CountDownLatch openLatch = new CountDownLatch(1);
        TestClientEndpoint client = new TestClientEndpoint(openLatch);

        WebSocketContainer container = ContainerProvider.getWebSocketContainer();
        Session session = container.connectToServer(client, URI.create(WS_URL));

        assertTrue(openLatch.await(5, TimeUnit.SECONDS), "Connection should be established");
        assertTrue(session.isOpen(), "Session should be open");
        
        session.close();
    }

    @Test
    public void testPingPong() throws Exception {
        CountDownLatch openLatch = new CountDownLatch(1);
        CountDownLatch pongLatch = new CountDownLatch(1);
        TestClientEndpoint client = new TestClientEndpoint(openLatch, pongLatch);

        WebSocketContainer container = ContainerProvider.getWebSocketContainer();
        Session session = container.connectToServer(client, URI.create(WS_URL));

        assertTrue(openLatch.await(5, TimeUnit.SECONDS), "Connection should be established");

        // Send ping message
        String pingMessage = "{\"type\":\"ping\"}";
        session.getBasicRemote().sendText(pingMessage);

        assertTrue(pongLatch.await(5, TimeUnit.SECONDS), "Should receive pong message");
        
        session.close();
    }

    @Test
    public void testSubscribeMessage() throws Exception {
        CountDownLatch openLatch = new CountDownLatch(1);
        CountDownLatch responseLatch = new CountDownLatch(2); // Expect candles and quotes responses
        TestClientEndpoint client = new TestClientEndpoint(openLatch, null, responseLatch);

        WebSocketContainer container = ContainerProvider.getWebSocketContainer();
        Session session = container.connectToServer(client, URI.create(WS_URL));

        assertTrue(openLatch.await(5, TimeUnit.SECONDS), "Connection should be established");

        // Send subscribe message
        String subscribeMessage = "{\"action\":\"subscribe\",\"symbolId\":\"133962\",\"venueId\":\"22\",\"channel\":\"last\",\"window\":3600}";
        session.getBasicRemote().sendText(subscribeMessage);

        assertTrue(responseLatch.await(10, TimeUnit.SECONDS), "Should receive candles and quotes responses");
        
        session.close();
    }

    @ClientEndpoint
    public static class TestClientEndpoint {
        private final CountDownLatch openLatch;
        private final CountDownLatch pongLatch;
        private final CountDownLatch responseLatch;

        public TestClientEndpoint(CountDownLatch openLatch) {
            this(openLatch, null, null);
        }

        public TestClientEndpoint(CountDownLatch openLatch, CountDownLatch pongLatch) {
            this(openLatch, pongLatch, null);
        }

        public TestClientEndpoint(CountDownLatch openLatch, CountDownLatch pongLatch, CountDownLatch responseLatch) {
            this.openLatch = openLatch;
            this.pongLatch = pongLatch;
            this.responseLatch = responseLatch;
        }

        @OnOpen
        public void onOpen(Session session) {
            if (openLatch != null) {
                openLatch.countDown();
            }
        }

        @OnMessage
        public void onMessage(String message) {
            if (message.contains("\"type\":\"pong\"")) {
                if (pongLatch != null) {
                    pongLatch.countDown();
                }
            } else if (message.contains("\"type\":\"candles\"") || message.contains("\"type\":\"quotes\"")) {
                if (responseLatch != null) {
                    responseLatch.countDown();
                }
            }
        }
    }
}

