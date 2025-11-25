package de.berlin.htw.boundary.ws.client;

import java.net.URI;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.jboss.logging.Logger;

import de.berlin.htw.boundary.ws.dto.SubEvent;
import de.berlin.htw.boundary.ws.dto.UnsubEvent;
import de.berlin.htw.trading.quote.dto.SymbolKey;
import io.quarkus.runtime.Startup;
import jakarta.annotation.PostConstruct;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import jakarta.websocket.ContainerProvider;
import jakarta.websocket.Session;
import jakarta.websocket.WebSocketContainer;

@Startup
@ApplicationScoped
public class QuoteController {

    private Session session;
    private Set<SymbolKey> subscriptions = ConcurrentHashMap.newKeySet();

    @Inject
    Logger logger;

    @Inject
    QuoteClient quoteClient;

    @PostConstruct
    public void start() {
        logger.info("Starting QuoteController...");
        try {
            WebSocketContainer container = ContainerProvider.getWebSocketContainer();
            URI uri = URI.create("wss://quotepush.stock3.com/delta");
            this.session = container.connectToServer(quoteClient, uri);
            logger.info("Connected to Stock3 WebSocket service");
        } catch (Exception exception) {
            logger.error("Failed to start QuoteController.", exception);
            System.exit(1);
        }

        logger.info("QuoteController started.");
    }

    protected void subscribe(@Observes SubEvent event) {
        if (this.subscriptions.add(event.key())) {
            logger.infof("Subscribing to quotes for %s", event.key());
            this.session.getAsyncRemote().sendText(event.toMessage());
        } else {
            logger.infof("Already subscribed to quotes for %s", event.key());
        }

    }

    protected void unsubscribe(@Observes UnsubEvent event) {
        if (this.subscriptions.remove(event.key())) {
            logger.infof("Unsubscribing from quotes for %s", event.key());
            this.session.getAsyncRemote().sendText(event.toMessage());
        } else {
            logger.infof("Not subscribed to quotes for %s", event.key());
        }
    }
}
