package de.berlin.htw.boundary.ws;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.jboss.logging.Logger;

import de.berlin.htw.boundary.ws.dto.SubEvent;
import de.berlin.htw.boundary.ws.dto.Subscription;
import de.berlin.htw.boundary.ws.dto.UnsubEvent;
import de.berlin.htw.boundary.ws.dto.WsMsgs;
import de.berlin.htw.trading.candle.CandleQuoteConsumer;
import de.berlin.htw.trading.candle.dto.Candle;
import de.berlin.htw.trading.events.CandleEvent;
import de.berlin.htw.trading.events.QuoteEvent;
import de.berlin.htw.trading.quote.SimpleQuoteConsumer;
import de.berlin.htw.trading.quote.dto.SymbolKey;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.event.ObservesAsync;
import jakarta.inject.Inject;
import jakarta.json.bind.Jsonb;
import jakarta.json.bind.JsonbBuilder;
import jakarta.websocket.OnClose;
import jakarta.websocket.OnError;
import jakarta.websocket.OnMessage;
import jakarta.websocket.OnOpen;
import jakarta.websocket.Session;
import jakarta.websocket.server.ServerEndpoint;

@ServerEndpoint("/quotes")
@ApplicationScoped
public class WebsocketServer {

    private final Map<String, Session> sessions = new ConcurrentHashMap<>();

    private final Map<String, Subscription> subs = new ConcurrentHashMap<>();

    private final Jsonb jsonb = JsonbBuilder.create();

    @Inject
    private CandleQuoteConsumer candleQuoteConsumer;

    @Inject
    private SimpleQuoteConsumer simpleQuoteConsumer;

    @Inject
    private Event<SubEvent> subEvent;

    @Inject
    private Event<UnsubEvent> unsubEvent;

    @Inject
    Logger logger;

    @OnOpen
    public void onOpen(Session session) {
        logger.infov("WebSocket session opened: {0}", session.getId());
        sessions.put(session.getId(), session);
        subs.put(session.getId(), new Subscription());
    }

    @OnClose
    public void onClose(Session session) {
        logger.infov("WebSocket session closed: {0}", session.getId());
        sessions.remove(session.getId());
        Subscription subscription = subs.remove(session.getId());
        if (subscription != null) {
            for (SymbolKey key : subscription.windows.keySet()) {
                boolean stillSubscribed = subs.values().stream()
                    .anyMatch(sub -> sub.windows.containsKey(key));
                if (!stillSubscribed) {
                    unsubEvent.fire(new UnsubEvent(key));
                }
            }
        }
    }

    @OnError
    public void onError(Session session, Throwable throwable) {
        logger.errorv(throwable, "WebSocket error for session: {0}", session.getId());
    }

    @OnMessage
    public void onMessage(String message, Session session) {
        try {
            // Check if it's a ping message first
            if (message.contains("\"type\":\"ping\"") || message.trim().equals("ping")) {
                var pong = new WsMsgs.Pong();
                sendJson(session, pong);
                return;
            }
            
            WsMsgs.Sub subscriptionMessage = jsonb.fromJson(message, WsMsgs.Sub.class);
            
            if ("subscribe".equals(subscriptionMessage.action)) {
                subscribe(subscriptionMessage, session);
            } else if ("unsubscribe".equals(subscriptionMessage.action)) {
                unsubscribe(subscriptionMessage, session);
            } else {
                logger.warnv("Unknown message action: {0}", subscriptionMessage.action);
                var errorMsg = Map.of("type", "error", "message", "Unknown action: " + (subscriptionMessage.action != null ? subscriptionMessage.action : "null"));
                sendJson(session, errorMsg);
            }
        } catch (Exception e) {
            logger.errorv(e, "Error processing message: {0}", message);
            var errorMsg = Map.of("type", "error", "message", "Error processing message: " + e.getMessage());
            sendJson(session, errorMsg);
        }
    }

    void unsubscribe(WsMsgs.Sub subscriptionMessage, Session session) {
        SymbolKey key = toKey(subscriptionMessage);
        if (key == null)
            return;
        Subscription sessionSubscription = subs.get(session.getId());
        if (sessionSubscription == null)
            return;
        sessionSubscription.windows.remove(key);
        
        // Check if any other session is still subscribed to this key
        boolean stillSubscribed = subs.values().stream()
            .anyMatch(subscription -> subscription.windows.containsKey(key));
        
        if (!stillSubscribed) {
            unsubEvent.fire(new UnsubEvent(key));
        }
    }

    void subscribe(WsMsgs.Sub subscriptionMessage, Session session) {
        SymbolKey key = toKey(subscriptionMessage);
        if (key == null)
            return;
        subEvent.fire(new SubEvent(key));

        int windowSecs = (subscriptionMessage.window != null && subscriptionMessage.window > 0) ? subscriptionMessage.window : 3600;

        subs.get(session.getId()).windows.put(key, windowSecs);

        var list = candleQuoteConsumer.getCandles(key, Duration.ofSeconds(windowSecs));
        if (list == null || list.isEmpty()) {
            var lastKnownCandle = candleQuoteConsumer.getLastKnownCandle(key);
            if (lastKnownCandle != null) {
                list = List.of(lastKnownCandle);
            } else {
                list = List.of();
            }
        }
        var payload = Map.of("type", "candles", "key", key, "data", list);
        sendJson(session, payload);
        var quoteList = simpleQuoteConsumer.getQuotes(key, Duration.ofSeconds(windowSecs));
        if (quoteList == null || quoteList.isEmpty()) {
            var lastKnownQuote = simpleQuoteConsumer.getLastKnown(key);
            if (lastKnownQuote != null) {
                quoteList = List.of(lastKnownQuote);
            } else {
                quoteList = List.of();
            }
        }
        var quotePayload = Map.of("type", "quotes", "key", key,
                "data", quoteList);
        sendJson(session, quotePayload);
    }

    void onCandleEvent(@ObservesAsync CandleEvent event) {
        SymbolKey key = event.symbolKey();

        Candle candle = candleQuoteConsumer.getLatestCandle(key);
        if (candle == null)
            candle = candleQuoteConsumer.getLastKnownCandle(key);
        if (candle == null)
            return;

        var message = Map.of("type", "candle", "key", key, "data", candle);

        for (var entry : sessions.entrySet()) {
            var sessionId = entry.getKey();
            var session = entry.getValue();
            var subscription = subs.get(sessionId);
            if (subscription == null)
                continue;
            if (subscription.windows.keySet().stream().anyMatch(key::equals)) {
                sendJson(session, message);
            }
        }
    }

    void onQuoteEvent(@ObservesAsync QuoteEvent event) {
        SymbolKey key = event.key();

        var quote = simpleQuoteConsumer.getLast(key);
        if (quote == null)
            quote = simpleQuoteConsumer.getLastKnown(key);
        if (quote == null)
            return;

        var message = Map.of("type", "quote", "key", key, "data", quote);

        for (var entry : sessions.entrySet()) {
            var sessionId = entry.getKey();
            var session = entry.getValue();
            var subscription = subs.get(sessionId);
            if (subscription == null)
                continue;
            if (subscription.windows.keySet().stream().anyMatch(key::equals)) {
                sendJson(session, message);
            }
        }
    }

    private static SymbolKey toKey(WsMsgs.Sub subscriptionMessage) {
        if (subscriptionMessage.venueId == null || subscriptionMessage.symbolId == null)
            return null;
        return new SymbolKey(subscriptionMessage.symbolId, subscriptionMessage.venueId, subscriptionMessage.channel == null ? "last" : subscriptionMessage.channel);
    }

    private void sendJson(Session sessionParameter, Object obj) {
        Session session = sessions.get(sessionParameter.getId());
        if (session == null || !session.isOpen())
            return;
        try {
            String json = jsonb.toJson(obj);
            logger.infov("Sending JSON over WebSocket: {0}", json);
            session.getAsyncRemote().sendText(json);
        } catch (Exception e) {
            logger.errorv(e, "Error sending JSON message");
        }
    }
}
