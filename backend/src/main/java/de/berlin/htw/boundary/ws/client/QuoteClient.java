package de.berlin.htw.boundary.ws.client;

import jakarta.enterprise.event.Event;
import jakarta.inject.Inject;
import jakarta.websocket.ClientEndpoint;
import jakarta.websocket.OnClose;
import jakarta.websocket.OnError;
import jakarta.websocket.OnMessage;
import jakarta.websocket.OnOpen;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.jboss.logging.Logger;
import com.fasterxml.jackson.databind.ObjectMapper;
import de.berlin.htw.trading.events.InitialQuoteEvent;
import de.berlin.htw.trading.events.QuoteDeltaEvent;
import de.berlin.htw.trading.quote.dto.DeltaQuote;
import de.berlin.htw.trading.quote.dto.Quote;
import de.berlin.htw.trading.quote.dto.SymbolKey;
import jakarta.enterprise.context.ApplicationScoped;

@ClientEndpoint
@ApplicationScoped
public class QuoteClient {

    @Inject
    Logger logger;

    @Inject
    private Event<InitialQuoteEvent> quoteEvent;

    @Inject
    private Event<QuoteDeltaEvent> quoteDeltaEvent;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Map<Integer, SymbolKey> subMap = new ConcurrentHashMap<>();

    @OnOpen
    public void onOpen() {
        logger.info("Connected to Stock3 WebSocket service");
    }

    @OnClose
    public void onClose() {
        logger.warn("Disconnected from Stock3 WebSocket service");
        subMap.clear();
    }

    @OnError
    public void onError(Throwable throwable) {
        logger.errorv(throwable, "Error in Stock3 WebSocket client");
    }

    @OnMessage
    public void onMessage(String message) {
        try {
            // Filter out welcome messages (can start with UUID or contain [stock3-)
            if (message == null || message.trim().isEmpty()) {
                return;
            }
            if (message.contains("[stock3-") || message.contains("stock3-Quotepush")) {
                logger.infov("Received welcome message: {0}", message);
                return;
            }

            // Check if it's a JSON message (initial quote) or delta message
            String trimmedMessage = message.trim();
            if (trimmedMessage.startsWith("{")) {
                // Initial quote message in JSON format
                @SuppressWarnings("unchecked")
                Map<String, Object> json = MAPPER.readValue(message, Map.class);
                processInitialQuote(json);
            } else if (trimmedMessage.contains(":")) {
                // Delta message in format: "22:49032.7196395:3:::::"
                DeltaQuote deltaQuote = DeltaQuote.parse(message);
                if (deltaQuote != null && deltaQuote.subId() > 0) {
                    quoteDeltaEvent.fireAsync(new QuoteDeltaEvent(deltaQuote));
                }
            } else {
                logger.debugv("Ignoring unknown message format: {0}", message);
            }
        } catch (Exception exception) {
            logger.errorv(exception, "Error processing message from Stock3: {0}", message);
        }
    }

    private void processInitialQuote(Map<String, Object> json) {
        try {
            Integer subscriptionId = (Integer) json.get("i");
            String symbolString = (String) json.get("s");
            
            if (subscriptionId == null || symbolString == null) {
                logger.warnv("Missing subscriptionId or symbol in initial quote: {0}", json);
                return;
            }

            SymbolKey symbolKey = SymbolKey.fromSub(symbolString);
            subMap.put(subscriptionId, symbolKey);

            Double price = getDouble(json, "q");
            Double high = getDouble(json, "h");
            Double low = getDouble(json, "l");
            Double open = getDouble(json, "o");
            Double prevClose = getDouble(json, "pc");
            Long timestamp = getLong(json, "ts");
            Long tick = getLong(json, "t");
            Double tickSize = getDouble(json, "tickSize");
            Double precision = getDouble(json, "precision");
            Double absoluteChange = getDouble(json, "abs");
            Double relativeChange = getDouble(json, "rel");
            Boolean active = (Boolean) json.get("active");

            if (price == null || timestamp == null) {
                logger.warnv("Missing required fields in initial quote: {0}", json);
                return;
            }

            Quote quote = new Quote(
                symbolKey,
                timestamp,
                price,
                high,
                low,
                open,
                prevClose,
                absoluteChange != null ? absoluteChange : 0.0,
                relativeChange != null ? relativeChange : 0.0,
                tickSize != null ? tickSize : 0.0,
                active != null ? active : false,
                tick != null ? tick : 0L,
                subscriptionId,
                precision
            );

            quoteEvent.fireAsync(new InitialQuoteEvent(quote));
        } catch (Exception exception) {
            logger.errorv(exception, "Error processing initial quote: {0}", json);
        }
    }

    private Double getDouble(Map<String, Object> json, String key) {
        Object value = json.get(key);
        if (value == null) return null;
        if (value instanceof Double) return (Double) value;
        if (value instanceof Number) return ((Number) value).doubleValue();
        return null;
    }

    private Long getLong(Map<String, Object> json, String key) {
        Object value = json.get(key);
        if (value == null) return null;
        if (value instanceof Long) return (Long) value;
        if (value instanceof Number) return ((Number) value).longValue();
        return null;
    }

    public SymbolKey getSymbolKey(int subscriptionId) {
        return subMap.get(subscriptionId);
    }
}
