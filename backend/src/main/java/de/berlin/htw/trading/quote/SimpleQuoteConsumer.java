package de.berlin.htw.trading.quote;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

import org.jboss.logging.Logger;

import de.berlin.htw.trading.consumer.AbstractReplayingConsumer;
import de.berlin.htw.trading.events.QuoteEvent;
import de.berlin.htw.trading.marketdata.IMarketDataBuffer;
import de.berlin.htw.trading.marketdata.IMarketDataBuffer.ChangeRecord;
import de.berlin.htw.trading.marketdata.IMarketDataBuffer.Snapshot;
import de.berlin.htw.trading.quote.dto.Quote;
import de.berlin.htw.trading.quote.dto.SymbolKey;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Event;
import jakarta.inject.Inject;

@ApplicationScoped
public class SimpleQuoteConsumer extends AbstractReplayingConsumer {

    private final Duration retention = Duration.ofHours(1);

    private final Map<SymbolKey, Deque<Quote>> series = new ConcurrentHashMap<>();

    private final Map<SymbolKey, Quote> last = new ConcurrentHashMap<>();

    @Inject
    private Logger logger;

    @Inject
    private Event<QuoteEvent> quoteEvent;

    @Override
    protected Duration initialSnapshotWindow() {
        return Duration.ofMinutes(30);
    }

    @Override
    protected void rebuildFromSnapshot(Snapshot snapshot) {
        series.clear();
        last.clear();
        for (var entry : snapshot.windowPerSymbol().entrySet()) {
            SymbolKey symbolKey = entry.getKey();
            List<Quote> quotes = entry.getValue();
            series.put(symbolKey, new ConcurrentLinkedDeque<>(quotes));
            if (!quotes.isEmpty()) {
                last.put(symbolKey, quotes.get(quotes.size() - 1));
            }
            quoteEvent.fireAsync(new QuoteEvent(symbolKey));
        }
    }

    @Override
    protected void applyChanges(List<ChangeRecord> changes) {
        Set<SymbolKey> updatedKeys = ConcurrentHashMap.newKeySet();
        long minStart = (System.currentTimeMillis() / 1000) - retention.getSeconds();

        for (var changeRecord : changes) {
            var quoteChange = (IMarketDataBuffer.QuoteChange) changeRecord;
            SymbolKey symbolKey = quoteChange.key();
            Quote quote = quoteChange.quote();

            // Add quote to series
            Deque<Quote> quoteDeque = series.computeIfAbsent(symbolKey, key -> new ConcurrentLinkedDeque<>());
            quoteDeque.addLast(quote);

            // Update last known quote
            last.put(symbolKey, quote);

            // Evict old quotes
            while (!quoteDeque.isEmpty() && quoteDeque.peekFirst().tsUnixSec() < minStart) {
                quoteDeque.pollFirst();
            }
            if (quoteDeque.isEmpty()) {
                series.remove(symbolKey);
            }

            updatedKeys.add(symbolKey);
        }

        for (var symbolKey : updatedKeys) {
            quoteEvent.fireAsync(new QuoteEvent(symbolKey));
        }
    }

    public List<Quote> getQuotes(SymbolKey symbolKey, Duration window) {
        Deque<Quote> quoteDeque = series.get(symbolKey);
        if (quoteDeque == null || quoteDeque.isEmpty()) {
            return new ArrayList<>();
        }

        long minTimestamp = (System.currentTimeMillis() / 1000) - window.getSeconds();
        List<Quote> result = new ArrayList<>();
        
        for (Quote quote : quoteDeque) {
            if (quote.tsUnixSec() >= minTimestamp) {
                result.add(quote);
            }
        }
        
        return result;
    }

    public Quote getLast(SymbolKey symbolKey) {
        Deque<Quote> quoteDeque = series.get(symbolKey);
        return (quoteDeque == null || quoteDeque.isEmpty()) ? null : quoteDeque.peekLast();
    }

    public Quote getLastKnown(SymbolKey key) {
        return last.get(key);
    }
}
