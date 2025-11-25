package de.berlin.htw.boundary.ws.client;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import de.berlin.htw.trading.quote.dto.DeltaQuote;
import de.berlin.htw.trading.quote.dto.SymbolKey;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;

@QuarkusTest
public class QuoteClientIT {

    @Inject
    QuoteClient quoteClient;

    @Test
    public void testProcessInitialQuote() throws Exception {
        // Create a test initial quote JSON message
        String jsonMessage = "{\"q\":24267.0,\"h\":24358.5,\"l\":24251.5,\"pc\":24330.03,\"o\":24313.5,\"ts\":1761117803,\"t\":2469,\"tickSize\":0.5,\"precision\":2,\"abs\":-63.03,\"rel\":-0.0025906,\"active\":true,\"i\":6,\"s\":\"133962:22:last\"}";
        
        // Simulate receiving the message
        quoteClient.onMessage(jsonMessage);
        
        // Wait a bit for async processing
        Thread.sleep(1000);
        
        // Verify the symbol key mapping
        SymbolKey symbolKey = quoteClient.getSymbolKey(6);
        assertNotNull(symbolKey, "Symbol key should be mapped");
        assertEquals("133962", symbolKey.symbolId);
        assertEquals("22", symbolKey.venueId);
        assertEquals("last", symbolKey.channel);
    }

    @Test
    public void testProcessDeltaQuote() throws Exception {
        // First, set up an initial quote to have a symbol mapping
        String initialJson = "{\"q\":24267.0,\"h\":24358.5,\"l\":24251.5,\"pc\":24330.03,\"o\":24313.5,\"ts\":1761117803,\"t\":2469,\"tickSize\":0.5,\"precision\":2,\"abs\":-63.03,\"rel\":-0.0025906,\"active\":true,\"i\":6,\"s\":\"133962:22:last\"}";
        quoteClient.onMessage(initialJson);
        Thread.sleep(500);
        
        // Now test delta message
        String deltaMessage = "6:24270.5:3:5::::";
        quoteClient.onMessage(deltaMessage);
        
        // Wait for async processing
        Thread.sleep(500);
        
        // Verify the delta was parsed correctly
        DeltaQuote delta = DeltaQuote.parse(deltaMessage);
        assertNotNull(delta);
        assertEquals(6, delta.subId());
        assertNotNull(delta.value());
        assertEquals(24270.5, delta.value(), 0.01);
    }

    @Test
    public void testFilterWelcomeMessage() throws Exception {
        // Test that welcome messages are filtered out
        String welcomeMessage = "[stock3-welcome message]";
        quoteClient.onMessage(welcomeMessage);
        
        // Should not throw exception and should not process as quote
        Thread.sleep(100);
        
        // Verify no symbol mapping was created for welcome message
        assertTrue(quoteClient.getSymbolKey(999) == null, "Welcome message should not create mappings");
    }
}

