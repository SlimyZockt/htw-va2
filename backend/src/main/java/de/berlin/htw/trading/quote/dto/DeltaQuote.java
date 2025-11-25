package de.berlin.htw.trading.quote.dto;

import static de.berlin.htw.util.ParsingHelper.tryD;
import static de.berlin.htw.util.ParsingHelper.tryInt;
import static de.berlin.htw.util.ParsingHelper.tryL;

public record DeltaQuote(
        int subId,
        Double value,
        Long secSinceLastMessage,
        Long tickDelta,
        Double newHigh,
        Double newLow,
        Double vDelta,
        Double tvAbs) {
    public static DeltaQuote parse(String frame) {
        if (frame == null || frame.trim().isEmpty()) {
            return null;
        }
        String[] parts = frame.split(":", -1);
        if (parts.length == 0) {
            return null;
        }
        Integer subscriptionId = tryInt(parts[0]);
        if (subscriptionId == null) {
            return null;
        }
        return new DeltaQuote(
                subscriptionId,
                tryD(parts, 1),
                tryL(parts, 2),
                tryL(parts, 3),
                tryD(parts, 4),
                tryD(parts, 5),
                tryD(parts, 6),
                tryD(parts, 7));
    }

}
