package dev.mockprocessor;

/** All rates are probabilities from 0 to 1. The default is a perfectly healthy processor. */
public record Faults(
        long latencyMs,
        double declineRate,
        double unavailableRate,    // 503 PROCESSOR_UNAVAILABLE: guaranteed nothing was charged
        double errorRate,          // 500: the charge may or may not have been applied
        double timeoutRate,        // answer arrives late, the charge is applied late too
        double lostResponseRate,   // charge applied at once, answer held until the caller gives up
        double duplicateWebhookRate,
        double missingWebhookRate,
        long webhookDelayMs,
        long hangMs) {             // how long a "timeout" or "lost response" holds the request

    static final Faults NONE = new Faults(0, 0, 0, 0, 0, 0, 0, 0, 0, 5000);
}
