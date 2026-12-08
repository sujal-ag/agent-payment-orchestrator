package dev.orchestrator.payment;

import dev.orchestrator.rail.RailName;
import java.util.List;
import java.util.UUID;

public record PaymentView(UUID id, UUID merchantId, long amountMinor, String currency, String status, RailName rail,
        List<AttemptSummary> attempts) {
    public record AttemptSummary(int attemptNo, RailName rail, String status, String failureCode, String reference) {}
}
