package dev.orchestrator.rail;

import java.util.UUID;

public record Attempt(UUID id, UUID paymentId, UUID merchantId, long amountMinor, RailName rail, int attemptNo,
        String status, Long nonce, String signedTx, String txHash) {}
