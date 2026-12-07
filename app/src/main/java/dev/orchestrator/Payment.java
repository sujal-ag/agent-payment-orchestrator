package dev.orchestrator;

import java.util.UUID;

public record Payment(UUID id, UUID agentId, UUID merchantId, long amountMinor, String currency, String status) {}
