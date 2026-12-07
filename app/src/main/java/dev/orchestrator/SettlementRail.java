package dev.orchestrator;

import java.util.UUID;
import java.util.function.Supplier;

public interface SettlementRail {
    /** What must be on record before anything is sent. */
    record Prepared(String reference, Long nonce, String signedTx, String txHash) {}

    RailName name();

    boolean supports(UUID merchantId);

    /**
     * May use the network now. The returned supplier runs inside the DB transaction that marks the attempt
     * SUBMITTED, so it must not.
     */
    Supplier<Prepared> prepare(Attempt attempt);

    RailResult submit(Attempt attempt);   // may return UNKNOWN

    RailResult lookup(Attempt attempt);   // asks the rail what actually happened
}
