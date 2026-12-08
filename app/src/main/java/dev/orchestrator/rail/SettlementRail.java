package dev.orchestrator.rail;

import java.util.UUID;
import java.util.function.Supplier;

public interface SettlementRail {
    /** What must be on record before anything is sent. */
    record Prepared(String reference, Long nonce, String signedTx, String txHash) {}

    /** What a rail reports when asked, without changing anything. */
    record Observation(Kind kind, long amountMinor) {
        public enum Kind { SUCCEEDED, FAILED, ABSENT, UNREACHABLE }

        static Observation of(Kind kind) { return new Observation(kind, 0); }
    }

    RailName name();

    boolean supports(UUID merchantId);

    /**
     * May use the network now. The returned supplier runs inside the DB transaction that marks the attempt
     * SUBMITTED, so it must not.
     */
    Supplier<Prepared> prepare(Attempt attempt);

    RailResult submit(Attempt attempt);   // may return UNKNOWN

    RailResult lookup(Attempt attempt);   // asks the rail what actually happened; may resend to find out

    /** Read-only, for reconciliation: never resends, so it is safe on attempts that are already final. */
    Observation inspect(Attempt attempt);
}
