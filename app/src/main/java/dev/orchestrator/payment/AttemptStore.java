package dev.orchestrator.payment;

import dev.orchestrator.rail.Attempt;
import dev.orchestrator.rail.RailName;
import dev.orchestrator.rail.RailResult;
import dev.orchestrator.rail.SettlementRail;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/** Every state change of an attempt. Each method is one short transaction with no network call in it. */
@Repository
public class AttemptStore {
    private static final Set<String> RETRYABLE = Set.of("PROCESSOR_UNAVAILABLE", "INSUFFICIENT_LIQUIDITY");

    private record Closed(UUID paymentId, RailName rail, int attemptNo, Long unknownMs) {}
    private record PaymentRail(UUID merchantId, RailName preferredRail) {}

    private final JdbcClient db;
    private final SettlementService settlement;
    private final PaymentMetrics metrics;

    AttemptStore(JdbcClient db, SettlementService settlement, PaymentMetrics metrics) {
        this.db = db;
        this.settlement = settlement;
        this.metrics = metrics;
    }

    Attempt find(UUID attemptId) {
        return findOptional(attemptId).orElseThrow();
    }

    Optional<Attempt> findOptional(UUID attemptId) {
        return db.sql("""
                SELECT a.id, a.payment_id, p.merchant_id, p.amount_minor, a.rail, a.attempt_no, a.status,
                       a.nonce, a.signed_tx, a.tx_hash
                FROM payment_attempts a JOIN payments p ON p.id = a.payment_id WHERE a.id = ?""")
                .param(attemptId).query(Attempt.class).optional();
    }

    /** Creates attempt #1. Only one caller can win, because only one can move the payment out of RESERVED. */
    @Transactional
    public Optional<UUID> start(UUID paymentId, List<SettlementRail> rails) {
        var payment = db.sql("""
                UPDATE payments SET status = 'PROCESSING', updated_at = now()
                WHERE id = ? AND status = 'RESERVED' RETURNING merchant_id, preferred_rail""")
                .param(paymentId).query(PaymentRail.class).optional();
        return payment.map(p -> {
            RailName rail = rails.stream()
                    .filter(r -> r.name() == p.preferredRail() && r.supports(p.merchantId()))
                    .map(SettlementRail::name).findFirst().orElse(RailName.CARD);
            return insert(paymentId, rail, 1);
        });
    }

    /** PENDING to SUBMITTED, recording what is about to be sent. Rolls back entirely if someone else got here. */
    @Transactional
    public void markSubmitted(UUID attemptId, Supplier<SettlementRail.Prepared> prepared) {
        var p = prepared.get();
        int updated = db.sql("""
                UPDATE payment_attempts
                SET status = 'SUBMITTED', rail_reference = ?, nonce = ?, signed_tx = ?, tx_hash = ?, updated_at = now()
                WHERE id = ? AND status = 'PENDING'""")
                .params(p.reference(), p.nonce(), p.signedTx(), p.txHash(), attemptId).update();
        if (updated == 0) {
            throw new IllegalStateException("Attempt " + attemptId + " is no longer PENDING");
        }
    }

    /**
     * The only code that moves an attempt out of SUBMITTED or UNKNOWN. Settlement or failover happens in the
     * same transaction, so a crash cannot leave a finished attempt on an unfinished payment.
     * Returns the next attempt to run, if this result caused a failover.
     */
    @Transactional
    public Optional<UUID> record(UUID attemptId, RailResult result, List<SettlementRail> rails) {
        if (result.status() == RailResult.Status.UNKNOWN) {
            db.sql("""
                    UPDATE payment_attempts SET status = 'UNKNOWN', unknown_at = now(), updated_at = now()
                    WHERE id = ? AND status = 'SUBMITTED'""").param(attemptId).update();
            return Optional.empty();
        }
        var closed = db.sql("""
                UPDATE payment_attempts
                SET status = ?, failure_code = ?, rail_reference = coalesce(?, rail_reference), updated_at = now()
                WHERE id = ? AND status IN ('SUBMITTED', 'UNKNOWN')
                RETURNING payment_id, rail, attempt_no,
                          (extract(epoch FROM now() - unknown_at) * 1000)::bigint AS unknown_ms""")
                .params(result.status().name(), result.failureCode(), result.reference(), attemptId)
                .query(Closed.class).optional();
        if (closed.isEmpty()) {
            return Optional.empty(); // already resolved by someone else
        }
        var attempt = closed.get();
        if (attempt.unknownMs() != null) {
            metrics.unknownResolved(attempt.unknownMs());
        }
        if (result.status() == RailResult.Status.SUCCEEDED) {
            settlement.succeed(attempt.paymentId(), attempt.rail().name());
            return Optional.empty();
        }
        if (attempt.attemptNo() == 1 && RETRYABLE.contains(result.failureCode())) {
            UUID merchant = db.sql("SELECT merchant_id FROM payments WHERE id = ?")
                    .param(attempt.paymentId()).query(UUID.class).single();
            var other = rails.stream()
                    .filter(r -> r.name() != attempt.rail() && r.supports(merchant)).findFirst();
            if (other.isPresent()) {
                metrics.failover(attempt.rail(), other.get().name());
                return Optional.of(insert(attempt.paymentId(), other.get().name(), 2));
            }
        }
        settlement.fail(attempt.paymentId());
        return Optional.empty();
    }

    /** Leases open attempts that have been quiet for a while. SKIP LOCKED keeps instances apart. */
    @Transactional
    public List<UUID> claimStale(Duration age) {
        return db.sql("""
                UPDATE payment_attempts SET updated_at = now() WHERE id IN (
                    SELECT id FROM payment_attempts
                    WHERE status IN ('PENDING', 'SUBMITTED', 'UNKNOWN')
                      AND updated_at <= now() - ? * interval '1 millisecond'
                    ORDER BY updated_at LIMIT 100 FOR UPDATE SKIP LOCKED)
                RETURNING id""")
                .param(age.toMillis()).query(UUID.class).list();
    }

    /** Payments that were committed but never got an attempt (the process died in between). */
    List<UUID> unstarted(Duration age) {
        return db.sql("""
                SELECT id FROM payments WHERE status = 'RESERVED'
                AND updated_at <= now() - ? * interval '1 millisecond' ORDER BY updated_at LIMIT 100""")
                .param(age.toMillis()).query(UUID.class).list();
    }

    private UUID insert(UUID paymentId, RailName rail, int number) {
        UUID id = UUID.randomUUID();
        db.sql("""
                INSERT INTO payment_attempts (id, payment_id, rail, attempt_no, status)
                VALUES (?, ?, ?, ?, 'PENDING')""").params(id, paymentId, rail.name(), number).update();
        return id;
    }
}
