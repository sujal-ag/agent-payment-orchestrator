package dev.orchestrator.payment;

import dev.orchestrator.common.ApiException;
import dev.orchestrator.common.Hashing;
import dev.orchestrator.rail.RailName;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** The one code path for payments. REST and (later) MCP both call this. */
@Service
public class PaymentService {

    public record Created(Payment payment, boolean replayed) {}

    private static final String SELECT_PAYMENT =
            "SELECT id, agent_id, merchant_id, amount_minor, currency, status FROM payments ";

    private final JdbcClient db;

    PaymentService(JdbcClient db) {
        this.db = db;
    }

    /**
     * Records the payment and reserves budget in one transaction.
     * A rejected payment rolls back entirely, so its idempotency key stays unused.
     */
    @Transactional
    public Created create(UUID agentId, UUID merchantId, long amountMinor, String idempotencyKey) {
        return create(agentId, merchantId, amountMinor, idempotencyKey, null);
    }

    @Transactional
    public Created create(UUID agentId, UUID merchantId, long amountMinor, String idempotencyKey,
            RailName preferred) {
        if (amountMinor <= 0) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_AMOUNT", "amount_minor must be positive");
        }
        if (idempotencyKey == null || idempotencyKey.isBlank() || idempotencyKey.length() > 200) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "INVALID_IDEMPOTENCY_KEY",
                    "An idempotency key of 1-200 characters is required");
        }
        String requestHash = Hashing.sha256(merchantId + "|" + amountMinor + "|USD" + (preferred == null ? "" : "|" + preferred));

        var existing = findByKey(agentId, idempotencyKey, requestHash);
        if (existing.isPresent()) {
            return new Created(existing.get(), true);
        }
        if (!exists(merchantId)) {
            throw new ApiException(HttpStatus.NOT_FOUND, "MERCHANT_NOT_FOUND", "No such merchant");
        }

        UUID id = UUID.randomUUID();
        // A concurrent request with the same key blocks here until the first one commits.
        int inserted = db.sql("""
                INSERT INTO payments (id, agent_id, merchant_id, amount_minor, idempotency_key, request_hash, status,
                                      preferred_rail)
                VALUES (?, ?, ?, ?, ?, ?, 'RESERVED', ?)
                ON CONFLICT (agent_id, idempotency_key) DO NOTHING""")
                .params(id, agentId, merchantId, amountMinor, idempotencyKey, requestHash,
                        preferred == null ? null : preferred.name())
                .update();
        if (inserted == 0) {
            return new Created(findByKey(agentId, idempotencyKey, requestHash).orElseThrow(), true);
        }

        // NO KEY UPDATE, not plain FOR UPDATE: the insert above already holds a key-share lock on the
        // agent row (foreign key), so two concurrent payments would deadlock on FOR UPDATE.
        long available = db.sql("""
                SELECT budget_limit_minor - spent_minor - reserved_minor
                FROM agents WHERE id = ? FOR NO KEY UPDATE""")
                .param(agentId).query(Long.class).single();
        if (amountMinor > available) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_ENTITY, "BUDGET_EXCEEDED",
                    "Amount exceeds the remaining budget of " + available);
        }
        db.sql("UPDATE agents SET reserved_minor = reserved_minor + ? WHERE id = ?")
                .params(amountMinor, agentId).update();

        return new Created(new Payment(id, agentId, merchantId, amountMinor, "USD", "RESERVED"), false);
    }

    /** Another agent's payment is reported as not found. */
    public PaymentView get(UUID agentId, UUID paymentId) {
        var payment = db.sql(SELECT_PAYMENT + "WHERE id = ? AND agent_id = ?")
                .params(paymentId, agentId).query(Payment.class).optional()
                .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", "No such payment"));
        var attempts = db.sql("""
                SELECT attempt_no, rail, status, failure_code, rail_reference AS reference
                FROM payment_attempts WHERE payment_id = ? ORDER BY attempt_no""")
                .param(paymentId).query(PaymentView.AttemptSummary.class).list();
        RailName rail = attempts.isEmpty() ? null : attempts.getLast().rail();
        return new PaymentView(payment.id(), payment.merchantId(), payment.amountMinor(), payment.currency(),
                payment.status(), rail, attempts);
    }

    public Budget budget(UUID agentId) {
        return db.sql("""
                SELECT budget_limit_minor AS limit_minor, spent_minor, reserved_minor,
                       budget_limit_minor - spent_minor - reserved_minor AS available_minor
                FROM agents WHERE id = ?""")
                .param(agentId).query(Budget.class).single();
    }

    private boolean exists(UUID merchantId) {
        return db.sql("SELECT count(*) FROM merchants WHERE id = ?").param(merchantId)
                .query(Long.class).single() > 0;
    }

    private Optional<Payment> findByKey(UUID agentId, String key, String requestHash) {
        var found = db.sql("SELECT request_hash FROM payments WHERE agent_id = ? AND idempotency_key = ?")
                .params(agentId, key).query(String.class).optional();
        if (found.isEmpty()) {
            return Optional.empty();
        }
        if (!found.get().equals(requestHash)) {
            throw new ApiException(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT",
                    "This idempotency key was used with a different request");
        }
        return db.sql(SELECT_PAYMENT + "WHERE agent_id = ? AND idempotency_key = ?")
                .params(agentId, key).query(Payment.class).optional();
    }
}
