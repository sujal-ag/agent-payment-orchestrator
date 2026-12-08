package dev.orchestrator.payment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Moves a payment to its final state. Safe to call twice: the second call does nothing. */
@Service
public class SettlementService {

    private record Open(UUID agentId, UUID merchantId, long amountMinor) {}

    private final JdbcClient db;
    private final ObjectMapper json;
    private final PaymentMetrics metrics;

    SettlementService(JdbcClient db, ObjectMapper json, PaymentMetrics metrics) {
        this.db = db;
        this.json = json;
        this.metrics = metrics;
    }

    @Transactional
    public boolean succeed(UUID paymentId, String rail) {
        var closed = close(paymentId, "SUCCEEDED");
        if (closed == null) {
            return false;
        }
        db.sql("""
                UPDATE agents SET reserved_minor = reserved_minor - ?, spent_minor = spent_minor + ?
                WHERE id = ?""")
                .params(closed.amountMinor(), closed.amountMinor(), closed.agentId()).update();

        UUID txn = UUID.randomUUID();
        String clearing = "rail_clearing:" + rail;
        entry(txn, paymentId, "agent_budget:" + closed.agentId(), "DEBIT", closed.amountMinor());
        entry(txn, paymentId, clearing, "CREDIT", closed.amountMinor());
        entry(txn, paymentId, clearing, "DEBIT", closed.amountMinor());
        entry(txn, paymentId, "merchant_payable:" + closed.merchantId(), "CREDIT", closed.amountMinor());
        event("payment.succeeded", paymentId, closed, rail);
        metrics.finalized("SUCCEEDED", rail);
        return true;
    }

    @Transactional
    public boolean fail(UUID paymentId) {
        var closed = close(paymentId, "FAILED");
        if (closed == null) {
            return false;
        }
        db.sql("UPDATE agents SET reserved_minor = reserved_minor - ? WHERE id = ?")
                .params(closed.amountMinor(), closed.agentId()).update();
        String rail = db.sql("SELECT rail FROM payment_attempts WHERE payment_id = ? ORDER BY attempt_no DESC LIMIT 1")
                .param(paymentId).query(String.class).optional().orElse(null);
        event("payment.failed", paymentId, closed, rail);
        metrics.finalized("FAILED", rail);
        return true;
    }

    private Open close(UUID paymentId, String status) {
        return db.sql("""
                UPDATE payments SET status = ?, updated_at = now()
                WHERE id = ? AND status IN ('RESERVED', 'PROCESSING')
                RETURNING agent_id, merchant_id, amount_minor""")
                .params(status, paymentId).query(Open.class).optional().orElse(null);
    }

    /** Committed with the result it describes, so a merchant is told about every result exactly when it exists. */
    private void event(String type, UUID paymentId, Open closed, String rail) {
        UUID id = UUID.randomUUID();
        var data = new LinkedHashMap<String, Object>();
        data.put("payment_id", paymentId);
        data.put("amount_minor", closed.amountMinor());
        data.put("currency", "USD");
        data.put("rail", rail);
        var event = new LinkedHashMap<String, Object>();
        event.put("id", id);
        event.put("type", type);
        event.put("created_at", Instant.now().toString());
        event.put("data", data);
        try {
            db.sql("""
                    INSERT INTO outbox_events (id, event_type, merchant_id, payload_json, status)
                    SELECT ?, ?, id, ?::jsonb, 'PENDING' FROM merchants WHERE id = ? AND webhook_url IS NOT NULL""")
                    .params(id, type, json.writeValueAsString(event), closed.merchantId()).update();
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private void entry(UUID txn, UUID paymentId, String account, String direction, long amount) {
        db.sql("""
                INSERT INTO ledger_entries (txn_id, payment_id, account, direction, amount_minor)
                VALUES (?, ?, ?, ?, ?)""")
                .params(txn, paymentId, account, direction, amount).update();
    }
}
