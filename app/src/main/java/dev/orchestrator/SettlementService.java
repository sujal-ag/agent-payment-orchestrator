package dev.orchestrator;

import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Moves a payment to its final state. Safe to call twice: the second call does nothing. */
@Service
public class SettlementService {

    private record Open(UUID agentId, UUID merchantId, long amountMinor) {}

    private final JdbcClient db;

    SettlementService(JdbcClient db) {
        this.db = db;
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
        return true;
    }

    private Open close(UUID paymentId, String status) {
        return db.sql("""
                UPDATE payments SET status = ?, updated_at = now()
                WHERE id = ? AND status IN ('RESERVED', 'PROCESSING')
                RETURNING agent_id, merchant_id, amount_minor""")
                .params(status, paymentId).query(Open.class).optional().orElse(null);
    }

    private void entry(UUID txn, UUID paymentId, String account, String direction, long amount) {
        db.sql("""
                INSERT INTO ledger_entries (txn_id, payment_id, account, direction, amount_minor)
                VALUES (?, ?, ?, ?, ?)""")
                .params(txn, paymentId, account, direction, amount).update();
    }
}
