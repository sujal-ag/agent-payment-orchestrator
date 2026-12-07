package dev.orchestrator;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1")
class PaymentController {

    /** Jackson is configured to refuse a decimal amount. */
    record CreateRequest(
            @NotNull UUID merchantId,
            @NotNull @Positive Long amountMinor) {}

    record Budget(long limitMinor, long spentMinor, long reservedMinor, long availableMinor) {}

    private final PaymentService payments;
    private final AgentAuth auth;
    private final JdbcClient db;

    PaymentController(PaymentService payments, AgentAuth auth, JdbcClient db) {
        this.payments = payments;
        this.auth = auth;
        this.db = db;
    }

    @PostMapping("/payments")
    ResponseEntity<Payment> create(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestHeader(value = "Idempotency-Key", required = false) String key,
            @Valid @RequestBody CreateRequest body) {
        var result = payments.create(auth.agentId(authorization), body.merchantId(), body.amountMinor(), key);
        return ResponseEntity.status(result.replayed() ? HttpStatus.OK : HttpStatus.CREATED).body(result.payment());
    }

    @GetMapping("/payments/{id}")
    Payment get(@RequestHeader(value = "Authorization", required = false) String authorization,
            @PathVariable UUID id) {
        return payments.get(auth.agentId(authorization), id);
    }

    @GetMapping("/budget")
    Budget budget(@RequestHeader(value = "Authorization", required = false) String authorization) {
        return db.sql("""
                SELECT budget_limit_minor AS limit_minor, spent_minor, reserved_minor,
                       budget_limit_minor - spent_minor - reserved_minor AS available_minor
                FROM agents WHERE id = ?""")
                .param(auth.agentId(authorization)).query(Budget.class).single();
    }
}
