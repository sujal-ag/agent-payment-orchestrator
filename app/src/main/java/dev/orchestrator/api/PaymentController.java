package dev.orchestrator.api;

import dev.orchestrator.payment.Budget;
import dev.orchestrator.payment.Orchestrator;
import dev.orchestrator.payment.Payment;
import dev.orchestrator.payment.PaymentService;
import dev.orchestrator.payment.PaymentView;
import dev.orchestrator.rail.RailName;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1")
public class PaymentController {

    /** Jackson is configured to refuse a decimal amount. */
    record CreateRequest(
            @NotNull UUID merchantId,
            @NotNull @Positive Long amountMinor,
            RailName preferredRail) {}

    private final Orchestrator orchestrator;
    private final PaymentService payments;
    private final AgentAuth auth;

    PaymentController(Orchestrator orchestrator, PaymentService payments, AgentAuth auth) {
        this.orchestrator = orchestrator;
        this.payments = payments;
        this.auth = auth;
    }

    @PostMapping("/payments")
    ResponseEntity<Payment> create(
            @RequestHeader(value = "Authorization", required = false) String authorization,
            @RequestHeader(value = "Idempotency-Key", required = false) String key,
            @Valid @RequestBody CreateRequest body) {
        var result = orchestrator.pay(auth.agentId(authorization), body.merchantId(), body.amountMinor(), key,
                body.preferredRail());
        return ResponseEntity.status(result.replayed() ? HttpStatus.OK : HttpStatus.CREATED).body(result.payment());
    }

    @GetMapping("/payments/{id}")
    PaymentView get(@RequestHeader(value = "Authorization", required = false) String authorization,
            @PathVariable UUID id) {
        return payments.get(auth.agentId(authorization), id);
    }

    @GetMapping("/budget")
    Budget budget(@RequestHeader(value = "Authorization", required = false) String authorization) {
        return payments.budget(auth.agentId(authorization));
    }
}
