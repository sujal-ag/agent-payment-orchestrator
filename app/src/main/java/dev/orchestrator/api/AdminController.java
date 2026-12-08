package dev.orchestrator.api;

import dev.orchestrator.account.AccountService;
import dev.orchestrator.common.ApiException;
import dev.orchestrator.reconciliation.Reconciliation;
import dev.orchestrator.webhook.OutboxDispatcher;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.PositiveOrZero;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

/** Dev only: no authentication, so it does not exist unless app.admin.enabled=true. */
@RestController
@RequestMapping("/admin")
@ConditionalOnProperty("app.admin.enabled")
public class AdminController {

    record NewAgent(@NotBlank String name, @PositiveOrZero long budgetLimitMinor) {}
    record NewMerchant(@NotBlank String name, String walletAddress, String webhookUrl) {}

    private final AccountService accounts;
    private final OutboxDispatcher outbox;
    private final Reconciliation reconciliation;

    AdminController(AccountService accounts, OutboxDispatcher outbox, Reconciliation reconciliation) {
        this.accounts = accounts;
        this.outbox = outbox;
        this.reconciliation = reconciliation;
    }

    /** Checks payments finished in the last {@code minutes} against the rails, now. */
    @PostMapping("/reconciliation/realtime")
    Reconciliation.Run reconcileRecent(@RequestParam(defaultValue = "15") long minutes) {
        return reconciliation.realtime(java.time.Duration.ofMinutes(minutes), java.time.Duration.ZERO);
    }

    /** Reconciles one UTC day (default today) against the settlement file and the chain. */
    @PostMapping("/reconciliation/daily")
    Reconciliation.Run reconcileDay(@RequestParam(required = false) java.time.LocalDate date) {
        return reconciliation.daily(date != null ? date : java.time.LocalDate.now(java.time.ZoneOffset.UTC));
    }

    /** The API key is returned once; only its hash is stored. */
    @PostMapping("/agents")
    @ResponseStatus(HttpStatus.CREATED)
    Map<String, Object> agent(@Valid @RequestBody NewAgent body) {
        var agent = accounts.createAgent(body.name(), body.budgetLimitMinor());
        return Map.of("id", agent.id(), "api_key", agent.apiKey());
    }

    /** The webhook signing secret is returned once. */
    @PostMapping("/merchants")
    @ResponseStatus(HttpStatus.CREATED)
    Map<String, Object> merchant(@Valid @RequestBody NewMerchant body) {
        var merchant = accounts.createMerchant(body.name(), body.walletAddress(), body.webhookUrl());
        var result = new java.util.LinkedHashMap<String, Object>();
        result.put("id", merchant.id());
        if (merchant.webhookSecret() != null) {
            result.put("webhook_secret", merchant.webhookSecret());
        }
        return result;
    }

    /** Sends a DEAD event again from the start. */
    @PostMapping("/outbox/{id}/retry")
    Map<String, Object> retry(@PathVariable UUID id) {
        if (!outbox.redrive(id)) {
            throw new ApiException(HttpStatus.NOT_FOUND, "NOT_DEAD", "No dead event with that id");
        }
        return Map.of("id", id, "status", "PENDING");
    }
}
