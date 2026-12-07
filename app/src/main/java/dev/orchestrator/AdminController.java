package dev.orchestrator;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.PositiveOrZero;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;

/** Dev only: no authentication, so it does not exist unless app.admin.enabled=true. */
@RestController
@RequestMapping("/admin")
@ConditionalOnProperty("app.admin.enabled")
class AdminController {

    record NewAgent(@NotBlank String name, @PositiveOrZero long budgetLimitMinor) {}
    record NewMerchant(@NotBlank String name, String walletAddress, String webhookUrl) {}

    private final JdbcClient db;
    private final OutboxDispatcher outbox;
    private final SecureRandom random = new SecureRandom();

    AdminController(JdbcClient db, OutboxDispatcher outbox) {
        this.db = db;
        this.outbox = outbox;
    }

    private String secret() {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }

    /** The API key is returned once; only its hash is stored. */
    @PostMapping("/agents")
    @ResponseStatus(HttpStatus.CREATED)
    Map<String, Object> agent(@Valid @RequestBody NewAgent body) {
        UUID id = UUID.randomUUID();
        String key = "ak_" + secret();
        db.sql("INSERT INTO agents (id, name, api_key_hash, budget_limit_minor) VALUES (?, ?, ?, ?)")
                .params(id, body.name(), Hashing.sha256(key), body.budgetLimitMinor()).update();
        return Map.of("id", id, "api_key", key);
    }

    /** The webhook signing secret is returned once. */
    @PostMapping("/merchants")
    @ResponseStatus(HttpStatus.CREATED)
    Map<String, Object> merchant(@Valid @RequestBody NewMerchant body) {
        UUID id = UUID.randomUUID();
        String secret = body.webhookUrl() == null ? null : "whsec_" + secret();
        db.sql("INSERT INTO merchants (id, name, wallet_address, webhook_url, webhook_secret) VALUES (?, ?, ?, ?, ?)")
                .params(id, body.name(), body.walletAddress(), body.webhookUrl(), secret).update();
        var result = new java.util.LinkedHashMap<String, Object>();
        result.put("id", id);
        if (secret != null) {
            result.put("webhook_secret", secret);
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
