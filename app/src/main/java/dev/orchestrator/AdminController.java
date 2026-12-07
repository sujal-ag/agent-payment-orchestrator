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
    record NewMerchant(@NotBlank String name, String walletAddress) {}

    private final JdbcClient db;
    private final SecureRandom random = new SecureRandom();

    AdminController(JdbcClient db) {
        this.db = db;
    }

    /** The API key is returned once; only its hash is stored. */
    @PostMapping("/agents")
    @ResponseStatus(HttpStatus.CREATED)
    Map<String, Object> agent(@Valid @RequestBody NewAgent body) {
        UUID id = UUID.randomUUID();
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        String key = "ak_" + HexFormat.of().formatHex(bytes);
        db.sql("INSERT INTO agents (id, name, api_key_hash, budget_limit_minor) VALUES (?, ?, ?, ?)")
                .params(id, body.name(), Hashing.sha256(key), body.budgetLimitMinor()).update();
        return Map.of("id", id, "api_key", key);
    }

    @PostMapping("/merchants")
    @ResponseStatus(HttpStatus.CREATED)
    Map<String, Object> merchant(@Valid @RequestBody NewMerchant body) {
        UUID id = UUID.randomUUID();
        db.sql("INSERT INTO merchants (id, name, wallet_address) VALUES (?, ?, ?)")
                .params(id, body.name(), body.walletAddress()).update();
        return Map.of("id", id);
    }
}
