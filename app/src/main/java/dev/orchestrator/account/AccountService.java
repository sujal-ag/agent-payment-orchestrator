package dev.orchestrator.account;

import dev.orchestrator.common.Hashing;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/** Creates the agents and merchants that payments run between. */
@Service
public class AccountService {

    public record CreatedAgent(UUID id, String apiKey) {}
    public record CreatedMerchant(UUID id, String webhookSecret) {}

    private final JdbcClient db;
    private final SecureRandom random = new SecureRandom();

    AccountService(JdbcClient db) {
        this.db = db;
    }

    /** The API key is returned once; only its hash is stored. */
    public CreatedAgent createAgent(String name, long budgetLimitMinor) {
        UUID id = UUID.randomUUID();
        String key = "ak_" + secret();
        db.sql("INSERT INTO agents (id, name, api_key_hash, budget_limit_minor) VALUES (?, ?, ?, ?)")
                .params(id, name, Hashing.sha256(key), budgetLimitMinor).update();
        return new CreatedAgent(id, key);
    }

    /** A merchant without a webhook URL gets no signing secret. */
    public CreatedMerchant createMerchant(String name, String walletAddress, String webhookUrl) {
        UUID id = UUID.randomUUID();
        String secret = webhookUrl == null ? null : "whsec_" + secret();
        db.sql("INSERT INTO merchants (id, name, wallet_address, webhook_url, webhook_secret) VALUES (?, ?, ?, ?, ?)")
                .params(id, name, walletAddress, webhookUrl, secret).update();
        return new CreatedMerchant(id, secret);
    }

    private String secret() {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        return HexFormat.of().formatHex(bytes);
    }
}
