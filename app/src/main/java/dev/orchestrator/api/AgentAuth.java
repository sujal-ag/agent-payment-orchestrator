package dev.orchestrator.api;

import dev.orchestrator.common.ApiException;
import dev.orchestrator.common.Hashing;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
public class AgentAuth {
    private final JdbcClient db;

    AgentAuth(JdbcClient db) {
        this.db = db;
    }

    public UUID agentId(String authorization) {
        if (authorization != null && authorization.startsWith("Bearer ")) {
            var id = db.sql("SELECT id FROM agents WHERE api_key_hash = ?")
                    .param(Hashing.sha256(authorization.substring(7)))
                    .query(UUID.class).optional();
            if (id.isPresent()) {
                return id.get();
            }
        }
        throw new ApiException(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", "Missing or unknown API key");
    }
}
