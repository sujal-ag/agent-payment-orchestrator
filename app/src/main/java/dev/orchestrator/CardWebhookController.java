package dev.orchestrator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;

/**
 * The webhook is only a hint to look: the outcome always comes from asking the processor. That makes late,
 * duplicate and out-of-order deliveries harmless.
 */
@RestController
class CardWebhookController {
    private static final Pattern HEADER = Pattern.compile("t=(\\d{1,12}),v1=([0-9a-f]{64})");
    private static final Duration TOLERANCE = Duration.ofMinutes(5);

    private final byte[] secret;
    private final JdbcClient db;
    private final ObjectMapper json;
    private final Orchestrator orchestrator;

    CardWebhookController(@Value("${app.card.webhook-secret}") String secret, JdbcClient db, ObjectMapper json,
            Orchestrator orchestrator) {
        this.secret = secret.getBytes(StandardCharsets.UTF_8);
        this.db = db;
        this.json = json;
        this.orchestrator = orchestrator;
    }

    @PostMapping("/webhooks/card")
    void receive(@RequestHeader(value = "X-Signature", required = false) String signature,
            @RequestBody String body) throws java.io.IOException {
        verify(signature, body);
        JsonNode event = json.readTree(body);
        String eventId = event.path("id").asText();
        UUID attemptId = UUID.fromString(event.path("data").path("reference").asText());
        int fresh = db.sql("""
                INSERT INTO inbound_webhook_events (event_id, source) VALUES (?, 'card')
                ON CONFLICT DO NOTHING""").param(eventId).update();
        if (fresh == 1) {
            // If this fails the sweeper still resolves the attempt.
            orchestrator.resolveAttempt(attemptId);
        }
    }

    private void verify(String header, String body) {
        var match = HEADER.matcher(header == null ? "" : header);
        if (match.matches()) {
            long sentAt = Long.parseLong(match.group(1));
            boolean recent = Math.abs(Instant.now().getEpochSecond() - sentAt) <= TOLERANCE.toSeconds();
            byte[] expected = hmac(match.group(1) + "." + body);
            if (recent && MessageDigest.isEqual(expected, HexFormat.of().parseHex(match.group(2)))) {
                return;
            }
        }
        throw new ApiException(HttpStatus.UNAUTHORIZED, "BAD_SIGNATURE", "Bad or stale webhook signature");
    }

    private byte[] hmac(String value) {
        try {
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            return mac.doFinal(value.getBytes(StandardCharsets.UTF_8));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
