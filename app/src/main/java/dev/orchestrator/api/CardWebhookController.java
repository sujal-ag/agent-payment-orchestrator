package dev.orchestrator.api;

import dev.orchestrator.common.ApiException;
import dev.orchestrator.payment.Orchestrator;
import dev.orchestrator.webhook.InboundEvents;
import dev.orchestrator.webhook.Signatures;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

/**
 * The webhook is only a hint to look: the outcome always comes from asking the processor. That makes late,
 * duplicate and out-of-order deliveries harmless.
 */
@RestController
public class CardWebhookController {
    private static final Pattern HEADER = Pattern.compile("t=(\\d{1,12}),v1=([0-9a-f]{64})");
    private static final Duration TOLERANCE = Duration.ofMinutes(5);

    private final String secret;
    private final InboundEvents inbound;
    private final ObjectMapper json;
    private final Orchestrator orchestrator;

    CardWebhookController(@Value("${app.card.webhook-secret}") String secret, InboundEvents inbound, ObjectMapper json,
            Orchestrator orchestrator) {
        this.secret = secret;
        this.inbound = inbound;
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
        if (inbound.firstDelivery(eventId)) {
            // If this fails the sweeper still resolves the attempt.
            orchestrator.resolveAttempt(attemptId);
        }
    }

    private void verify(String header, String body) {
        var match = HEADER.matcher(header == null ? "" : header);
        if (match.matches()) {
            long sentAt = Long.parseLong(match.group(1));
            boolean recent = Math.abs(Instant.now().getEpochSecond() - sentAt) <= TOLERANCE.toSeconds();
            byte[] expected = Signatures.hmac(secret, match.group(1) + "." + body);
            if (recent && MessageDigest.isEqual(expected, HexFormat.of().parseHex(match.group(2)))) {
                return;
            }
        }
        throw new ApiException(HttpStatus.UNAUTHORIZED, "BAD_SIGNATURE", "Bad or stale webhook signature");
    }
}
