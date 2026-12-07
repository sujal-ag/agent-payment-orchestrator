package dev.mockprocessor;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/** Sends Stripe-style signed webhooks: X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256 of "t.body">. */
@Component
class Webhooks {
    private final HttpClient http = HttpClient.newHttpClient();
    private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(2);
    private final String secret;
    volatile String url;

    Webhooks(@Value("${webhook.url:}") String url, @Value("${webhook.secret:dev-webhook-secret}") String secret) {
        this.url = url;
        this.secret = secret;
    }

    void send(String eventId, String type, String reference, Faults faults) {
        var random = ThreadLocalRandom.current();
        if (url.isBlank() || random.nextDouble() < faults.missingWebhookRate()) {
            return;
        }
        String body = "{\"id\":\"%s\",\"type\":\"%s\",\"data\":{\"reference\":\"%s\"}}"
                .formatted(eventId, type, reference);
        int copies = random.nextDouble() < faults.duplicateWebhookRate() ? 2 : 1;
        for (int i = 0; i < copies; i++) {
            timer.schedule(() -> post(body), faults.webhookDelayMs(), TimeUnit.MILLISECONDS);
        }
    }

    private void post(String body) {
        long t = Instant.now().getEpochSecond();
        var request = HttpRequest.newBuilder(URI.create(url))
                .header("Content-Type", "application/json")
                .header("X-Signature", "t=" + t + ",v1=" + hmac(t + "." + body))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        http.sendAsync(request, java.net.http.HttpResponse.BodyHandlers.discarding());
    }

    private String hmac(String value) {
        try {
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(value.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }
}
