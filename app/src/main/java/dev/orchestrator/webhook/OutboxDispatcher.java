package dev.orchestrator.webhook;

import dev.orchestrator.common.CrashPoints;
import dev.orchestrator.common.TxGuard;
import dev.orchestrator.payment.PaymentMetrics;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * Delivers merchant webhooks at least once. Claiming an event leases it (moves next_attempt_at into the future)
 * in one statement, so no lock is held while the request is in flight and instances never send the same event
 * at the same time. If this process dies mid-delivery, the lease runs out and the event is sent again;
 * receivers dedupe by X-Event-Id.
 */
@Component
public class OutboxDispatcher {
    private static final Logger log = LoggerFactory.getLogger(OutboxDispatcher.class);
    private static final int BATCH = 50;

    private record Due(UUID id, String payloadJson, int attempts, String webhookUrl, String webhookSecret) {}

    private final JdbcClient db;
    private final CrashPoints crash;
    private final PaymentMetrics metrics;
    private final int maxAttempts;
    private final Duration backoffBase;
    private final Duration backoffMax;
    private final Duration lease;
    private final Duration timeout;
    private final HttpClient http;

    OutboxDispatcher(JdbcClient db, CrashPoints crash, PaymentMetrics metrics,
            @Value("${app.outbox.max-attempts}") int maxAttempts,
            @Value("${app.outbox.backoff-base}") Duration backoffBase,
            @Value("${app.outbox.backoff-max}") Duration backoffMax,
            @Value("${app.outbox.lease}") Duration lease,
            @Value("${app.outbox.timeout}") Duration timeout) {
        this.db = db;
        this.crash = crash;
        this.metrics = metrics;
        this.maxAttempts = maxAttempts;
        this.backoffBase = backoffBase;
        this.backoffMax = backoffMax;
        this.lease = lease;
        this.timeout = timeout;
        this.http = HttpClient.newBuilder().connectTimeout(timeout).build();
    }

    /** Sends one batch of due events. Returns how many were attempted. */
    public int dispatchOnce() {
        TxGuard.assertNoTransaction();
        List<Due> due = db.sql("""
                UPDATE outbox_events o SET next_attempt_at = now() + ? * interval '1 millisecond'
                FROM merchants m
                WHERE m.id = o.merchant_id AND o.id IN (
                    SELECT id FROM outbox_events WHERE status = 'PENDING' AND next_attempt_at <= now()
                    ORDER BY next_attempt_at LIMIT ? FOR UPDATE SKIP LOCKED)
                RETURNING o.id, o.payload_json::text AS payload_json, o.attempts, m.webhook_url, m.webhook_secret""")
                .params(lease.toMillis(), BATCH).query(Due.class).list();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            due.forEach(event -> pool.submit(() -> deliver(event)));
        }
        return due.size();
    }

    /** Puts a DEAD event back in the queue with a fresh attempt count. */
    public boolean redrive(UUID eventId) {
        return db.sql("""
                UPDATE outbox_events SET status = 'PENDING', attempts = 0, next_attempt_at = now(), last_error = NULL
                WHERE id = ? AND status = 'DEAD'""").param(eventId).update() == 1;
    }

    private void deliver(Due event) {
        String error;
        try {
            var request = HttpRequest.newBuilder(URI.create(event.webhookUrl()))
                    .timeout(timeout)
                    .header("Content-Type", "application/json")
                    .header("X-Event-Id", event.id().toString())
                    .header("X-Signature", Signatures.header(event.webhookSecret(), Instant.now().getEpochSecond(),
                            event.payloadJson()))
                    .POST(HttpRequest.BodyPublishers.ofString(event.payloadJson()))
                    .build();
            int status = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
            crash.at("after-deliver");
            metrics.webhookDelivery(status / 100 == 2);
            if (status / 100 == 2) {
                db.sql("""
                        UPDATE outbox_events SET status = 'DELIVERED', attempts = attempts + 1, delivered_at = now(),
                               last_error = NULL
                        WHERE id = ? AND status = 'PENDING'""").param(event.id()).update();
                return;
            }
            error = "HTTP " + status;
        } catch (IOException | IllegalArgumentException | NullPointerException e) {
            metrics.webhookDelivery(false);
            error = e.toString(); // unreachable receiver, or a merchant whose URL was removed or is invalid
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (RuntimeException e) {
            log.warn("Delivery of {} interrupted; it is sent again when its lease ends", event.id(), e);
            return;
        }
        int attempt = event.attempts() + 1;
        db.sql("""
                UPDATE outbox_events SET attempts = attempts + 1, last_error = ?,
                       status = CASE WHEN attempts + 1 >= ? THEN 'DEAD' ELSE 'PENDING' END,
                       next_attempt_at = now() + ? * interval '1 millisecond'
                WHERE id = ? AND status = 'PENDING'""")
                .params(error, maxAttempts, backoffMillis(attempt), event.id()).update();
    }

    /** Exponential backoff with jitter: a random delay between half and all of base * 2^(attempt - 1). */
    public long backoffMillis(int attempt) {
        long delay = Math.min(backoffMax.toMillis(), backoffBase.toMillis() << Math.min(attempt - 1, 30));
        return delay / 2 + ThreadLocalRandom.current().nextLong(delay / 2 + 1);
    }
}
