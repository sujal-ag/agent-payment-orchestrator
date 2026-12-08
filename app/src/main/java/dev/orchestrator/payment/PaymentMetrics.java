package dev.orchestrator.payment;

import dev.orchestrator.rail.RailName;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Every metric the service publishes, in one place. Counters for things decided inside a transaction move
 * only once it commits, so a rollback never shows up as a payment. Gauges read the database at scrape time,
 * so they are the same whichever instance is scraped.
 */
@Component
public class PaymentMetrics {
    private final MeterRegistry registry;
    private final Timer unknownResolution;

    PaymentMetrics(MeterRegistry registry, JdbcClient db) {
        this.registry = registry;
        this.unknownResolution = Timer.builder("payment.unknown.resolution")
                .description("Time from an attempt becoming UNKNOWN to its outcome being known")
                .publishPercentileHistogram().register(registry);
        gauge(db, "payment.attempts.unknown", "Attempts whose outcome is not known yet",
                "SELECT count(*) FROM payment_attempts WHERE status = 'UNKNOWN'");
        gauge(db, "outbox.backlog", "Merchant webhooks waiting to be delivered",
                "SELECT count(*) FROM outbox_events WHERE status = 'PENDING'");
        gauge(db, "outbox.dead", "Merchant webhooks that ran out of attempts",
                "SELECT count(*) FROM outbox_events WHERE status = 'DEAD'");
    }

    /** Starts timing a payment request; stop the sample with {@link #paymentLatency}. */
    Timer.Sample start() {
        return Timer.start(registry);
    }

    void paymentLatency(Timer.Sample sample, String outcome) {
        sample.stop(Timer.builder("payments.latency").description("Payment request latency, by outcome")
                .tag("outcome", outcome).publishPercentileHistogram().register(registry));
    }

    void finalized(String status, String rail) {
        afterCommit(() -> registry.counter("payments.finalized", "status", status,
                "rail", rail == null ? "NONE" : rail).increment());
    }

    void failover(RailName from, RailName to) {
        afterCommit(() -> registry.counter("payments.failovers", "from", from.name(), "to", to.name()).increment());
    }

    void unknownResolved(long millis) {
        afterCommit(() -> unknownResolution.record(Duration.ofMillis(millis)));
    }

    public void webhookDelivery(boolean delivered) {
        registry.counter("webhook.deliveries", "outcome", delivered ? "delivered" : "failed").increment();
    }

    public void finding(String kind, RailName rail) {
        registry.counter("reconciliation.findings", "kind", kind, "rail", rail.name()).increment();
    }

    private void gauge(JdbcClient db, String name, String description, String sql) {
        Gauge.builder(name, () -> {
            try {
                return db.sql(sql).query(Long.class).single();
            } catch (RuntimeException e) {
                return Double.NaN;
            }
        }).description(description).register(registry);
    }

    private static void afterCommit(Runnable action) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    action.run();
                }
            });
        } else {
            action.run();
        }
    }
}
