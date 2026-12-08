package dev.orchestrator;

import dev.orchestrator.webhook.OutboxDispatcher;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class OutboxTest extends StackTest {

    @Autowired OutboxDispatcher outbox;

    @Test
    void t11_receiverDownThenUpGetsEveryEvent() throws Exception {
        try (var receiver = new MerchantReceiver("whsec_test")) {
            var agent = agent(10_000);
            var merchant = merchantWithWebhook(receiver);
            receiver.up = false;
            var payments = new ArrayList<UUID>();
            for (int i = 0; i < 5; i++) {
                payments.add(orchestrator.pay(agent.id(), merchant, 100, "ok-" + i, null).payment().id());
            }
            faults(Map.of("decline_rate", 1));
            payments.add(orchestrator.pay(agent.id(), merchant, 100, "declined", null).payment().id());
            faults(Map.of());

            // Every event fails a few times while the receiver is down...
            drainUntil(() -> count("SELECT min(attempts) FROM outbox_events WHERE merchant_id = ?", merchant) >= 3);
            assertThat(receiver.events).isEmpty();
            assertThat(count("SELECT count(*) FROM outbox_events WHERE merchant_id = ? AND status <> 'PENDING'",
                    merchant)).isZero();

            // ...and all of them arrive once it is back.
            receiver.up = true;
            drainUntil(() -> count("SELECT count(*) FROM outbox_events WHERE merchant_id = ? AND status = 'PENDING'",
                    merchant) == 0);

            var ids = db.sql("SELECT id::text FROM outbox_events WHERE merchant_id = ? AND status = 'DELIVERED'")
                    .param(merchant).query(String.class).list();
            assertThat(ids).hasSize(6);
            assertThat(receiver.events.keySet()).containsExactlyInAnyOrderElementsOf(ids);
            assertThat(receiver.badSignatures).hasValue(0);
            var bodies = receiver.events.values();
            assertThat(bodies).filteredOn(b -> b.contains("payment.succeeded")).hasSize(5);
            assertThat(bodies).filteredOn(b -> b.contains("payment.failed")).hasSize(1);
            payments.forEach(p -> assertThat(bodies).anyMatch(b -> b.contains(p.toString())));
        }
    }

    @Test
    void eventsThatNeverGetThroughGoDeadAndCanBeRetried() throws Exception {
        try (var receiver = new MerchantReceiver("whsec_test")) {
            var agent = agent(1000);
            var merchant = merchantWithWebhook(receiver);
            receiver.up = false;
            orchestrator.pay(agent.id(), merchant, 100, "k", null);

            drainUntil(() -> count("SELECT count(*) FROM outbox_events WHERE merchant_id = ? AND status = 'DEAD'",
                    merchant) == 1);
            UUID event = db.sql("SELECT id FROM outbox_events WHERE merchant_id = ?").param(merchant)
                    .query(UUID.class).single();
            assertThat(count("SELECT attempts FROM outbox_events WHERE id = ?", event)).isEqualTo(5);

            receiver.up = true;
            assertThat(outbox.redrive(event)).isTrue();
            assertThat(outbox.redrive(event)).isFalse();
            drainUntil(() -> count("SELECT count(*) FROM outbox_events WHERE id = ? AND status = 'DELIVERED'",
                    event) == 1);
            assertThat(receiver.events).containsOnlyKeys(event.toString());
        }
    }

    @Test
    void backoffGrowsAndStaysWithinTheCap() {
        // Test settings: base 50 ms, cap 400 ms. Each delay is between half and all of its step.
        for (int i = 0; i < 100; i++) {
            assertThat(outbox.backoffMillis(1)).isBetween(25L, 50L);
            assertThat(outbox.backoffMillis(3)).isBetween(100L, 200L);
            assertThat(outbox.backoffMillis(30)).isBetween(200L, 400L);
        }
    }

    private UUID merchantWithWebhook(MerchantReceiver receiver) {
        UUID id = UUID.randomUUID();
        db.sql("INSERT INTO merchants (id, name, webhook_url, webhook_secret) VALUES (?, 'm', ?, ?)")
                .params(id, receiver.url(), receiver.secret).update();
        return id;
    }

    private void drainUntil(BooleanSupplier done) throws InterruptedException {
        long deadline = System.nanoTime() + 20_000_000_000L;
        while (!done.getAsBoolean()) {
            assertThat(System.nanoTime()).as("timed out draining the outbox").isLessThan(deadline);
            outbox.dispatchOnce();
            Thread.sleep(25);
        }
    }
}
