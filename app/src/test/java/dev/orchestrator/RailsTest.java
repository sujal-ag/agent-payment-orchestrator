package dev.orchestrator;

import dev.orchestrator.common.ApiException;
import dev.orchestrator.payment.PaymentView;
import dev.orchestrator.rail.Attempt;
import dev.orchestrator.rail.CardRail;
import dev.orchestrator.rail.RailName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class RailsTest extends StackTest {

    @Autowired CardRail card;
    @Autowired PlatformTransactionManager transactions;

    private PaymentView pay(Agent agent, UUID merchant, long amount, RailName rail) {
        var id = orchestrator.pay(agent.id(), merchant, amount, UUID.randomUUID().toString(), rail).payment().id();
        return payments.get(agent.id(), id);
    }

    @Test
    void t1_concurrentRequestsWithOneKeyChargeOnce() throws Exception {
        var agent = agent(1000);
        var merchant = merchant(null);

        var ids = race(20, i -> () -> orchestrator.pay(agent.id(), merchant, 100, "same", null).payment().id());

        assertThat(ids).containsOnly(ids.getFirst());
        assertThat(count("SELECT count(*) FROM payments WHERE agent_id = ?", agent.id())).isEqualTo(1);
        assertThat(chargesFor(ids.getFirst())).hasSize(1);
    }

    @Test
    void t2_concurrentRequestsStayWithinBudget() throws Exception {
        var agent = agent(1000);
        var merchant = merchant(null);

        var results = race(30, i -> () -> {
            try {
                return orchestrator.pay(agent.id(), merchant, 100, "k" + i, null).payment().status();
            } catch (ApiException e) {
                return e.code();
            }
        });

        assertThat(results).filteredOn("SUCCEEDED"::equals).hasSize(10);
        assertThat(results).filteredOn("BUDGET_EXCEEDED"::equals).hasSize(20);
        var ids = db.sql("SELECT id FROM payments WHERE agent_id = ?").param(agent.id()).query(UUID.class).list();
        long charged = ids.stream().flatMap(id -> chargesFor(id).stream())
                .mapToLong(c -> c.path("amount_minor").asLong()).sum();
        assertThat(charged).isEqualTo(1000);
    }

    @Test
    void t3_sameKeyWithDifferentBodyChargesNothingMore() {
        var agent = agent(1000);
        var merchant = merchant(null);
        var first = orchestrator.pay(agent.id(), merchant, 100, "k", null).payment().id();
        int before = charges().size();

        assertThatThrownBy(() -> orchestrator.pay(agent.id(), merchant, 200, "k", null))
                .isInstanceOfSatisfying(ApiException.class, e -> assertThat(e.status().value()).isEqualTo(409));
        assertThat(charges()).hasSize(before);
        assertThat(chargesFor(first)).hasSize(1);
    }

    @Test
    void t4_lostResponseIsResolvedWithoutASecondCharge() {
        var agent = agent(1000);
        faults(Map.of("lost_response_rate", 1));

        var payment = pay(agent, merchant(newWallet()), 100, null);

        assertThat(payment.status()).isEqualTo("PROCESSING");
        assertThat(payment.attempts()).extracting(a -> a.status()).containsExactly("UNKNOWN");
        faults(Map.of());
        orchestrator.sweep(Duration.ZERO);
        var after = payments.get(agent.id(), payment.id());
        assertThat(after.status()).isEqualTo("SUCCEEDED");
        assertThat(after.attempts()).hasSize(1);
        assertThat(chargesFor(payment.id())).hasSize(1);
    }

    @Test
    void ambiguousErrorNeverFailsOver() {
        var agent = agent(1000);
        var wallet = newWallet();
        faults(Map.of("error_rate", 1));

        var payment = pay(agent, merchant(wallet), 100, null);

        assertThat(payment.attempts()).extracting(a -> a.status()).containsExactly("UNKNOWN");
        faults(Map.of());
        orchestrator.sweep(Duration.ZERO);
        assertThat(payments.get(agent.id(), payment.id()).status()).isEqualTo("SUCCEEDED");
        assertThat(chargesFor(payment.id())).hasSize(1);
    }

    @Test
    void t5_definiteOutageFailsOverToStablecoin() {
        var agent = agent(1000);
        var wallet = newWallet();
        faults(Map.of("unavailable_rate", 1));

        var payment = pay(agent, merchant(wallet), 100, null);

        assertThat(payment.status()).isEqualTo("SUCCEEDED");
        assertThat(payment.rail()).isEqualTo(RailName.STABLECOIN);
        assertThat(payment.attempts()).extracting(a -> a.status()).containsExactly("FAILED_DEFINITE", "SUCCEEDED");
        assertThat(chargesFor(payment.id())).isEmpty();
        assertThat(tokenCents(wallet)).isEqualTo(100);
    }

    @Test
    void declineDoesNotFailOver() {
        var agent = agent(1000);
        var wallet = newWallet();
        faults(Map.of("decline_rate", 1));

        var payment = pay(agent, merchant(wallet), 100, null);

        assertThat(payment.status()).isEqualTo("FAILED");
        assertThat(payment.attempts()).extracting(a -> a.failureCode()).containsExactly("CARD_DECLINED");
        assertThat(tokenCents(wallet)).isZero();
    }

    @Test
    void t6_crashAfterBroadcastSendsNothingTwice() {
        recoversFromCrash("after-submit");
    }

    @Test
    void t6_crashBeforeBroadcastSendsTheRecordedTransaction() {
        recoversFromCrash("before-submit");
    }

    private void recoversFromCrash(String point) {
        var agent = agent(1000);
        var wallet = newWallet();
        crash.set(p -> {
            if (p.equals(point)) {
                throw new IllegalStateException("simulated crash");
            }
        });

        var payment = pay(agent, merchant(wallet), 100, RailName.STABLECOIN);

        assertThat(payment.attempts()).extracting(a -> a.status()).containsExactly("SUBMITTED");
        crash.set(p -> {});
        // The first pass may only rebroadcast; a later one finds the receipt.
        for (int i = 0; i < 50 && !payments.get(agent.id(), payment.id()).status().equals("SUCCEEDED"); i++) {
            orchestrator.sweep(Duration.ZERO);
            pause();
        }
        orchestrator.sweep(Duration.ZERO);
        var after = payments.get(agent.id(), payment.id());
        assertThat(after.status()).isEqualTo("SUCCEEDED");
        assertThat(after.attempts()).hasSize(1);
        assertThat(tokenCents(wallet)).isEqualTo(100);
    }

    @Test
    void t7_revertedTransferFailsAndReleasesTheReservation() {
        var agent = agent(1000);
        // OpenZeppelin reverts a transfer to the zero address.
        var merchant = merchant("0x" + "0".repeat(40));

        var payment = pay(agent, merchant, 100, RailName.STABLECOIN);

        assertThat(payment.status()).isEqualTo("FAILED");
        assertThat(payment.attempts()).extracting(a -> a.failureCode()).containsExactly("ONCHAIN_REVERT");
        assertThat(payments.budget(agent.id()).availableMinor()).isEqualTo(1000);
    }

    @Test
    void emptyWalletFailsOverToCard() {
        long moreThanTheSupply = 200_000_000_000L;
        var agent = agent(moreThanTheSupply);

        var payment = pay(agent, merchant(newWallet()), moreThanTheSupply, RailName.STABLECOIN);

        assertThat(payment.status()).isEqualTo("SUCCEEDED");
        assertThat(payment.rail()).isEqualTo(RailName.CARD);
        assertThat(payment.attempts().getFirst().failureCode()).isEqualTo("INSUFFICIENT_LIQUIDITY");
    }

    @Test
    void t8_webhooksResolveOnceWhateverTheirOrder() throws Exception {
        var agent = agent(1000);
        processorPost("/admin/webhook-url", Map.of("url", "http://localhost:" + port + "/webhooks/card"));
        faults(Map.of("lost_response_rate", 1, "duplicate_webhook_rate", 1, "webhook_delay_ms", 200));

        var payment = pay(agent, merchant(null), 100, null);

        // No sweep here: the webhook alone must resolve it.
        for (int i = 0; i < 50 && !payments.get(agent.id(), payment.id()).status().equals("SUCCEEDED"); i++) {
            Thread.sleep(100);
        }
        assertThat(payments.get(agent.id(), payment.id()).status()).isEqualTo("SUCCEEDED");

        // A late "failed" event for a succeeded charge changes nothing.
        String attempt = chargesFor(payment.id()).getFirst().path("reference").asText();
        String late = "{\"id\":\"evt_late\",\"type\":\"charge.failed\",\"data\":{\"reference\":\"" + attempt + "\"}}";
        long now = Instant.now().getEpochSecond();
        assertThat(webhook(late, now, "dev-webhook-secret")).isEqualTo(200);
        assertThat(webhook(late, now, "dev-webhook-secret")).isEqualTo(200);
        assertThat(webhook(late, now, "wrong-secret")).isEqualTo(401);
        assertThat(webhook(late, now - 3600, "dev-webhook-secret")).isEqualTo(401);
        assertThat(payments.get(agent.id(), payment.id()).status()).isEqualTo("SUCCEEDED");
        assertThat(count("SELECT count(*) FROM ledger_entries WHERE payment_id = ?", payment.id())).isEqualTo(4);
    }

    @Test
    void railCallsInsideATransactionAreRefused() {
        var attempt = new Attempt(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), 1, RailName.CARD, 1,
                "SUBMITTED", null, null, null);

        assertThatThrownBy(() -> new TransactionTemplate(transactions).execute(tx -> card.submit(attempt)))
                .hasMessageContaining("inside a database transaction");
    }

    @Test
    void mcpToolsPayOnceAndReportBudget() {
        var agent = agent(1000);
        var merchant = merchant(null);
        var transport = HttpClientStreamableHttpTransport.builder("http://localhost:" + port)
                .endpoint("/mcp")
                .customizeRequest(r -> r.header("Authorization", "Bearer " + agent.key()))
                .build();
        try (var client = McpClient.sync(transport).build()) {
            client.initialize();
            assertThat(client.listTools().tools()).extracting(McpSchema.Tool::name)
                    .containsExactlyInAnyOrder("create_payment", "get_payment", "get_budget");

            Map<String, Object> args = Map.of("merchant_id", merchant.toString(), "amount_minor", 100,
                    "idempotency_key", "mcp-1");
            String first = text(client.callTool(new McpSchema.CallToolRequest("create_payment", args)));
            String retry = text(client.callTool(new McpSchema.CallToolRequest("create_payment", args)));

            assertThat(retry).isEqualTo(first).contains("SUCCEEDED");
            assertThat(text(client.callTool(new McpSchema.CallToolRequest("get_budget", Map.of()))))
                    .contains("\"available_minor\":900");
        }
    }

    private static void pause() {
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String text(McpSchema.CallToolResult result) {
        return ((McpSchema.TextContent) result.content().getFirst()).text();
    }

    private int webhook(String body, long timestamp, String secret) throws Exception {
        var mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        String signature = HexFormat.of().formatHex(
                mac.doFinal((timestamp + "." + body).getBytes(StandardCharsets.UTF_8)));
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/webhooks/card"))
                .header("Content-Type", "application/json")
                .header("X-Signature", "t=" + timestamp + ",v1=" + signature)
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.discarding()).statusCode();
    }
}
