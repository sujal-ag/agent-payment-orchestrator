package dev.orchestrator;

import dev.orchestrator.common.ApiException;
import dev.orchestrator.common.Hashing;
import dev.orchestrator.payment.PaymentService;
import dev.orchestrator.payment.SettlementService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.containers.PostgreSQLContainer;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"app.jobs.enabled=false", "app.card.url=http://localhost:1"})
@Import(PaymentTest.Containers.class)
class PaymentTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Containers {
        @Bean
        @ServiceConnection
        PostgreSQLContainer<?> postgres() {
            return new PostgreSQLContainer<>("postgres:16-alpine");
        }
    }

    @Autowired PaymentService payments;
    @Autowired SettlementService settlement;
    @Autowired JdbcClient db;
    @Autowired TestRestTemplate http;

    UUID agent;
    UUID merchant;
    String apiKey;

    @BeforeEach
    void seed() {
        agent = UUID.randomUUID();
        merchant = UUID.randomUUID();
        apiKey = "key-" + agent;
        db.sql("INSERT INTO agents (id, name, api_key_hash, budget_limit_minor) VALUES (?, 'a', ?, 1000)")
                .params(agent, Hashing.sha256(apiKey)).update();
        db.sql("INSERT INTO merchants (id, name) VALUES (?, 'm')").param(merchant).update();
    }

    /** T9: runs after every test. */
    @AfterEach
    void ledgerInvariants() {
        assertThat(count("""
                SELECT count(*) FROM (SELECT txn_id FROM ledger_entries GROUP BY txn_id
                HAVING sum(CASE direction WHEN 'DEBIT' THEN amount_minor ELSE -amount_minor END) <> 0) t""")).isZero();
        assertThat(count("""
                SELECT count(*) FROM agents a WHERE
                  a.spent_minor <> (SELECT coalesce(sum(amount_minor), 0) FROM ledger_entries
                                    WHERE account = 'agent_budget:' || a.id AND direction = 'DEBIT')
                  OR a.reserved_minor <> (SELECT coalesce(sum(amount_minor), 0) FROM payments
                                    WHERE agent_id = a.id AND status IN ('RESERVED', 'PROCESSING'))""")).isZero();
    }

    @Test
    void concurrentRequestsWithOneKeyCreateOnePayment() throws Exception {
        var results = race(20, i -> () -> payments.create(agent, merchant, 100, "same").payment().id());

        assertThat(results).hasSize(20).containsOnly(results.get(0));
        assertThat(count("SELECT count(*) FROM payments WHERE agent_id = '" + agent + "'")).isEqualTo(1);
        assertThat(reserved()).isEqualTo(100);
    }

    @Test
    void concurrentRequestsNeverOverspend() throws Exception {
        var results = race(30, i -> () -> {
            try {
                payments.create(agent, merchant, 100, "k" + i);
                return "ok";
            } catch (ApiException e) {
                return e.code();
            }
        });

        assertThat(results).filteredOn("ok"::equals).hasSize(10);
        assertThat(results).filteredOn("BUDGET_EXCEEDED"::equals).hasSize(20);
        assertThat(reserved()).isEqualTo(1000);
    }

    @Test
    void sameKeyWithDifferentBodyConflicts() {
        payments.create(agent, merchant, 100, "k");

        assertThatThrownBy(() -> payments.create(agent, merchant, 200, "k"))
                .isInstanceOfSatisfying(ApiException.class,
                        e -> assertThat(e.code()).isEqualTo("IDEMPOTENCY_CONFLICT"));
        assertThat(reserved()).isEqualTo(100);
    }

    @Test
    void rejectedPaymentLeavesNoTrace() {
        assertThatThrownBy(() -> payments.create(agent, merchant, 1001, "k")).isInstanceOf(ApiException.class);

        assertThat(payments.create(agent, merchant, 1000, "k").replayed()).isFalse();
    }

    @Test
    void settlingTwiceMovesMoneyOnce() {
        UUID id = payments.create(agent, merchant, 300, "k").payment().id();

        assertThat(settlement.succeed(id, "CARD")).isTrue();
        assertThat(settlement.succeed(id, "CARD")).isFalse();
        assertThat(settlement.fail(id)).isFalse();
        assertThat(count("SELECT spent_minor FROM agents WHERE id = '" + agent + "'")).isEqualTo(300);
        assertThat(reserved()).isZero();
    }

    @Test
    void failureReleasesTheReservation() {
        UUID id = payments.create(agent, merchant, 300, "k").payment().id();

        assertThat(settlement.fail(id)).isTrue();
        assertThat(reserved()).isZero();
    }

    @Test
    void databaseRefusesAnUnbalancedLedgerTransaction() {
        UUID id = payments.create(agent, merchant, 100, "k").payment().id();

        assertThatThrownBy(() -> db.sql("""
                INSERT INTO ledger_entries (txn_id, payment_id, account, direction, amount_minor)
                VALUES (gen_random_uuid(), ?, 'x', 'DEBIT', 1)""").param(id).update())
                .hasStackTraceContaining("not balanced");
    }

    @Test
    void databaseRefusesTwoOpenAttempts() {
        UUID id = payments.create(agent, merchant, 100, "k").payment().id();
        attempt(id, "CARD", 1);

        assertThatThrownBy(() -> attempt(id, "STABLECOIN", 2)).hasStackTraceContaining("one_open_attempt");
    }

    @Test
    void restCreatesReplaysAndValidates() {
        var body = Map.of("merchant_id", merchant, "amount_minor", 100);

        assertThat(post(apiKey, body).getStatusCode().value()).isEqualTo(201);
        assertThat(post(apiKey, body).getStatusCode().value()).isEqualTo(200);
        assertThat(post("wrong", body).getStatusCode().value()).isEqualTo(401);
        assertThat(post(apiKey, Map.of("merchant_id", merchant, "amount_minor", 10.5)).getStatusCode().value())
                .isEqualTo(400);
    }

    private org.springframework.http.ResponseEntity<String> post(String key, Object body) {
        var headers = new HttpHeaders();
        headers.setBearerAuth(key);
        headers.set("Idempotency-Key", "rest");
        return http.postForEntity("/v1/payments", new HttpEntity<>(body, headers), String.class);
    }

    private void attempt(UUID paymentId, String rail, int number) {
        db.sql("""
                INSERT INTO payment_attempts (id, payment_id, rail, attempt_no, status)
                VALUES (gen_random_uuid(), ?, ?, ?, 'UNKNOWN')""").params(paymentId, rail, number).update();
    }

    private long reserved() {
        return count("SELECT reserved_minor FROM agents WHERE id = '" + agent + "'");
    }

    private long count(String sql) {
        return db.sql(sql).query(Long.class).single();
    }

    interface Task<T> {
        Callable<T> number(int i);
    }

    /** Starts n tasks at the same moment and returns their results. */
    private <T> List<T> race(int n, Task<T> task) throws InterruptedException, ExecutionException {
        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var futures = new ArrayList<Future<T>>();
            for (int i = 0; i < n; i++) {
                Callable<T> call = task.number(i);
                futures.add(pool.submit(() -> {
                    start.await();
                    return call.call();
                }));
            }
            start.countDown();
            var results = new ArrayList<T>();
            for (var future : futures) {
                results.add(future.get());
            }
            return results;
        }
    }
}
