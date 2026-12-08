package dev.orchestrator;

import dev.orchestrator.common.CrashPoints;
import dev.orchestrator.common.Hashing;
import dev.orchestrator.payment.Orchestrator;
import dev.orchestrator.payment.PaymentService;
import dev.orchestrator.rail.StablecoinRail;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.IntFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;

/** The real stack: Postgres and Anvil in containers, the mock processor as its own process. */
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"app.jobs.enabled=false", "app.card.timeout=1s", "app.outbox.backoff-base=50ms",
                "app.outbox.backoff-max=400ms", "app.outbox.max-attempts=5", "app.outbox.timeout=1s",
                "app.outbox.lease=2s"})
abstract class StackTest {
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");
    static final GenericContainer<?> ANVIL = new GenericContainer<>("ghcr.io/foundry-rs/foundry:stable")
            .withCreateContainerCmdModifier(c -> c.withEntrypoint("anvil", "--host", "0.0.0.0"))
            .withExposedPorts(8545)
            .waitingFor(Wait.forLogMessage(".*Listening on.*", 1));
    static final String PROCESSOR;

    static {
        POSTGRES.start();
        ANVIL.start();
        PROCESSOR = startProcessor();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("app.card.url", () -> PROCESSOR);
        registry.add("app.stablecoin.rpc-url",
                () -> "http://" + ANVIL.getHost() + ":" + ANVIL.getMappedPort(8545));
    }

    @Autowired Orchestrator orchestrator;
    @Autowired PaymentService payments;
    @Autowired StablecoinRail stablecoin;
    @Autowired CrashPoints crash;
    @Autowired JdbcClient db;
    @Autowired com.fasterxml.jackson.databind.ObjectMapper json;
    @LocalServerPort int port;

    static final HttpClient HTTP = HttpClient.newHttpClient();

    @BeforeEach
    void healthy() {
        crash.set(point -> {});
        faults(Map.of());
        processorPost("/admin/webhook-url", Map.of("url", ""));
    }

    /** T9: after every test. */
    @AfterEach
    void invariants() {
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

    record Agent(UUID id, String key) {}

    Agent agent(long budget) {
        UUID id = UUID.randomUUID();
        String key = "key-" + id;
        db.sql("INSERT INTO agents (id, name, api_key_hash, budget_limit_minor) VALUES (?, 'a', ?, ?)")
                .params(id, Hashing.sha256(key), budget).update();
        return new Agent(id, key);
    }

    UUID merchant(String wallet) {
        UUID id = UUID.randomUUID();
        db.sql("INSERT INTO merchants (id, name, wallet_address) VALUES (?, 'm', ?)").params(id, wallet).update();
        return id;
    }

    static String newWallet() {
        return "0x" + (UUID.randomUUID().toString() + UUID.randomUUID()).replace("-", "").substring(0, 40);
    }

    /** Token balance of a wallet, in cents. */
    long tokenCents(String wallet) {
        try {
            return stablecoin.balance(wallet).divide(BigInteger.valueOf(10_000)).longValueExact();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Faults not named are off. */
    void faults(Map<String, Object> overrides) {
        var all = new java.util.HashMap<String, Object>(Map.of("hang_ms", 1500));
        all.putAll(overrides);
        processorPost("/admin/faults", all);
    }

    void processorPost(String path, Object body) {
        try {
            var response = HTTP.send(HttpRequest.newBuilder(URI.create(PROCESSOR + path))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body))).build(),
                    HttpResponse.BodyHandlers.discarding());
            assertThat(response.statusCode()).isEqualTo(200);
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** What the processor itself says it did. */
    List<JsonNode> charges() {
        try {
            var body = HTTP.send(HttpRequest.newBuilder(URI.create(PROCESSOR + "/admin/charges")).build(),
                    HttpResponse.BodyHandlers.ofString()).body();
            var list = new ArrayList<JsonNode>();
            json.readTree(body).forEach(list::add);
            return list;
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    List<JsonNode> chargesFor(UUID payment) {
        var attempts = db.sql("SELECT id::text FROM payment_attempts WHERE payment_id = ?")
                .param(payment).query(String.class).list();
        return charges().stream().filter(c -> attempts.contains(c.path("reference").asText())).toList();
    }

    long count(String sql, Object... params) {
        return db.sql(sql).params(params).query(Long.class).single();
    }

    /** Starts n tasks at the same moment and returns their results. */
    static <T> List<T> race(int n, IntFunction<Callable<T>> task) throws Exception {
        var start = new CountDownLatch(1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var futures = new ArrayList<Future<T>>();
            for (int i = 0; i < n; i++) {
                Callable<T> call = task.apply(i);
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

    private static String startProcessor() {
        Path jar = Path.of("../mock-processor/target/mock-processor.jar");
        if (!Files.exists(jar)) {
            throw new IllegalStateException("Run the build from the repository root: ./mvnw verify");
        }
        try {
            int port;
            try (var socket = new ServerSocket(0)) {
                port = socket.getLocalPort();
            }
            var process = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-jar", jar.toString(),
                    "--server.port=" + port)
                    .redirectOutput(Path.of("target/mock-processor.log").toFile()).redirectErrorStream(true).start();
            Runtime.getRuntime().addShutdownHook(new Thread(process::destroy));
            String url = "http://localhost:" + port;
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (System.nanoTime() < deadline) {
                try {
                    HttpClient.newHttpClient().send(
                            HttpRequest.newBuilder(URI.create(url + "/actuator/health")).build(),
                            HttpResponse.BodyHandlers.discarding());
                    return url;
                } catch (IOException e) {
                    Thread.sleep(200);
                }
            }
            throw new IllegalStateException("Mock processor did not start");
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
