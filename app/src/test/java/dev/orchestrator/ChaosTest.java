package dev.orchestrator;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.management.ManagementFactory;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** Flaky processor, duplicate retries and simulated crashes, with the sweeper running alongside. */
@Tag("chaos")
class ChaosTest extends StackTest {
    private static final int AGENTS = 20;
    private static final int PAYMENTS = 1000;
    private static final int CONCURRENCY = 32;
    private static final double CRASH_RATE = 0.03;

    private record Request(Agent agent, UUID merchant, long amount, String key, String rail) {}

    @Test
    void invariantsHoldUnderChaos() throws Exception {
        // Test-only bookkeeping: remember every attempt that was ever UNKNOWN.
        db.sql("CREATE TABLE chaos_unknown (attempt_id UUID)").update();
        db.sql("""
                CREATE FUNCTION note_unknown() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO chaos_unknown VALUES (NEW.id); RETURN NULL; END $$""").update();
        db.sql("""
                CREATE TRIGGER chaos_unknown AFTER UPDATE ON payment_attempts FOR EACH ROW
                WHEN (NEW.status = 'UNKNOWN' AND OLD.status <> 'UNKNOWN') EXECUTE FUNCTION note_unknown()""").update();

        long seed = Long.getLong("chaos.seed", 42);
        var random = new Random(seed);
        var agents = new ArrayList<Agent>();
        for (int i = 0; i < AGENTS; i++) {
            agents.add(agent(30_000)); // tight enough that some requests are refused
        }
        var wallets = new ArrayList<String>();
        var merchants = new ArrayList<UUID>();
        for (int i = 0; i < 10; i++) {
            wallets.add(newWallet());
            merchants.add(merchant(wallets.get(i)));
        }

        var requests = new ArrayList<Request>();
        int duplicates = 0;
        for (int i = 0; i < PAYMENTS; i++) {
            var request = new Request(agents.get(random.nextInt(AGENTS)), merchants.get(random.nextInt(10)),
                    100 + random.nextInt(900), "chaos-" + i, random.nextBoolean() ? "CARD" : "STABLECOIN");
            int copies = random.nextDouble() < 0.3 ? 2 + random.nextInt(2) : 1;
            duplicates += copies - 1;
            requests.addAll(Collections.nCopies(copies, request));
        }
        Collections.shuffle(requests, random);

        var crashes = new AtomicInteger();
        crash.set(point -> {
            if (ThreadLocalRandom.current().nextDouble() < CRASH_RATE) {
                crashes.incrementAndGet();
                throw new IllegalStateException("simulated crash " + point);
            }
        });
        processorPost("/admin/webhook-url", Map.of("url", "http://localhost:" + port + "/webhooks/card"));
        faults(Map.of("latency_ms", 5, "decline_rate", 0.05, "unavailable_rate", 0.15, "error_rate", 0.10,
                "timeout_rate", 0.02, "lost_response_rate", 0.05, "duplicate_webhook_rate", 0.20,
                "missing_webhook_rate", 0.20, "webhook_delay_ms", 50));

        var running = new AtomicBoolean(true);
        var sweeper = Thread.ofVirtual().start(() -> {
            while (running.get()) {
                orchestrator.sweep(Duration.ofSeconds(3));
                sleep(500);
            }
        });

        var latencies = Collections.synchronizedList(new ArrayList<Long>());
        var statuses = Collections.synchronizedList(new ArrayList<Integer>());
        try (var pool = Executors.newFixedThreadPool(CONCURRENCY)) {
            for (var request : requests) {
                pool.submit(() -> {
                    long start = System.nanoTime();
                    statuses.add(post(request));
                    latencies.add((System.nanoTime() - start) / 1_000_000);
                });
            }
        }

        running.set(false);
        sweeper.join();
        crash.set(point -> {});
        faults(Map.of());
        long open = Long.MAX_VALUE;
        for (int i = 0; i < 200 && open > 0; i++) {
            orchestrator.sweep(Duration.ZERO);
            sleep(200);
            open = count("SELECT count(*) FROM payments WHERE status IN ('RESERVED', 'PROCESSING')");
        }

        // Every request got an expected answer, and nothing is left open.
        assertThat(statuses).hasSize(requests.size()).allMatch(s -> s == 200 || s == 201 || s == 422);
        assertThat(open).isZero();

        // Compare the database with what each rail says it did.
        var charged = charges().stream().filter(c -> c.path("status").asText().equals("succeeded"))
                .map(c -> c.path("reference").asText()).collect(java.util.stream.Collectors.toSet());
        var attempts = db.sql("""
                SELECT a.id, a.payment_id, p.merchant_id, p.amount_minor, a.rail, a.attempt_no, a.status,
                       a.nonce, a.signed_tx, a.tx_hash
                FROM payment_attempts a JOIN payments p ON p.id = a.payment_id""").query(Attempt.class).list();
        var moved = new java.util.HashMap<UUID, Integer>();
        long stablecoinTotal = 0;
        for (var attempt : attempts) {
            boolean onRail = attempt.rail() == RailName.CARD
                    ? charged.contains(attempt.id().toString())
                    : attempt.txHash() != null && stablecoin.lookup(attempt).status() == RailResult.Status.SUCCEEDED;
            assertThat(onRail).as("rail agrees with attempt %s", attempt)
                    .isEqualTo(attempt.status().equals("SUCCEEDED"));
            if (onRail) {
                moved.merge(attempt.paymentId(), 1, Integer::sum);
                if (attempt.rail() == RailName.STABLECOIN) {
                    stablecoinTotal += attempt.amountMinor();
                }
            }
        }
        long doubleCharges = moved.values().stream().filter(n -> n > 1).count();
        assertThat(doubleCharges).isZero();
        // No money on a rail that the database does not know about.
        assertThat(charged).hasSize((int) attempts.stream()
                .filter(a -> a.rail() == RailName.CARD && a.status().equals("SUCCEEDED")).count());
        assertThat(wallets.stream().mapToLong(this::tokenCents).sum()).isEqualTo(stablecoinTotal);
        assertThat(count("SELECT count(*) FROM payments p WHERE status = 'SUCCEEDED'")).isEqualTo(moved.size());
        invariants();

        Collections.sort(latencies);
        var os = ManagementFactory.getOperatingSystemMXBean();
        long memory = ((com.sun.management.OperatingSystemMXBean) os).getTotalMemorySize() / (1L << 30);
        var report = """
                # Chaos run %s

                Reproduce with `./scripts/chaos.sh` (seed %d fixes the request mix, not the faults or timing).

                | Measure | Value |
                | --- | --- |
                | HTTP requests sent | %d |
                | Of which duplicate retries | %d |
                | Payments accepted | %d |
                | Requests refused for budget (422) | %d |
                | Payments succeeded | %d |
                | Payments failed | %d |
                | Failovers | %d |
                | Attempts that were UNKNOWN, all resolved | %d |
                | Simulated crashes | %d |
                | Double charges | %d |
                | Latency p50 / p95 / p99 | %d / %d / %d ms |
                | Reconciliation findings | not measured (reconciliation is Phase 2) |

                **Load:** %d concurrent clients, %d agents. Processor faults: 5%% decline, 15%% definite 503,
                10%% ambiguous 500, 2%% timeout, 5%% lost response, 20%% duplicate and 20%% missing webhooks.

                **Limits:** crashes are exceptions thrown in-process around the rail call (%.0f%% at each of two
                points), not killed processes. The local chain itself was not fault-injected. Latency includes
                the injected delays.

                **Machine:** %s %s, %d logical CPUs, %d GiB RAM, Java %s. App, Postgres, Anvil, mock processor
                and load generator all on this machine.
                """.formatted(LocalDate.now(), seed, requests.size(), duplicates,
                count("SELECT count(*) FROM payments"), statuses.stream().filter(s -> s == 422).count(),
                count("SELECT count(*) FROM payments WHERE status = 'SUCCEEDED'"),
                count("SELECT count(*) FROM payments WHERE status = 'FAILED'"),
                count("SELECT count(*) FROM payment_attempts WHERE attempt_no = 2"),
                count("SELECT count(DISTINCT attempt_id) FROM chaos_unknown"), crashes.get(), doubleCharges,
                percentile(latencies, 50), percentile(latencies, 95), percentile(latencies, 99),
                CONCURRENCY, AGENTS, CRASH_RATE * 100, System.getProperty("os.name"),
                System.getProperty("os.version"), os.getAvailableProcessors(), memory,
                System.getProperty("java.version"));
        Path results = Path.of("../results");
        Files.createDirectories(results);
        Files.writeString(results.resolve(
                "chaos-" + LocalDate.now().format(DateTimeFormatter.BASIC_ISO_DATE) + ".md"), report);
    }

    private int post(Request request) {
        try {
            var body = json.writeValueAsString(Map.of("merchant_id", request.merchant(),
                    "amount_minor", request.amount(), "preferred_rail", request.rail()));
            return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/payments"))
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + request.agent().key())
                    .header("Idempotency-Key", request.key())
                    .timeout(Duration.ofSeconds(60))
                    .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                    HttpResponse.BodyHandlers.discarding()).statusCode();
        } catch (Exception e) {
            return -1;
        }
    }

    private static long percentile(List<Long> sorted, int p) {
        return sorted.get(Math.max(0, (int) Math.ceil(p / 100.0 * sorted.size()) - 1));
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
