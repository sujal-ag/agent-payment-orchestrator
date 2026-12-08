package dev.orchestrator;

import dev.orchestrator.webhook.Signatures;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/** A merchant's webhook endpoint: checks signatures, dedupes by event id, and can be down or flaky. */
class MerchantReceiver implements AutoCloseable {
    private static final Pattern HEADER = Pattern.compile("t=(\\d+),v1=([0-9a-f]{64})");

    final String secret;
    final Map<String, String> events = new ConcurrentHashMap<>();
    final AtomicInteger deliveries = new AtomicInteger();
    final AtomicInteger refused = new AtomicInteger();
    final AtomicInteger badSignatures = new AtomicInteger();
    volatile boolean up = true;
    volatile double failRate;
    private final HttpServer server;

    MerchantReceiver(String secret) throws IOException {
        this.secret = secret;
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/hook", this::handle);
        server.start();
    }

    String url() {
        return "http://localhost:" + server.getAddress().getPort() + "/hook";
    }

    private void handle(HttpExchange exchange) throws IOException {
        String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        int status;
        if (!up || ThreadLocalRandom.current().nextDouble() < failRate) {
            refused.incrementAndGet();
            status = 503;
        } else if (!signed(exchange.getRequestHeaders().getFirst("X-Signature"), body)) {
            badSignatures.incrementAndGet();
            status = 400;
        } else {
            deliveries.incrementAndGet();
            events.putIfAbsent(exchange.getRequestHeaders().getFirst("X-Event-Id"), body);
            status = 200;
        }
        exchange.sendResponseHeaders(status, -1);
        exchange.close();
    }

    private boolean signed(String header, String body) {
        var match = HEADER.matcher(header == null ? "" : header);
        return match.matches() && MessageDigest.isEqual(
                Signatures.header(secret, Long.parseLong(match.group(1)), body).getBytes(StandardCharsets.UTF_8),
                header.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
