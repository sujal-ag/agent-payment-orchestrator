package dev.orchestrator;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MetricsTest extends StackTest {

    @Test
    void prometheusEndpointPublishesThePaymentMetrics() throws Exception {
        var agent = agent(10_000);
        faults(Map.of("unavailable_rate", 1));
        orchestrator.pay(agent.id(), merchant(newWallet()), 100, "failover", null);
        faults(Map.of("lost_response_rate", 1));
        orchestrator.pay(agent.id(), merchant(null), 100, "unknown", null);
        faults(Map.of());
        orchestrator.sweep(Duration.ZERO);

        String scrape = HTTP.send(HttpRequest.newBuilder(
                URI.create("http://localhost:" + port + "/actuator/prometheus")).build(),
                HttpResponse.BodyHandlers.ofString()).body();

        assertThat(scrape)
                .contains("payments_finalized_total{rail=\"STABLECOIN\",status=\"SUCCEEDED\"}")
                .contains("payments_finalized_total{rail=\"CARD\",status=\"SUCCEEDED\"}")
                .contains("payments_failovers_total{from=\"CARD\",to=\"STABLECOIN\"}")
                .contains("payment_unknown_resolution_seconds_count")
                .contains("payments_latency_seconds_bucket{outcome=\"succeeded\"")
                .contains("payments_latency_seconds_bucket{outcome=\"processing\"")
                .contains("payment_attempts_unknown ")
                .contains("outbox_backlog ")
                .contains("outbox_dead ");
    }
}
