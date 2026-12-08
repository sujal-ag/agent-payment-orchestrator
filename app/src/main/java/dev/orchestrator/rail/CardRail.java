package dev.orchestrator.rail;

import dev.orchestrator.common.TxGuard;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class CardRail implements SettlementRail {
    private static final Logger log = LoggerFactory.getLogger(CardRail.class);

    private record Reply(int status, JsonNode body) {}

    private final RestClient http;
    private final ObjectMapper json;

    CardRail(@Value("${app.card.url}") String url, @Value("${app.card.timeout}") Duration timeout, ObjectMapper json) {
        var factory = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).connectTimeout(timeout).build());
        factory.setReadTimeout(timeout);
        this.http = RestClient.builder().baseUrl(url).requestFactory(factory).build();
        this.json = json;
    }

    @Override public RailName name() { return RailName.CARD; }

    @Override public boolean supports(UUID merchantId) { return true; }

    @Override
    public Supplier<Prepared> prepare(Attempt attempt) {
        return () -> new Prepared(attempt.id().toString(), null, null, null);
    }

    @Override
    public RailResult submit(Attempt attempt) {
        TxGuard.assertNoTransaction();
        try {
            Reply reply = post(attempt);
            // The processor guarantees that this exact answer means nothing was charged.
            if (reply.status() == 503 && "PROCESSOR_UNAVAILABLE".equals(reply.body().path("code").asText())) {
                return RailResult.failed("PROCESSOR_UNAVAILABLE");
            }
            return fromCharge(reply);
        } catch (RuntimeException e) {
            log.warn("Card charge outcome unknown for attempt {}: {}", attempt.id(), e.toString());
            return RailResult.unknown();
        }
    }

    @Override
    public RailResult lookup(Attempt attempt) {
        TxGuard.assertNoTransaction();
        try {
            Reply reply = http.get().uri("/charges?reference={ref}", attempt.id())
                    .exchange((request, response) -> read(response.getStatusCode().value(), response.getBody()));
            if (reply.status() == 404) {
                // Not there (yet). Sending again with the same key cannot charge twice. Only a charge record
                // counts as an answer: a 503 here says nothing about the first request, which may still land.
                return fromCharge(post(attempt));
            }
            return fromCharge(reply);
        } catch (RuntimeException e) {
            log.warn("Card lookup failed for attempt {}: {}", attempt.id(), e.toString());
            return RailResult.unknown();
        }
    }

    @Override
    public Observation inspect(Attempt attempt) {
        TxGuard.assertNoTransaction();
        try {
            Reply reply = http.get().uri("/charges?reference={ref}", attempt.id())
                    .exchange((request, response) -> read(response.getStatusCode().value(), response.getBody()));
            if (reply.status() == 404) {
                return Observation.of(Observation.Kind.ABSENT);
            }
            if (reply.status() != 200) {
                return Observation.of(Observation.Kind.UNREACHABLE);
            }
            var kind = "succeeded".equals(reply.body().path("status").asText())
                    ? Observation.Kind.SUCCEEDED : Observation.Kind.FAILED;
            return new Observation(kind, reply.body().path("amount_minor").asLong());
        } catch (RuntimeException e) {
            return Observation.of(Observation.Kind.UNREACHABLE);
        }
    }

    /** The processor's settlement file for one UTC day. */
    public String settlementCsv(java.time.LocalDate day) {
        TxGuard.assertNoTransaction();
        return http.get().uri("/settlements/{day}.csv", day).retrieve().body(String.class);
    }

    private Reply post(Attempt attempt) {
        return http.post().uri("/charges")
                .header("Idempotency-Key", attempt.id().toString())
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("reference", attempt.id().toString(), "amount_minor", attempt.amountMinor()))
                .exchange((request, response) -> read(response.getStatusCode().value(), response.getBody()));
    }

    private Reply read(int status, java.io.InputStream body) throws java.io.IOException {
        byte[] bytes = body.readAllBytes();
        return new Reply(status, bytes.length == 0 ? json.createObjectNode() : json.readTree(bytes));
    }

    private static RailResult fromCharge(Reply reply) {
        if (reply.status() != 200) {
            return RailResult.unknown();
        }
        return switch (reply.body().path("status").asText()) {
            case "succeeded" -> RailResult.succeeded(reply.body().path("id").asText());
            case "declined" -> RailResult.failed(reply.body().path("failure_code").asText("CARD_DECLINED"));
            default -> RailResult.unknown();
        };
    }
}
