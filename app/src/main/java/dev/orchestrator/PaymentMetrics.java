package dev.orchestrator;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/** Every metric the service publishes, in one place. */
@Component
public class PaymentMetrics {
    private final MeterRegistry registry;

    PaymentMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    void finding(String kind, RailName rail) {
        registry.counter("reconciliation.findings", "kind", kind, "rail", rail.name()).increment();
    }
}
