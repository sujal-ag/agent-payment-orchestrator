package dev.orchestrator;

import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/** Background jobs. Each is safe to run on several instances at once. Tests switch them off and call them directly. */
@Configuration
@EnableScheduling
@ConditionalOnProperty(value = "app.jobs.enabled", matchIfMissing = true)
class Jobs {
    private final Orchestrator orchestrator;
    private final OutboxDispatcher outbox;
    private final Duration sweeperAge;

    Jobs(Orchestrator orchestrator, OutboxDispatcher outbox, @Value("${app.sweeper.age}") Duration sweeperAge) {
        this.orchestrator = orchestrator;
        this.outbox = outbox;
        this.sweeperAge = sweeperAge;
    }

    @Scheduled(fixedDelayString = "${app.sweeper.interval}")
    void sweep() {
        orchestrator.sweep(sweeperAge);
    }

    @Scheduled(fixedDelayString = "${app.outbox.interval}")
    void deliverWebhooks() {
        outbox.dispatchOnce();
    }
}
