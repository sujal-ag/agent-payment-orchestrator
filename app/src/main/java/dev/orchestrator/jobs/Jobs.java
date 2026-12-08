package dev.orchestrator.jobs;

import dev.orchestrator.payment.Orchestrator;
import dev.orchestrator.reconciliation.Reconciliation;
import dev.orchestrator.webhook.OutboxDispatcher;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneOffset;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

/** Background jobs. Each is safe to run on several instances at once. Tests switch them off and call them directly. */
@Configuration
@EnableScheduling
@ConditionalOnProperty(value = "app.jobs.enabled", matchIfMissing = true)
public class Jobs {
    private final Orchestrator orchestrator;
    private final OutboxDispatcher outbox;
    private final Reconciliation reconciliation;
    private final Duration sweeperAge;
    private final Duration realtimeInterval;
    private final Duration realtimeWindow;
    private final Duration realtimeSettle;

    Jobs(Orchestrator orchestrator, OutboxDispatcher outbox, Reconciliation reconciliation,
            @Value("${app.sweeper.age}") Duration sweeperAge,
            @Value("${app.reconciliation.realtime-interval}") Duration realtimeInterval,
            @Value("${app.reconciliation.realtime-window}") Duration realtimeWindow,
            @Value("${app.reconciliation.realtime-settle}") Duration realtimeSettle) {
        this.orchestrator = orchestrator;
        this.outbox = outbox;
        this.reconciliation = reconciliation;
        this.sweeperAge = sweeperAge;
        this.realtimeInterval = realtimeInterval;
        this.realtimeWindow = realtimeWindow;
        this.realtimeSettle = realtimeSettle;
    }

    @Scheduled(fixedDelayString = "${app.sweeper.interval}")
    void sweep() {
        orchestrator.sweep(sweeperAge);
    }

    @Scheduled(fixedDelayString = "${app.outbox.interval}")
    void deliverWebhooks() {
        outbox.dispatchOnce();
    }

    @Scheduled(fixedDelayString = "${app.reconciliation.realtime-interval}")
    void reconcileRecent() {
        reconciliation.realtimeScheduled(realtimeInterval, realtimeWindow, realtimeSettle);
    }

    /** Hourly, for yesterday: the first instance to claim the day runs it, and a failed run is tried again. */
    @Scheduled(cron = "${app.reconciliation.daily-cron}", zone = "UTC")
    void reconcileYesterday() {
        reconciliation.dailyScheduled(LocalDate.now(ZoneOffset.UTC).minusDays(1));
    }
}
