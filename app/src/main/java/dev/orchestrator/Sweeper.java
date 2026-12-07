package dev.orchestrator;

import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

@Configuration
@EnableScheduling
@ConditionalOnProperty(value = "app.sweeper.enabled", matchIfMissing = true)
class Sweeper {
    private final Orchestrator orchestrator;
    private final Duration age;

    Sweeper(Orchestrator orchestrator, @Value("${app.sweeper.age}") Duration age) {
        this.orchestrator = orchestrator;
        this.age = age;
    }

    @Scheduled(fixedDelayString = "${app.sweeper.interval}")
    void run() {
        orchestrator.sweep(age);
    }
}
