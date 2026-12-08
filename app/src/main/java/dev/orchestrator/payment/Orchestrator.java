package dev.orchestrator.payment;

import dev.orchestrator.common.ApiException;
import dev.orchestrator.common.CrashPoints;
import dev.orchestrator.rail.Attempt;
import dev.orchestrator.rail.RailName;
import dev.orchestrator.rail.SettlementRail;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/** Talks to rails between short transactions. Deliberately not transactional. */
@Service
public class Orchestrator {
    private static final Logger log = LoggerFactory.getLogger(Orchestrator.class);

    private final PaymentService payments;
    private final AttemptStore store;
    private final List<SettlementRail> rails;
    private final CrashPoints crash;
    private final PaymentMetrics metrics;

    Orchestrator(PaymentService payments, AttemptStore store, List<SettlementRail> rails, CrashPoints crash,
            PaymentMetrics metrics) {
        this.metrics = metrics;
        this.payments = payments;
        this.store = store;
        this.rails = rails;
        this.crash = crash;
    }

    /** Entry point for REST and MCP. A replayed key returns the existing payment and never re-executes. */
    public PaymentService.Created pay(UUID agentId, UUID merchantId, long amountMinor, String key, RailName preferred) {
        var sample = metrics.start();
        String outcome = "error";
        try {
            var result = execute(agentId, merchantId, amountMinor, key, preferred);
            outcome = result.replayed() ? "replayed" : result.payment().status().toLowerCase();
            return result;
        } catch (ApiException e) {
            outcome = "rejected";
            throw e;
        } finally {
            metrics.paymentLatency(sample, outcome);
        }
    }

    private PaymentService.Created execute(UUID agentId, UUID merchantId, long amountMinor, String key,
            RailName preferred) {
        var created = payments.create(agentId, merchantId, amountMinor, key, preferred);
        if (created.replayed()) {
            return created;
        }
        UUID id = created.payment().id();
        try {
            store.start(id, rails).ifPresent(this::drive);
        } catch (RuntimeException e) {
            // The payment is committed. Reporting an error would invite a retry; the sweeper finishes the job.
            log.warn("Payment {} left for the sweeper", id, e);
        }
        var view = payments.get(agentId, id);
        return new PaymentService.Created(new Payment(id, agentId, merchantId, amountMinor, view.currency(),
                view.status()), false);
    }

    /** Sends a PENDING attempt. */
    void drive(UUID attemptId) {
        var attempt = store.find(attemptId);
        if (!attempt.status().equals("PENDING")) {
            return;
        }
        var rail = rail(attempt.rail());
        store.markSubmitted(attemptId, rail.prepare(attempt));
        crash.at("before-submit");
        var result = rail.submit(store.find(attemptId));
        crash.at("after-submit");
        store.record(attemptId, result, rails).ifPresent(this::drive);
    }

    /** Called by the sweeper and the card webhook. Whoever is first wins; the other does nothing. */
    public void resolveAttempt(UUID attemptId) {
        Optional<Attempt> found = store.findOptional(attemptId);
        if (found.isEmpty() || !List.of("SUBMITTED", "UNKNOWN").contains(found.get().status())) {
            return;
        }
        var result = rail(found.get().rail()).lookup(found.get());
        store.record(attemptId, result, rails).ifPresent(this::drive);
    }

    /** One recovery pass over everything that has been quiet for longer than {@code age}. */
    public void sweep(Duration age) {
        for (UUID payment : store.unstarted(age)) {
            safely(payment, () -> store.start(payment, rails).ifPresent(this::drive));
        }
        for (UUID attempt : store.claimStale(age)) {
            safely(attempt, () -> {
                drive(attempt);          // acts only if PENDING
                resolveAttempt(attempt); // acts only if SUBMITTED or UNKNOWN
            });
        }
    }

    private void safely(UUID id, Runnable work) {
        try {
            work.run();
        } catch (RuntimeException e) {
            log.warn("Recovery of {} failed, will retry", id, e);
        }
    }

    private SettlementRail rail(RailName name) {
        return rails.stream().filter(r -> r.name() == name).findFirst()
                .orElseThrow(() -> new IllegalStateException("Rail " + name + " is not configured"));
    }
}
