package dev.mockprocessor;

import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
class ChargeController {

    record ChargeRequest(String reference, long amountMinor) {}
    record Charge(String id, String reference, long amountMinor, String status, String failureCode) {}

    /** Keyed by Idempotency-Key. computeIfAbsent makes one key produce at most one charge. */
    private final Map<String, Charge> charges = new ConcurrentHashMap<>();
    private final Webhooks webhooks;
    private volatile Faults faults = Faults.NONE;

    ChargeController(Webhooks webhooks) {
        this.webhooks = webhooks;
    }

    @PostMapping("/charges")
    ResponseEntity<Object> charge(@RequestHeader("Idempotency-Key") String key, @RequestBody ChargeRequest request) {
        Faults f = faults;
        pause(f.latencyMs());
        Charge existing = charges.get(key);
        if (existing != null) {
            return ResponseEntity.ok(existing);
        }
        if (chance(f.unavailableRate())) {
            return ResponseEntity.status(503).body(Map.of("code", "PROCESSOR_UNAVAILABLE"));
        }
        if (chance(f.errorRate())) {
            if (chance(0.5)) {
                apply(key, request, f);
            }
            return ResponseEntity.status(500).body(Map.of("code", "INTERNAL_ERROR"));
        }
        if (chance(f.timeoutRate())) {
            pause(f.hangMs());
        }
        Charge charge = apply(key, request, f);
        if (chance(f.lostResponseRate())) {
            pause(f.hangMs());
        }
        return ResponseEntity.ok(charge);
    }

    @GetMapping(value = "/charges", params = "reference")
    ResponseEntity<Charge> lookup(@RequestParam String reference) {
        return charges.values().stream().filter(c -> c.reference().equals(reference)).findFirst()
                .map(ResponseEntity::ok).orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/admin/faults")
    Faults faults(@RequestBody Faults next) {
        faults = next;
        return next;
    }

    @PostMapping("/admin/webhook-url")
    void webhookUrl(@RequestBody Map<String, String> body) {
        webhooks.url = body.get("url");
    }

    @GetMapping("/admin/charges")
    Collection<Charge> all() {
        return charges.values();
    }

    private Charge apply(String key, ChargeRequest request, Faults f) {
        boolean[] created = {false};
        Charge charge = charges.computeIfAbsent(key, k -> {
            created[0] = true;
            boolean declined = chance(f.declineRate());
            return new Charge("ch_" + UUID.randomUUID(), request.reference(), request.amountMinor(),
                    declined ? "declined" : "succeeded", declined ? "CARD_DECLINED" : null);
        });
        if (created[0]) {
            webhooks.send("evt_" + UUID.randomUUID(),
                    charge.status().equals("succeeded") ? "charge.succeeded" : "charge.failed",
                    charge.reference(), f);
        }
        return charge;
    }

    private static boolean chance(double rate) {
        return ThreadLocalRandom.current().nextDouble() < rate;
    }

    private static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
