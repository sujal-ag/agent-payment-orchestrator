package dev.orchestrator.webhook;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Remembers which webhooks have arrived, so a duplicate delivery is recognised. */
@Component
public class InboundEvents {
    private final JdbcClient db;

    InboundEvents(JdbcClient db) {
        this.db = db;
    }

    /** True only the first time this event id is seen. */
    public boolean firstDelivery(String eventId) {
        return db.sql("""
                INSERT INTO inbound_webhook_events (event_id, source) VALUES (?, 'card')
                ON CONFLICT DO NOTHING""").param(eventId).update() == 1;
    }
}
