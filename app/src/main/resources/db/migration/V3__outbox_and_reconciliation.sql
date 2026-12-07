-- Events for merchants, written in the same transaction as the payment result they describe.
CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY,
    event_type      TEXT  NOT NULL,
    merchant_id     UUID  NOT NULL REFERENCES merchants,
    payload_json    JSONB NOT NULL,
    status          TEXT  NOT NULL CHECK (status IN ('PENDING', 'DELIVERED', 'DEAD')),
    attempts        INT   NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at    TIMESTAMPTZ
);
CREATE INDEX outbox_due ON outbox_events (next_attempt_at) WHERE status = 'PENDING';

-- One row per reconciliation run. A scheduled run claims its period, so two instances never both run it.
CREATE TABLE reconciliation_runs (
    id          UUID PRIMARY KEY,
    kind        TEXT NOT NULL CHECK (kind IN ('REALTIME', 'DAILY')),
    period      TEXT NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    findings    INT,
    UNIQUE (kind, period)
);

CREATE TABLE reconciliation_findings (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id       UUID  NOT NULL REFERENCES reconciliation_runs,
    rail         TEXT  NOT NULL CHECK (rail IN ('CARD', 'STABLECOIN')),
    kind         TEXT  NOT NULL CHECK (kind IN ('MISSING_IN_LEDGER', 'MISSING_ON_RAIL', 'AMOUNT_MISMATCH', 'STATUS_MISMATCH')),
    payment_id   UUID  REFERENCES payments,   -- empty when the rail moved money we have no record of
    details_json JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX findings_by_run ON reconciliation_findings (run_id);

-- When an attempt became UNKNOWN, to measure how long resolution takes.
ALTER TABLE payment_attempts ADD COLUMN unknown_at TIMESTAMPTZ;

CREATE INDEX ledger_by_payment ON ledger_entries (payment_id);
CREATE INDEX attempts_by_created ON payment_attempts (created_at);
