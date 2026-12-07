CREATE TABLE agents (
    id                 UUID PRIMARY KEY,
    name               TEXT   NOT NULL,
    api_key_hash       TEXT   NOT NULL UNIQUE,
    budget_limit_minor BIGINT NOT NULL CHECK (budget_limit_minor >= 0),
    spent_minor        BIGINT NOT NULL DEFAULT 0 CHECK (spent_minor >= 0),
    reserved_minor     BIGINT NOT NULL DEFAULT 0 CHECK (reserved_minor >= 0),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT within_budget CHECK (spent_minor + reserved_minor <= budget_limit_minor)
);

CREATE TABLE merchants (
    id             UUID PRIMARY KEY,
    name           TEXT NOT NULL,
    webhook_url    TEXT,
    webhook_secret TEXT,
    wallet_address TEXT
);

CREATE TABLE payments (
    id              UUID PRIMARY KEY,
    agent_id        UUID   NOT NULL REFERENCES agents,
    merchant_id     UUID   NOT NULL REFERENCES merchants,
    amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
    currency        TEXT   NOT NULL DEFAULT 'USD' CHECK (currency = 'USD'),
    idempotency_key TEXT   NOT NULL,
    request_hash    TEXT   NOT NULL,
    status          TEXT   NOT NULL CHECK (status IN ('RESERVED', 'PROCESSING', 'SUCCEEDED', 'FAILED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (agent_id, idempotency_key)
);

CREATE TABLE payment_attempts (
    id             UUID PRIMARY KEY,
    payment_id     UUID NOT NULL REFERENCES payments,
    rail           TEXT NOT NULL CHECK (rail IN ('CARD', 'STABLECOIN')),
    attempt_no     INT  NOT NULL CHECK (attempt_no BETWEEN 1 AND 2),
    status         TEXT NOT NULL CHECK (status IN ('PENDING', 'SUBMITTED', 'UNKNOWN', 'SUCCEEDED', 'FAILED_DEFINITE')),
    rail_reference TEXT,
    failure_code   TEXT,
    nonce          BIGINT,
    signed_tx      TEXT,
    tx_hash        TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (payment_id, attempt_no),
    UNIQUE (payment_id, rail)
);

-- The database itself forbids two in-flight attempts for one payment.
CREATE UNIQUE INDEX one_open_attempt ON payment_attempts (payment_id)
    WHERE status IN ('PENDING', 'SUBMITTED', 'UNKNOWN');
-- ...and two successful ones.
CREATE UNIQUE INDEX one_successful_attempt ON payment_attempts (payment_id)
    WHERE status = 'SUCCEEDED';

CREATE TABLE ledger_entries (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    txn_id       UUID   NOT NULL,
    payment_id   UUID   NOT NULL REFERENCES payments,
    account      TEXT   NOT NULL,
    direction    TEXT   NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ledger_by_txn ON ledger_entries (txn_id);

-- Checked at commit: debits and credits of every transaction must be equal.
CREATE FUNCTION assert_txn_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT sum(CASE direction WHEN 'DEBIT' THEN amount_minor ELSE -amount_minor END)
          FROM ledger_entries WHERE txn_id = NEW.txn_id) <> 0 THEN
        RAISE EXCEPTION 'ledger transaction % is not balanced', NEW.txn_id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END $$;

CREATE CONSTRAINT TRIGGER ledger_balanced AFTER INSERT ON ledger_entries
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION assert_txn_balanced();

-- The ledger is append-only.
CREATE FUNCTION forbid_ledger_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger entries are append-only';
END $$;

CREATE TRIGGER ledger_append_only BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION forbid_ledger_change();

CREATE TABLE wallet_nonces (
    wallet_address TEXT PRIMARY KEY,
    next_nonce     BIGINT NOT NULL CHECK (next_nonce >= 0)
);

CREATE TABLE inbound_webhook_events (
    event_id    TEXT PRIMARY KEY,
    source      TEXT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
