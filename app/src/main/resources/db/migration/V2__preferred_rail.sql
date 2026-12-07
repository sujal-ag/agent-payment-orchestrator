ALTER TABLE payments ADD COLUMN preferred_rail TEXT CHECK (preferred_rail IN ('CARD', 'STABLECOIN'));
CREATE INDEX open_attempts ON payment_attempts (updated_at) WHERE status IN ('PENDING', 'SUBMITTED', 'UNKNOWN');
