# 7. Recovery sweeper, real-time reconciliation and daily reconciliation

**Status:** accepted

## Context

Webhooks get lost, processes crash, and rails make mistakes. Something has to finish what was interrupted,
and something independent has to check that the ledger matches reality.

## Decision

Three jobs, each safe to run on several instances:

1. **Recovery sweeper** (every 5 s). Attempts left in `PENDING`, `SUBMITTED` or `UNKNOWN` for more than 10 s
   are resolved through the same `resolveAttempt` path the card webhook uses. Payments committed but never
   started are started. It finishes work; it does not judge it.
2. **Real-time reconciliation** (every 2 min). Each payment that finished in the last 15 min, after a 1-minute
   settle delay, is checked against the rail's own record and against the ledger.
3. **Daily reconciliation** (hourly attempt for yesterday until it succeeds). One UTC day of the ledger
   against the processor's settlement file and the chain's `Transfer` events from the hot wallet.

Findings are `MISSING_IN_LEDGER`, `MISSING_ON_RAIL`, `AMOUNT_MISMATCH` or `STATUS_MISMATCH`. They are stored
and counted, not repaired automatically. Reconciliation only reads from rails: it uses `inspect`, which never
resends anything. A scheduled run claims its period in `reconciliation_runs`, so it runs once across
instances.

## Consequences

- Interrupted payments finish within seconds without anyone noticing (tests T4, T6, T8).
- Disagreements with a rail surface within minutes, and again in the daily file (test T10).
- Payments created near midnight can appear on different days on each side. Daily lookups use a one-day
  margin, but a boundary finding is still possible and needs a person to look.
