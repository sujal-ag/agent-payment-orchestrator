# 2. Never fail over on an unknown outcome

**Status:** accepted

## Context

A timeout or a 500 does not mean a charge failed. The processor may have charged the card and then lost the
response. Trying the other rail in that case pays the merchant twice.

## Decision

Each attempt has an explicit outcome: `SUCCEEDED`, `FAILED_DEFINITE` or `UNKNOWN`. Timeouts, resets and any
5xx without a guarantee are `UNKNOWN`. An unknown attempt is resolved by asking the rail what happened, never
by assuming. Failover happens only after `FAILED_DEFINITE` with a code that guarantees no money moved:
`PROCESSOR_UNAVAILABLE` (a 503 whose body promises nothing was charged) or `INSUFFICIENT_LIQUIDITY`. Declines
never fail over: the customer's bank said no, and another rail should not override that.

A partial unique index allows only one attempt per payment in `PENDING`, `SUBMITTED` or `UNKNOWN`. A second
allows only one `SUCCEEDED` attempt. The database refuses a double payment even if the code tries one.

## Consequences

- No double payments from ambiguous failures (tests T4, T5 and "ambiguous error never fails over").
- An unknown outcome delays the payment until it is resolved, usually seconds, sometimes longer. The agent
  sees `PROCESSING` and is told to check back rather than retry with a new key.
- Each rail must offer a reliable way to ask "what happened to this attempt?"
