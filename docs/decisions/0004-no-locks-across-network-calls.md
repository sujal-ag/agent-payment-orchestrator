# 4. No database transaction or lock held across a network call

**Status:** accepted

## Context

A rail call can take seconds or hang until a timeout. A transaction held open during it keeps its row locks
and a pooled connection the whole time. Under load the pool runs dry and unrelated requests fail.

## Decision

Every state change is a short transaction with no network call inside it: mark the attempt `SUBMITTED`,
commit, call the rail, then record the result in a new transaction. Rail methods call `TxGuard`, which throws
if a transaction is active. Background jobs claim work with a single
`UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)` statement that also leases it, so no lock
outlives the claim.

## Consequences

- A slow rail slows only its own payments (a test checks that rail calls inside a transaction are refused).
- The state between transactions is visible and must be safe on its own. That is why `SUBMITTED` is written
  before the call and why the sweeper exists: a crash between two transactions leaves a state recovery
  understands.
- More round trips to the database per payment than one big transaction would need.
