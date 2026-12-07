# 1. Reserve budget before charging

**Status:** accepted

## Context

Agents send payments concurrently. If the budget check and the charge are separate steps, two payments can
both pass the check and both be charged, overspending the budget. Checking after the charge is too late: the
money has already moved.

## Decision

The payment row and its reservation are written in one transaction. That transaction locks the agent row,
checks `spent + reserved + amount <= limit`, then adds the amount to `reserved`. Only after it commits does
any rail get called. On success the amount moves from `reserved` to `spent`. On failure the reservation is
released. A `CHECK (spent_minor + reserved_minor <= budget_limit_minor)` constraint backs this up in the
database, even if application code is wrong.

The lock is `FOR NO KEY UPDATE`, not `FOR UPDATE`. Inserting the payment already holds a key-share lock on the
agent row through the foreign key, and two concurrent payments taking `FOR UPDATE` after that deadlock.

## Consequences

- An agent can never be charged beyond its limit, whatever the concurrency (test T2).
- Money in flight counts against the budget, so an agent may be refused while earlier payments are still
  settling. That is the safe direction to be wrong in.
- Every payment from one agent serializes on one row. Fine for an agent; a hot spot at very high volume.
