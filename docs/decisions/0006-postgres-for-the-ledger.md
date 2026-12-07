# 6. Postgres, not a document database, for the ledger

**Status:** accepted

## Context

The ledger must never be unbalanced, payments must never be duplicated, and budgets must never be
overspent. These are rules across several rows and tables, and they must hold under concurrency.

## Decision

Use PostgreSQL and enforce each rule in the database where possible:

- `UNIQUE (agent_id, idempotency_key)` for idempotency.
- Partial unique indexes for one in-flight and one successful attempt per payment.
- `CHECK` constraints for budgets and positive amounts.
- A deferred constraint trigger that rejects any ledger transaction whose debits and credits differ, checked
  at commit.
- A trigger that makes ledger rows append-only.

Multi-row changes (result, ledger rows, budget, outbox event) commit together or not at all.

## Consequences

- A bug in Java cannot produce an unbalanced ledger or a second successful attempt: the commit fails instead.
- Schema changes go through Flyway migrations.
- One primary database is a scaling limit. Past that point the ledger would be sharded, by agent for example,
  keeping each transaction inside one shard.
