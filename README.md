# Agent Payment Orchestrator

Move money safely across unreliable payment rails: never overspend, never pay twice, never lose track.

**Status:** Phase 1 in progress. Done: schema, budgets, ledger, idempotency, REST. Payments stay
`RESERVED` until the rails are built.

    ./mvnw verify          # needs JDK 21 and Docker
    docker compose up      # API on localhost:8080
