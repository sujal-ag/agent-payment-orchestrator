# Agent Payment Orchestrator

Move money safely across unreliable payment rails: never overspend, never pay twice, never lose track.

AI agents pay merchants through an MCP server or a REST API. Each payment settles on one of two rails, a
simulated card processor or an ERC-20 stablecoin on a local chain, and fails over between them only when it is
safe to do so.

## Results

From [results/chaos-20261207.md](results/chaos-20261207.md), produced by `./scripts/chaos.sh`:

| Measure | Value |
| --- | --- |
| HTTP requests (454 of them duplicate retries) | 1,454 |
| Payments succeeded / failed | 963 / 25 |
| Failovers between rails | 65 |
| Outcomes that were unknown, all later resolved | 166 |
| Simulated crashes | 201 |
| **Double charges** | **0** |
| Merchant webhook events delivered / dead | 988 / 0 |
| Reconciliation findings, real-time / daily | 0 / 0 |
| Latency p50 / p95 / p99 | 50 / 3,448 / 3,582 ms |

The run used a processor failing in every way it can (declines, outages, ambiguous 500s, timeouts, lost responses,
duplicate and missing webhooks) and merchant webhook receivers that start with an outage and then refuse 20% of
deliveries. Crashes were injected around rail calls and webhook deliveries. At the end every payment was final,
the database matched what each rail says it did, every merchant event had arrived, and both reconciliation jobs
found nothing. Latency includes the injected delays and timeouts. The results file lists the exact fault rates,
the limits of the run and the machine it ran on.

## Architecture

```
AI agent ──MCP──┐
                ├──> Payment API (Spring Boot)
HTTP client ────┘        │
                         ├── Ledger + budgets (Postgres)
                         ├── Orchestrator (state machine, failover)
                         │      ├── CardRail       → mock-processor (HTTP, fault injection)
                         │      └── StablecoinRail → Anvil chain (ERC-20 transfer)
                         ├── Background jobs (recovery sweeper, outbox dispatcher, reconciliation)
                         └── Webhooks in (from processor) / out (to merchants)

Prometheus scrapes /actuator/prometheus; Grafana shows the provisioned dashboard.
```

## How the guarantees are kept

**Never overspend.** A payment reserves its amount on the agent row, under a row lock, in the same transaction
that records it. A database check (`spent + reserved <= limit`) backs this up.

**Never pay twice.**
- `(agent, idempotency key)` is unique. A retry returns the existing payment, and the same key with a different
  body gets `409`.
- A partial unique index allows at most one in-flight attempt per payment, so failover cannot race an attempt
  whose outcome is still unknown. A second index allows at most one successful attempt.
- A timeout or ambiguous error marks an attempt `UNKNOWN`, never failed. The system fails over only on a definite
  failure that is safe to retry (`PROCESSOR_UNAVAILABLE`, `INSUFFICIENT_LIQUIDITY`), never on a decline.
- Card charges carry the attempt id as `Idempotency-Key`, so asking the processor again cannot create a second
  charge.

**Why a crash cannot double-pay on the stablecoin rail.** Before anything is broadcast, one transaction allocates
the next nonce under a row lock, signs the transfer offline, and stores the nonce, signed bytes and hash on the
attempt as `SUBMITTED`. After a crash, recovery looks the hash up. If there is a receipt, that is the outcome. If
not, recovery broadcasts *the same signed bytes* again. It never signs a new transaction for that attempt, and a
chain executes a given wallet nonce at most once. So the transfer happens once or not at all.

**Never lose track.** Every settlement writes balanced double-entry ledger rows. A deferred trigger rejects any
unbalanced transaction, and another makes the ledger append-only. No database transaction is held open across a
network call: a guard throws if one is. The recovery sweeper and the card webhook share one `resolveAttempt` path,
and whichever arrives first wins. Webhooks are verified (HMAC-SHA256, 5-minute window) and deduplicated, and they
only prompt a lookup, so late or out-of-order events cannot change a result.

**Merchants are told about every result.** The settlement transaction also writes an outbox event. A dispatcher
delivers it, signed, with exponential backoff and jitter. Delivery is at least once, and each event carries
`X-Event-Id` for the receiver to dedupe. After 12 failed attempts an event is `DEAD`, and an operator can redrive
it.

**Disagreements with the rails surface.** Every 2 minutes, recently finished payments are checked against each
rail's own record. Every day, the ledger is compared with the processor's settlement file and the chain's
`Transfer` events. Findings (`MISSING_IN_LEDGER`, `MISSING_ON_RAIL`, `AMOUNT_MISMATCH`, `STATUS_MISMATCH`) are
stored and counted. Reconciliation only reads from rails and never resends anything.

Each decision is written up in [docs/decisions/](docs/decisions/).

## Run it

```
docker compose up --build
```

| Service | Address |
| --- | --- |
| Payment API and MCP | http://localhost:8080 |
| Mock processor admin (fault injection) | http://localhost:8081 |
| Prometheus | http://localhost:9090 |
| Grafana dashboard (no login) | http://localhost:3000 |

```
curl -XPOST localhost:8080/admin/agents -H 'Content-Type: application/json' \
     -d '{"name":"demo","budget_limit_minor":5000}'          # returns the API key once
curl -XPOST localhost:8080/admin/merchants -H 'Content-Type: application/json' \
     -d '{"name":"shop","wallet_address":"0x70997970C51812dc3A010C7d01b50e0d17dc79C8",
          "webhook_url":"https://example.com/hook"}'          # returns the webhook secret once
curl -XPOST localhost:8080/v1/payments -H "Authorization: Bearer $KEY" -H 'Idempotency-Key: order-1' \
     -H 'Content-Type: application/json' -d '{"merchant_id":"'$MERCHANT'","amount_minor":1200}'
curl -XPOST localhost:8081/admin/faults -H 'Content-Type: application/json' -d '{"unavailable_rate":1}'
```

The last command takes the card processor down, so later payments fail over to the stablecoin rail.

**MCP:** streamable HTTP at `http://localhost:8080/mcp`, with `Authorization: Bearer <agent key>`. It has three
tools: `create_payment`, `get_payment` and `get_budget`.

**REST:** `POST /v1/payments`, `GET /v1/payments/{id}`, `GET /v1/budget`, `POST /webhooks/card`.

**Admin (local only):** `POST /admin/agents`, `POST /admin/merchants`, `POST /admin/reconciliation/realtime`,
`POST /admin/reconciliation/daily?date=YYYY-MM-DD`, `POST /admin/outbox/{id}/retry`.

## Tests

```
./mvnw verify          # JDK 21 and Docker; starts Postgres, Anvil and the mock processor
./scripts/chaos.sh     # the chaos run; writes results/chaos-YYYYMMDD.md
```

| # | Scenario | Proves |
| --- | --- | --- |
| T1 | 20 concurrent requests, one key | one payment, one charge |
| T2 | 30 concurrent requests, budget for 10 | exactly 10 succeed, charged total equals the budget |
| T3 | same key, different body | 409, nothing charged |
| T4 | card response lost | `UNKNOWN`, resolved to success, no second charge |
| T5 | card processor definitely down | fails over to stablecoin, one settlement |
| T6 | crash before and after broadcast | recovery sends the recorded transaction, never a second |
| T7 | ERC-20 transfer reverts | failed, reservation released |
| T8 | duplicate, late and forged webhooks | one resolution; bad signatures and stale timestamps refused |
| T9 | after every test | every ledger transaction balances; spent and reserved match the ledger and open payments |
| T10 | ledger rows deleted, settlement amount altered, charge missing or unknown | reconciliation reports exactly that finding |
| T11 | merchant receiver down, then up | every event delivered once it is back, signatures valid |

Other tests cover: an ambiguous 500 never fails over, a decline never fails over, an empty wallet fails over to
card, rail calls inside a transaction are refused, the MCP tools are idempotent, undeliverable events go dead and
can be redriven, and the metrics are published.

## Limitations

- The card processor is simulated, with state in memory. The chain is a local Anvil node with a test token.
- Single currency (USD), no FX, no on/off-ramps, no KYC, no refunds.
- The stablecoin rail uses one hot wallet whose key is Anvil's public development key.
- If the chain permanently rejects a signed transaction, its nonce is never used and later transfers wait behind
  it. Recovering means replacing that nonce, which is not built.
- Chaos crashes are exceptions thrown in-process, not killed processes. The chain itself was not fault-injected.
- Daily reconciliation splits by UTC day. A payment made just before midnight can still produce a finding that
  needs a person to look.
- Admin endpoints, the metrics endpoint and Grafana have no authentication. They are for local use only.
