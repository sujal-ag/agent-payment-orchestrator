# 5. Transactional outbox for merchant webhooks

**Status:** accepted

## Context

Merchants learn about payment results through webhooks. Sending the webhook inside the settlement
transaction holds locks across a network call (see 4). Sending it after commit loses it if the process dies in
between. Sending it before commit can announce a result that then rolls back.

## Decision

Settlement inserts an `outbox_events` row in the same transaction as the result. A dispatcher delivers due
events later. It claims a batch by moving `next_attempt_at` forward as a lease, in one statement with
`SKIP LOCKED`, then sends without holding any lock. A 2xx marks the event `DELIVERED`. Anything else schedules
a retry with exponential backoff and jitter. After 12 attempts (about half an hour) the event is `DEAD` and an
operator can redrive it. Each delivery is signed (HMAC-SHA256 over timestamp and body) and carries
`X-Event-Id`.

## Consequences

- An event exists exactly when its result exists. Delivery is at least once: a crash after sending but before
  marking means the event is sent again, so receivers must dedupe by event id (test T11 and the chaos run).
- Delivery is delayed by up to one dispatcher interval (2 s).
- The outbox table grows. Delivered events need archiving eventually.
