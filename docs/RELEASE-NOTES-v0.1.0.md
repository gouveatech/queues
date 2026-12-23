# gouveatech/queues v0.1.0

First stable release of the GouveaTech queue component for PHP 8.1–8.5 (MIT).

## Highlights

- Immutable, JSON-only messages and envelopes with byte, depth and node limits; no PHP object deserialization and no payload-selected classes.
- Drivers: Sync (development and tests), PDO (SQLite, MySQL 8.4, PostgreSQL 17) and Redis 7.4 (phpredis, Cluster hash tags).
- Atomic reservation, owner-token leases, lease renewal (`QueueDriverInterface::renew()`, `JobContext::renewLease()`), recovery of expired leases, retries with exponential backoff and deterministic jitter, dead letter and manual retry.
- Corrupt or tampered stored messages are quarantined (`invalid`) and never block the queue.
- Enqueue idempotency keys scoped by queue and typed tenant identity; PostgreSQL duplicates never abort the caller's transaction.
- MySQL reservations run in READ COMMITTED over an index in delivery order; deadlocks, serialization failures and busy SQLite databases are retried boundedly.
- Core `JOB` execution scopes, Fiber-safe tenant context (Multitenant), payload-free PSR-14 events (Events) and after-commit dispatch (Persistence) as optional integrations.

## Guarantees and limits

- Delivery is **at-least-once**. There is no exactly-once guarantee: handlers must make external effects safe to repeat. Enqueue idempotency is not effect idempotency.
- `AfterCommitDispatcher` dispatches after the outermost commit. It is **not** a transactional outbox: a crash or dispatch failure after the commit loses the message.
- Lease deadlines use each worker's clock; keep clocks synchronized.
- Payloads are not encrypted at rest; failed-message inspection has no built-in authorization.

## Verification

- Independent audit GT-FRAMEWORK-039: 10 defects fixed before this release; approved functional commit `31da63159c9017130a54a0cf45f5be75ab904743`.
- CI: PHP 8.1–8.5 on Ubuntu and Windows, real MySQL 8.4, PostgreSQL 17 and Redis 7.4, multi-process and crash tests, PHPStan max, Code Audit and Git metadata.

## Requirements

`php >=8.1 <8.6`, `gouveatech/core ^0.1.0`, `psr/container ^2.0`. PDO extensions and `ext-redis` only for the drivers you use.
