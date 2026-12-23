# Architecture

## Package boundaries

Queues depends at runtime on Core and PSR Container. Core remains independent of Queues. Events, Multitenant and Persistence are optional integrations, kept in separate namespaces. Workers, Scheduler and Notifications remain separate future components.

`Message` is the application request. `Envelope` adds creation, availability and delivery-attempt state. `Dispatcher` accepts messages; `QueueProcessor` reserves and runs one delivery. `HandlerRegistry` maps a safe lowercase name to a trusted container service ID. The resolver never instantiates a class selected by payload data.

`QueuesServiceProvider` binds the driver, clock, retry policy, registry and resolver, then places `CoreExecutionMiddleware` around the configured middleware. Core closes each `JOB` ExecutionScope when the callback returns or throws. Core's scope stack is Fiber-local.

## Driver state machine

```text
ready --reserve(attempt + 1, lease)--> leased
leased --renew(owner, before expiry)--> leased with a later deadline
leased --acknowledge(owner, before expiry)--> removed
leased --release(owner, before expiry)--> ready at retry time
leased --fail(owner, before expiry)--> failed
leased --lease expiry, attempts remain--> ready now
leased --lease expiry, attempts exhausted--> failed
failed --retryFailed--> ready with attempt counter reset
ready  --reserve finds an undecodable or foreign payload--> invalid (quarantine, never delivered)
```

PDO stores one row per message and conditionally changes state with a lease token and deadline. The payload column keeps the envelope as enqueued; `attempt` and `available_at_ms` are authoritative, so every transition except reservation is one guarded `UPDATE` or `DELETE` that never decodes JSON. Reservation runs in its own transaction (refused when the caller has one open on the same connection) and is retried on deadlocks. SQLite obtains an immediate write transaction before selecting; MySQL and PostgreSQL use `FOR UPDATE SKIP LOCKED` over the `ready_idx` index, whose column order equals the reservation `ORDER BY` so the locking read stops at the first unlocked row. On MySQL the reservation transaction runs in READ COMMITTED, so concurrent reservations take record locks only, without gap locks. Redis stores the immutable payload in a hash, attempt/priority/availability in a `meta` hash and lease state in sorted sets; each change is one Lua script that never decodes JSON. Redis queue keys share one hash tag. The Sync driver has only process-local arrays and deliberately has no recovery or persistence guarantee.

All persistent drivers provide at-least-once delivery. A process can finish a side effect and die before acknowledging; after lease expiry the handler may run again. A lease token fences stale owners from changing queue state but cannot roll back an external side effect. Idempotency fingerprints include the typed tenant identity and are also scoped by queue.

## Payload and failure data

Envelope JSON is validated when created and decoded. Only arrays, strings, finite numbers, booleans and null are accepted. Payload and metadata have byte, depth and node limits. Metadata keys are strings. Drivers bind SQL values and use fixed Lua programs. Stored failure data includes attempt, time and exception class name, not exception message or stack trace.

## Tenant execution

Tenant identity is stored as a typed ID. `TenantContextMiddleware` looks it up again from the configured registry, rejects unknown or disabled tenants and enters Multitenant's Fiber-local `TenantScope`. The scope is unwound in `finally`, including when the handler throws. A tenant-free job is rejected if it would inherit an active tenant scope from its caller. This establishes context only; it does not establish authorization. Applications must enforce tenant access at each data boundary.

## Optional event and transaction bridges

`EventsQueueObserver` emits a payload-free `MessageEnqueued` event after the driver accepts an enqueue. Observer exceptions are returned to the caller even though the enqueue may already have succeeded.

`AfterCommitDispatcher` uses Persistence `TransactionManager::afterCommit()`. Nested callbacks follow the transaction manager's savepoint semantics. A callback error becomes `AfterCommitException` after commit and must not lead the caller to retry the database transaction. There is still a crash window after commit and before queue enqueue; use a future transactional outbox when that stronger guarantee is required.

## Schema and operations

`PdoQueueSchema::install()` creates a prefixed `messages` table and indexes for ready work, expired leases, failed work and idempotency. Applications should translate this DDL into their migration system and apply it before switching a deployment to the PDO driver. Keep queue storage migrations separate from package installation.

`processNext()` recovers expired leases before reserving a due message. Call `recoverExpired()` from a maintenance command as well when a queue could remain idle after workers restart. For Redis, the namespace keeps a registry set of every queue that stored a message; recovery visits those queue-specific key slots without scanning unrelated Redis keys. The registry lives in its own slot and is written before the first message of a queue.

## Contract change in 0.1.0 (audit 039)

`QueueDriverInterface::renew(Lease, DateTimeImmutable $leaseUntil, DateTimeImmutable $now): Lease` was added so long handlers can keep their lease. Custom drivers must implement it; the bundled Sync, PDO and Redis drivers do. The change lands before the first release, so no published version is affected.
