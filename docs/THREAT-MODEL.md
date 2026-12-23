# Threat model

## Assets

- Message payload and metadata, which may contain application data.
- Tenant identity attached to a message.
- Queue state and lease ownership.
- Database and Redis connection credentials managed by the host application.

## Trust boundaries

- Producers can submit malformed payloads, handler names, queue names, IDs, priorities and idempotency keys.
- Persistent queue rows or Redis keys can be malformed or modified outside the driver.
- Workers can stop, pause beyond a lease, or fail while handling a message.
- A tenant identity is untrusted input until resolved by the application registry.

## Controls

- Payloads use validated JSON data with byte, nesting-depth and node-count limits; PHP object deserialization is absent.
- Handler selection uses an explicit registry and container service ID. Payload data never supplies a class name to instantiate.
- Queue, handler, ID, tenant, priority and idempotency fields are validated before enqueue and after decoding.
- SQL values use prepared statements. Table prefixes are validated identifiers. Redis state transitions use fixed Lua scripts and safe namespace keys.
- Lease state changes require both the current owner token and an unexpired deadline.
- Failure records omit payload, exception messages and stack traces. Lease debug output redacts its token and serialization is blocked.
- Tenant middleware resolves an exact typed tenant ID, rejects missing/inactive tenants and restores Fiber-local context after every exit path. Tenant-free jobs fail closed if they would inherit an active caller tenant scope.
- Idempotency fingerprints include typed tenant identity so tenants cannot suppress each other's same-key messages on a shared queue.

## Residual limits

- At-least-once delivery can repeat side effects after a worker dies before acknowledgement. Queue-level idempotency only deduplicates enqueue while the row remains stored; applications need idempotent handlers for external effects.
- Lease renewal is not implemented in this candidate. Configure a lease longer than typical handler execution and account for possible overlap after expiry.
- `afterCommit()` is not an outbox and has a commit-to-enqueue crash gap.
- Failed queue inspection returns the stored envelope, including payload, for reprocessing. The package has no user authorization layer; application administration endpoints must restrict it.
- Tenant context does not authorize data access. Application repositories and services must still enforce company or tenant boundaries.
- The package does not encrypt payloads at rest. Database and Redis access, backups and transport encryption are managed by the host application.
- Redis recovery visits configured queue names. A persisted queue omitted from startup configuration needs an explicit recovery command that registers that queue.
