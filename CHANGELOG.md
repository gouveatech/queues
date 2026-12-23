# Changelog

## 0.1.0 — 2026-12-23

First stable release. Release notes: [docs/RELEASE-NOTES-v0.1.0.md](docs/RELEASE-NOTES-v0.1.0.md).

- Added immutable JSON-safe messages, envelopes, typed handlers and explicit handler registration.
- Added Sync, PDO (SQLite/MySQL/PostgreSQL) and optional Redis queue drivers.
- Added priorities, delayed messages, idempotent enqueue keys, leases, retries, dead-letter handling and recovery.
- Added Core execution scopes, optional tenant, PSR-14 Events and Persistence after-commit integrations.
- Added unit, SQLite, transactional and real-service integration coverage.

### Independent audit GT-FRAMEWORK-039

- Reservation refuses a transaction open on the same PDO connection instead of rolling the caller's work back; enqueue follows the caller's transaction.
- Stored payloads are immutable; PDO columns and a Redis `meta` hash hold attempt and availability, so recovery and retry never decode JSON and Redis Lua never re-encodes numbers (large integers and floats were corrupted).
- Undecodable or foreign stored messages are quarantined (`invalid`) instead of blocking every reservation and recovery.
- Every message the constructor accepts decodes again: envelope depth and node headroom; dates limited to 1970–9999.
- The PDO ready index matches the reservation order, so a locked candidate no longer makes a MySQL queue look empty.
- PostgreSQL duplicate idempotency keys no longer abort the caller's transaction; deadlocks, serialization failures and busy SQLite databases are retried boundedly; recovery and manual retry are single guarded updates.
- Added lease renewal: `QueueDriverInterface::renew()` (contract change for custom drivers) and `JobContext::renewLease()`.
- Redis keeps a persisted queue registry, so recovery covers queues the process never configured, and removes orphan IDs.
- Added shared driver scenarios, multi-process and crash tests, afterCommit tests with the real driver and tenant tests across Fibers; CI runs the Code Audit.

Published as the annotated tag `v0.1.0`, a GitHub Release with ZIP and SHA-256 checksum, and on Packagist. No Git tag, GitHub Release or Packagist registration has been created.
