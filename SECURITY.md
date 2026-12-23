# Security policy

Report a security issue privately through the [GitHub security advisory page](https://github.com/gouveatech/queues/security/advisories/new). Do not put credentials, production payloads or customer data in an issue.

The queue accepts JSON-compatible payloads only. It does not unserialize PHP objects or instantiate handler classes named by payload data. Failure records omit exception messages. Tenant identities are revalidated against an application registry before tenant scope activation; applications remain responsible for authorization and company-level access checks.

PDO and Redis drivers use atomic lease transitions guarded by an owner token. Persistent delivery is at-least-once, so handlers must make external side effects safe to repeat; enqueue idempotency keys do not make effects idempotent. Leases can be renewed by their owner. Corrupt or tampered stored messages are quarantined, never delivered. This component does not provide a transactional outbox, does not encrypt payloads at rest and does not authorize access to failed-message inspection.
