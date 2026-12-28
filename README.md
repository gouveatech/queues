# GouveaTech Queues

`gouveatech/queues` is the asynchronous message queue component for the GouveaTech PHP Framework. Version `0.2.1` is the current stable release. Install it with:

```text
composer require gouveatech/queues:^0.2.0
```

## Requirements

- PHP 8.1 through 8.5
- `gouveatech/core:^0.2.0` and `psr/container:^2.0`
- PDO is needed only for the PDO driver; install the PDO extension for the selected database.
- `ext-redis` is needed only for the Redis driver.
- Events `^0.2.0`, Multitenant `^0.2.0` and Persistence `^0.3.0` integrations are optional.

## License

Version `0.2.1` continues the source-available terms introduced in `0.2.0`: the MIT License, Commons Clause 1.0 and GouveaTech Commercial Integration and Attribution Addendum 1.0 in [LICENSE](LICENSE). It permits free use, modification and integration in commercial products and SaaS, while restricting sale of the Queues library or a substantially equivalent standalone derivative. Retain the original notices. The published `v0.1.0` release remains under the MIT terms distributed with that release.

## Quick start

Register handler services by stable application names. A payload can select only one of these names; it cannot request a PHP class to instantiate.

```php
use GouveaTech\Core\Config\ConfigRepository;
use GouveaTech\Core\Container\Container;
use GouveaTech\Queues\Contract\JobHandlerInterface;
use GouveaTech\Queues\Contract\QueueInterface;
use GouveaTech\Queues\Driver\SyncQueueDriver;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\Provider\QueuesServiceProvider;

$container = new Container();
$container->instance(WelcomeHandler::class, new WelcomeHandler());
(new QueuesServiceProvider(new SyncQueueDriver(), [
    'welcome.send' => WelcomeHandler::class,
]))->register($container, new ConfigRepository());

/** @var QueueInterface $queue */
$queue = $container->get(QueueInterface::class);
$receipt = $queue->dispatch(new Message('welcome.send', ['recipient' => 'person@example.test']));
```

The Sync driver runs due messages inline and stores pending work only in the current PHP process. It is for development and tests. It does not provide persistence or recovery after process exit. See [examples/basic.php](examples/basic.php) and [examples/pdo.php](examples/pdo.php).

## Persistent drivers

Create the PDO table through an application migration:

```php
PdoQueueSchema::install($pdo, 'gtq_');
$driver = new PdoQueueDriver($pdo, 'gtq_');
```

`PdoQueueSchema::install()` is an explicit, idempotent schema installer. Production applications should review its table and indexes, then put the DDL in their versioned migration system. Keep a distinct prefix for each installation. The schema contains message JSON, readiness and lease state, failure metadata, and a hashed idempotency key. It contains no exception messages.

`PdoQueueDriver` supports SQLite, MySQL and PostgreSQL. SQLite reserves under a write transaction; MySQL and PostgreSQL reserve with row locks and `SKIP LOCKED`, walking an index in delivery order so a locked candidate never makes the queue look empty. All state updates check the lease token and unexpired deadline. Deadlocks, serialization failures and a busy SQLite database are retried up to three times. Database errors are reported without including SQL parameters, payloads, DSNs or server error text.

Give workers their own PDO connection. `reserve()` refuses to run while a transaction is open on the same connection: it commits on its own, and it must never commit or roll back the caller's work. `enqueue()`, by contrast, may run inside the caller's transaction and then commits or rolls back with it; a duplicate idempotency key never aborts that transaction, PostgreSQL included. The DataLayer `Connection` does not expose its PDO handle, so a PDO queue cannot share a DataLayer transaction; use `AfterCommitDispatcher` for that case.

The stored payload is the envelope as enqueued and is never rewritten. The `attempt` and `available_at_ms` columns are authoritative. A row whose payload cannot be decoded, or belongs to another message or queue, is quarantined with status `invalid` and is never delivered; the next valid message is reserved instead. Inspect quarantined rows with SQL; `listFailed()` lists only the dead letter.

For Redis, pass a configured phpredis `Redis` or `RedisCluster` client:

```php
$driver = new RedisQueueDriver($redis, 'billing', ['default', 'emails']);
```

Redis state transitions run in Lua scripts. Keys use a namespace and per-queue hash tag, so one operation stays in one Redis Cluster slot. The Lua scripts never decode or re-encode JSON: attempt, priority and availability live in a separate `meta` hash, so payload numbers stay exact. Every queue that ever stored a message is kept in a namespace registry, and `recoverExpired()` visits all of them, including queues the current process never configured. IDs without a payload are removed from the ready sets, and undecodable entries are moved to the `invalid` sorted set instead of blocking the queue.

## Delivery, retries and failures

PDO and Redis provide **at-least-once** delivery. If a handler performs an external side effect and the process dies before acknowledgement, the message can run again. There is no exactly-once guarantee.

Two kinds of idempotency are different and must not be confused:

- **Enqueue idempotency** (the message idempotency key) prevents a second copy from being *stored* while the original is pending, leased or dead-lettered. After the original is acknowledged the key is released and may be used again.
- **Effect idempotency** is the handler's job: an external effect (payment, e-mail, API call) must be safe to repeat, for example with a business key checked in the application's own database.

`Message` is immutable. Payload and metadata accept JSON-compatible arrays and scalar values only, with limits on bytes, depth and node count. PHP objects, resources and arbitrary serialization are rejected. Handler identifiers are lowercase registry keys. Queue names allow 1–63 safe ASCII letters, digits, dots, underscores and hyphens. Priority ranges from 0 (lowest) to 9 (highest). `availableAt` schedules delivery in the future. Idempotency keys are scoped to the queue and typed tenant identity, so integer tenant `42` and text tenant `42` stay separate.

The retry policy counts handler deliveries. `ExponentialRetryPolicy` uses a configurable attempt limit, base and maximum delay, plus bounded jitter. Implement `NonRetryableJobExceptionInterface` for terminal job errors. The failed queue stores the exception class name, failed time and attempt; it never stores the exception message in diagnostics. `listFailed()` returns the original envelope, including payload, for operator recovery. Protect any application endpoint exposing failed work and apply its own operator authorization.

Set the lease duration longer than normal handler execution. A long handler calls `$context->renewLease($seconds)` periodically; the new deadline counts from now. Renewal throws `LeaseOwnershipException` once the lease expired or was recovered by another worker, and the handler should then stop. An acknowledgement after the lease expired is refused even if no other worker took the message: the deadline is a hard limit. `processNext()` recovers expired leases before reserving work; applications with queues that are idle after a restart should call `recoverExpired()` from their operational recovery command.

Lease deadlines are compared with each worker's clock. A worker whose clock runs ahead can recover a lease early, which causes an extra delivery but never lets two workers change the same delivery: the old owner's token is cleared on recovery. Keep worker clocks synchronized (NTP) and leave margin in the lease.

## Core, tenant, Events and Persistence integration

`QueuesServiceProvider` registers the queue services, explicit handler resolver and Core `JOB` ExecutionScope middleware. Each handler gets an isolated Core scope, including execution in Fibers.

Tenant identity in a message is an identity hint, not an authorization credential. Add `TenantContextMiddleware` with the application tenant registry to resolve the tenant again before handling. It activates Fiber-local tenant scope and restores the prior context on success or exception. A tenant-bearing message without tenant middleware fails closed. A tenant-free message also fails closed if its caller already has an active tenant scope, so it cannot inherit that context. Handlers still enforce their own authorization and company isolation.

`EventsQueueObserver` optionally emits a payload-free PSR-14 `MessageEnqueued` event. The queue write occurs before the observer runs; an observer failure is visible to the caller after the message is accepted.

`AfterCommitDispatcher` registers dispatch with the existing Persistence `TransactionManager`. The callback runs after the outermost commit, is discarded on rollback (including a failed savepoint), and callback failure is surfaced as Persistence `AfterCommitException` after the database has committed. This is not a transactional outbox and does not remove the crash gap between commit and enqueue.

## Development

```text
composer install
composer validate --strict
composer lint
composer test
composer analyse
composer audit --locked
composer demo
```

Run the real-service integration suite with `QUEUES_TEST_MYSQL_*`, `QUEUES_TEST_PGSQL_*` and `QUEUES_TEST_REDIS_*` environment variables set:

```text
composer test:integration
```

The integration suite uses real MySQL and PostgreSQL PDO connections and a real Redis server. It runs the same audit scenarios as the SQLite suite (ownership, renewal, recovery, dead letter, payload fidelity, idempotency, quarantine, hostile names), drains queues with six real worker processes, and kills workers while they hold a lease or are inside the reservation transaction. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/THREAT-MODEL.md](docs/THREAT-MODEL.md) and [docs/ai/README.md](docs/ai/README.md).
