<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Sqlite;

use GouveaTech\DataLayer\Connection;
use GouveaTech\DataLayer\ConnectionConfig;
use GouveaTech\Persistence\Exception\AfterCommitException;
use GouveaTech\Persistence\Transaction\TransactionManager;
use GouveaTech\Queues\Contract\HandlerResolverInterface;
use GouveaTech\Queues\Contract\JobHandlerInterface;
use GouveaTech\Queues\Dispatcher;
use GouveaTech\Queues\Driver\PdoQueueDriver;
use GouveaTech\Queues\Driver\PdoQueueSchema;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\HandlerResolutionException;
use GouveaTech\Queues\Exception\QueueDriverException;
use GouveaTech\Queues\Integration\Persistence\AfterCommitDispatcher;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\Middleware\JobMiddlewarePipeline;
use GouveaTech\Queues\QueueProcessor;
use GouveaTech\Queues\Retry\ExponentialRetryPolicy;
use GouveaTech\Queues\Tests\Support\DriverScenarios;
use GouveaTech\Queues\Tests\Support\FrozenClock;
use GouveaTech\Queues\Tests\Support\HookPdo;
use PDO;
use PHPUnit\Framework\TestCase;
use RuntimeException;

/** GT-FRAMEWORK-039: audit regressions on a real SQLite file shared by independent connections and processes. */
final class SqliteAuditTest extends TestCase
{
    use DriverScenarios;

    private string $path;
    private string $prefix;

    protected function setUp(): void
    {
        $this->path = sys_get_temp_dir() . DIRECTORY_SEPARATOR . 'gtq-audit-' . bin2hex(random_bytes(8)) . '.sqlite';
        $this->prefix = 'gtq_' . substr(bin2hex(random_bytes(4)), 0, 8) . '_';
        PdoQueueSchema::install($this->openPdo(), $this->prefix);
    }

    protected function tearDown(): void
    {
        gc_collect_cycles();
        foreach ([$this->path, $this->path . '-journal', $this->path . '-wal', $this->path . '-shm'] as $file) {
            if (is_file($file)) {
                @unlink($file);
            }
        }
    }

    public function testLeaseOwnershipRenewalAndRecoveryAcrossConnections(): void
    {
        $this->scenarioLeaseOwnershipRenewalAndRecovery($this->connect(...), 'audit', 'sqlite');
    }

    public function testConcurrentDeadLetterAndRetry(): void
    {
        $this->scenarioConcurrentDeadLetterAndRetry($this->connect(...), 'audit', 'sqlite');
    }

    public function testPayloadFidelityAcrossTransitions(): void
    {
        $this->scenarioPayloadFidelityAcrossTransitions($this->connect(...), 'audit', 'sqlite');
    }

    public function testIdempotencyAndDuplicates(): void
    {
        $this->scenarioIdempotencyAndDuplicates($this->connect(...), 'audit', 'sqlite');
    }

    public function testCorruptMessagesAreQuarantinedWithoutBlockingTheQueue(): void
    {
        $this->scenarioQuarantineOfCorruptMessages($this->connect(...), $this->overwritePayload(...), 'audit', 'sqlite');
        $invalid = $this->openPdo()->query('SELECT COUNT(*) FROM "' . $this->prefix . 'messages" WHERE status = \'invalid\'');
        self::assertNotFalse($invalid);
        self::assertSame(3, (int) $invalid->fetchColumn(), 'quarantined rows are kept for inspection');
    }

    public function testHostileQueueNamesAreRefused(): void
    {
        $this->scenarioHostileQueueNames($this->connect(...), 'sqlite');
    }

    public function testCallerTransactionIsNeverCommittedOrRolledBackByTheDriver(): void
    {
        $this->scenarioCallerTransaction($this->openPdo(...), $this->prefix, 'audit', 'sqlite');
    }

    public function testRealProcessesDrainWithoutDuplicates(): void
    {
        $this->scenarioProcessesDrainWithoutDuplicates($this->connect(), $this->workerEnvironment(), 'audit', 'sqlite', 4, 60);
    }

    public function testKilledWorkersNeverLoseMessages(): void
    {
        $this->scenarioKilledWorkers($this->connect(), $this->workerEnvironment(), 'audit', 'sqlite', true);
    }

    public function testDeadlocksAndBusyDatabasesAreRetriedBoundedly(): void
    {
        $pdo = new HookPdo('sqlite:' . $this->path, null, null, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
        $driver = new PdoQueueDriver($pdo, $this->prefix);
        $message = new Message('audit.job', [], 'audit');
        $driver->enqueue(Envelope::initial($message, self::at()));

        $pdo->injectedFailures = [['40001', 1213], ['HY000', 5]];
        $lease = $driver->reserve('audit', self::token('a'), self::at(), self::at('+10 seconds'));
        self::assertSame($message->id, $lease?->envelope->message->id, 'two transient failures are retried');
        self::assertFalse($pdo->inTransaction());

        $pdo->injectedFailures = [['40001', 1213]];
        self::assertSame(1, $driver->recoverExpired(self::at('+10 seconds'), 5), 'recovery retries a deadlock');

        $pdo->injectedFailures = [['40001', 1213], ['40001', 1213], ['40001', 1213]];
        try {
            $driver->reserve('audit', self::token('b'), self::at('+10 seconds'), self::at('+20 seconds'));
            self::fail('Retries must be bounded.');
        } catch (QueueDriverException $failure) {
            self::assertStringNotContainsString('injected', $failure->getMessage(), 'database text is never exposed');
        }
        self::assertFalse($pdo->inTransaction());
        $pdo->injectedFailures = [['42S02', 1146]];
        try {
            $driver->reserve('audit', self::token('b'), self::at('+10 seconds'), self::at('+20 seconds'));
            self::fail('A permanent error is not retried.');
        } catch (QueueDriverException) {
            self::assertSame([], $pdo->injectedFailures);
        }
        $pdo->injectedFailures = [];
        $again = $driver->reserve('audit', self::token('c'), self::at('+10 seconds'), self::at('+20 seconds'));
        self::assertSame(2, $again?->envelope->attempt, 'failed reservations left no partial state');
    }

    public function testAfterCommitWithTheRealDriverDispatchesOnlyCommittedWork(): void
    {
        $business = Connection::connect(ConnectionConfig::sqlite($this->path));
        $business->executeStatement('PRAGMA foreign_keys = ON');
        $business->executeStatement('CREATE TABLE IF NOT EXISTS audit_parent (id INTEGER PRIMARY KEY)');
        $business->executeStatement('CREATE TABLE IF NOT EXISTS audit_orders (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL '
            . 'REFERENCES audit_parent(id) DEFERRABLE INITIALLY DEFERRED)');
        $transactions = new TransactionManager($business);
        $clock = new FrozenClock(self::at());
        $driver = $this->connect();
        $handlers = new class implements HandlerResolverInterface {
            public function resolve(string $handler): JobHandlerInterface
            {
                throw new HandlerResolutionException('Not processed in this test.');
            }
        };
        $processor = new QueueProcessor($driver, $handlers, new ExponentialRetryPolicy(), new JobMiddlewarePipeline([]), $clock);
        $observer = new class implements \GouveaTech\Queues\Contract\QueueEnqueueObserverInterface {
            /** @var list<string> */
            public array $ids = [];

            public function enqueued(Message $message, \GouveaTech\Queues\EnqueueResult $result): void
            {
                $this->ids[] = $message->id;
            }
        };
        $afterCommit = new AfterCommitDispatcher(new Dispatcher($driver, $processor, $clock, $observer), $transactions);
        $order = [];

        $committed = new Message('audit.after_commit', ['order' => 1], 'audit');
        $transactions->transaction(function () use ($business, $afterCommit, $committed, &$order): void {
            $business->executeStatement('INSERT INTO audit_parent (id) VALUES (1)');
            $business->executeStatement('INSERT INTO audit_orders (id, parent_id) VALUES (1, 1)');
            $afterCommit->dispatch($committed);
            self::assertSame(0, $this->storedCount($committed->id), 'nothing is enqueued before the commit');
            $order[] = 'body';
        });
        $order[] = 'after';
        self::assertSame(['body', 'after'], $order);
        $this->assertQueued($committed, 'a committed transaction dispatches its message');

        $rolledBack = new Message('audit.after_commit', ['order' => 2], 'audit');
        try {
            $transactions->transaction(function () use ($business, $afterCommit, $rolledBack): void {
                $business->executeStatement('INSERT INTO audit_orders (id, parent_id) VALUES (2, 1)');
                $afterCommit->dispatch($rolledBack);
                throw new RuntimeException('rollback fixture');
            });
        } catch (RuntimeException) {
            // expected
        }
        $this->assertNotQueued($rolledBack, 'a rolled-back transaction dispatches nothing');

        $commitFails = new Message('audit.after_commit', ['order' => 3], 'audit');
        try {
            $transactions->transaction(function () use ($business, $afterCommit, $commitFails): void {
                $business->executeStatement('INSERT INTO audit_orders (id, parent_id) VALUES (3, 999)');
                $afterCommit->dispatch($commitFails);
            });
            self::fail('The deferred foreign key must fail the COMMIT itself.');
        } catch (\Throwable $failure) {
            self::assertNotInstanceOf(AfterCommitException::class, $failure);
        }
        $this->assertNotQueued($commitFails, 'a failed COMMIT dispatches nothing');
        self::assertSame(0, $business->scalar('SELECT COUNT(*) FROM audit_orders WHERE id = 3'));

        $outer = new Message('audit.after_commit', ['order' => 'outer'], 'audit', 9);
        $inner = new Message('audit.after_commit', ['order' => 'inner'], 'audit', 9);
        $second = new Message('audit.after_commit', ['order' => 'second'], 'audit', 9);
        $transactions->transaction(function () use ($transactions, $afterCommit, $outer, $inner, $second): void {
            $afterCommit->dispatch($outer);
            try {
                $transactions->transaction(function () use ($afterCommit, $inner): void {
                    $afterCommit->dispatch($inner);
                    throw new RuntimeException('savepoint rollback fixture');
                });
            } catch (RuntimeException) {
                // the outer transaction continues
            }
            $afterCommit->dispatch($second);
        });
        $this->assertNotQueued($inner, 'a rolled-back savepoint discards its dispatch');
        self::assertSame([$committed->id, $outer->id, $second->id], $observer->ids, 'callbacks run in registration order after the outermost commit');
        $this->assertQueued($outer, 'outer dispatch');
        $this->assertQueued($second, 'dispatch after the savepoint');

        $lost = new Message('audit.after_commit', ['order' => 4], 'audit');
        $broken = new AfterCommitDispatcher(new Dispatcher(new PdoQueueDriver($this->openPdo(), 'gtq_missing_'), $processor, $clock), $transactions);
        try {
            $transactions->transaction(function () use ($business, $broken, $lost): void {
                $business->executeStatement('INSERT INTO audit_orders (id, parent_id) VALUES (4, 1)');
                $broken->dispatch($lost);
            });
            self::fail('A failed dispatch after commit must be reported.');
        } catch (AfterCommitException $failure) {
            self::assertCount(1, $failure->failures);
        }
        self::assertSame(1, $business->scalar('SELECT COUNT(*) FROM audit_orders WHERE id = 4'),
            'the business commit stays: afterCommit is not a transactional outbox');
        $this->assertNotQueued($lost, 'the message is lost when the dispatch fails after commit');
    }

    private function assertQueued(Message $message, string $what): void
    {
        $lease = $this->connect()->reserve($message->queue, self::token('q'), self::at(), self::at('+1 second'), $message->id);
        self::assertSame($message->id, $lease?->envelope->message->id, $what);
        $this->connect()->acknowledge($lease, self::at());
    }

    private function assertNotQueued(Message $message, string $what): void
    {
        self::assertNull($this->connect()->reserve($message->queue, self::token('q'), self::at(), self::at('+1 second'), $message->id), $what);
    }

    private function storedCount(string $id): int
    {
        $statement = $this->openPdo()->prepare('SELECT COUNT(*) FROM "' . $this->prefix . 'messages" WHERE message_id = :id');
        $statement->execute(['id' => $id]);

        return (int) $statement->fetchColumn();
    }

    private function openPdo(): PDO
    {
        return new PDO('sqlite:' . $this->path, null, null, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
    }

    private function connect(): PdoQueueDriver
    {
        return new PdoQueueDriver($this->openPdo(), $this->prefix);
    }

    private function overwritePayload(string $id, string $payload): void
    {
        $statement = $this->openPdo()->prepare('UPDATE "' . $this->prefix . 'messages" SET payload = :payload WHERE message_id = :id');
        $statement->execute(['payload' => $payload, 'id' => $id]);
    }

    /** @return array<string, string> */
    private function workerEnvironment(): array
    {
        return ['GTQ_DRIVER' => 'pdo', 'GTQ_PDO_DSN' => 'sqlite:' . $this->path, 'GTQ_PDO_PREFIX' => $this->prefix];
    }
}
