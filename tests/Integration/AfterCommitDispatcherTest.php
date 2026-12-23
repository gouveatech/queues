<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Integration;

use GouveaTech\DataLayer\Connection;
use GouveaTech\DataLayer\ConnectionConfig;
use GouveaTech\Persistence\Exception\AfterCommitException;
use GouveaTech\Persistence\Transaction\TransactionManager;
use GouveaTech\Queues\Contract\FailedQueueInterface;
use GouveaTech\Queues\Contract\QueueInterface;
use GouveaTech\Queues\DispatchReceipt;
use GouveaTech\Queues\Integration\Persistence\AfterCommitDispatcher;
use GouveaTech\Queues\Message;
use GouveaTech\Queues\ProcessingResult;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class AfterCommitDispatcherTest extends TestCase
{
    public function testCommitDispatchesOnceAndRollbackDiscardsCallback(): void
    {
        $connection = Connection::connect(ConnectionConfig::sqlite());
        $transactions = new TransactionManager($connection);
        $queue = new RecordingQueue();
        $afterCommit = new AfterCommitDispatcher($queue, $transactions);
        $message = new Message('integration.after_commit');

        $transactions->transaction(function () use ($afterCommit, $message, $queue): void {
            $afterCommit->dispatch($message);
            self::assertSame([], $queue->messages);
        });
        self::assertSame([$message->id], array_map(static fn (Message $item): string => $item->id, $queue->messages));

        try {
            $transactions->transaction(function () use ($afterCommit): void {
                $afterCommit->dispatch(new Message('integration.rollback'));
                throw new RuntimeException('rollback fixture');
            });
        } catch (RuntimeException) {
            self::assertCount(1, $queue->messages);
        }
    }

    public function testNestedRollbackDiscardsOnlyCallbacksRegisteredInsideItsSavepoint(): void
    {
        $transactions = new TransactionManager(Connection::connect(ConnectionConfig::sqlite()));
        $queue = new RecordingQueue();
        $afterCommit = new AfterCommitDispatcher($queue, $transactions);
        $outer = new Message('integration.outer');
        $inner = new Message('integration.inner');

        $transactions->transaction(function () use ($transactions, $afterCommit, $outer, $inner): void {
            $afterCommit->dispatch($outer);
            try {
                $transactions->transaction(function () use ($afterCommit, $inner): void {
                    $afterCommit->dispatch($inner);
                    throw new RuntimeException('savepoint rollback fixture');
                });
            } catch (RuntimeException) {
                // The outer transaction remains active; the rolled-back savepoint callback must be discarded.
            }
        });

        self::assertSame([$outer->id], array_map(static fn (Message $item): string => $item->id, $queue->messages));
    }

    public function testPostCommitDispatchFailureIsObservableAfterDatabaseCommit(): void
    {
        $connection = Connection::connect(ConnectionConfig::sqlite());
        $connection->executeStatement('CREATE TABLE after_commit_probe (value INTEGER NOT NULL)');
        $transactions = new TransactionManager($connection);
        $queue = new RecordingQueue(true);
        $afterCommit = new AfterCommitDispatcher($queue, $transactions);

        try {
            $transactions->transaction(function () use ($connection, $afterCommit): void {
                $connection->executeStatement('INSERT INTO after_commit_probe (value) VALUES (1)');
                $afterCommit->dispatch(new Message('integration.failure'));
            });
            self::fail('A failed after-commit dispatch should be observable.');
        } catch (AfterCommitException $failure) {
            self::assertCount(1, $failure->failures);
        }
        self::assertSame(1, $connection->scalar('SELECT COUNT(*) FROM after_commit_probe'));
        self::assertFalse($transactions->inTransaction());
    }
}

final class RecordingQueue implements QueueInterface
{
    /** @var list<Message> */
    public array $messages = [];

    public function __construct(private readonly bool $fail = false)
    {
    }

    public function dispatch(Message $message): DispatchReceipt
    {
        if ($this->fail) {
            throw new RuntimeException('observable queue dispatch failure');
        }
        $this->messages[] = $message;
        return new DispatchReceipt($message->id, false);
    }

    public function processNext(string $queue = 'default'): ?ProcessingResult
    {
        return null;
    }

    public function recoverExpired(): int
    {
        return 0;
    }

    public function failed(): FailedQueueInterface
    {
        throw new RuntimeException('Not used by this fixture.');
    }
}
