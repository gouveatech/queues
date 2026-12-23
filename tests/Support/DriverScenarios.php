<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Support;

use DateTimeImmutable;
use GouveaTech\Queues\Contract\QueueDriverInterface;
use GouveaTech\Queues\Driver\PdoQueueDriver;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\Exception\InvalidMessageException;
use GouveaTech\Queues\Exception\LeaseExpiredException;
use GouveaTech\Queues\Exception\LeaseOwnershipException;
use GouveaTech\Queues\Exception\QueueDriverException;
use GouveaTech\Queues\FailureRecord;
use GouveaTech\Queues\Lease;
use GouveaTech\Queues\Message;
use PDO;
use Throwable;

/**
 * Driver-agnostic audit scenarios (GT-FRAMEWORK-039). Every scenario receives a factory that opens a new,
 * independent connection to the same storage, so "another worker" is a real second client, not the same object.
 */
trait DriverScenarios
{
    private static function token(string $character): string
    {
        return substr(hash('sha256', 'audit-token-' . $character), 0, 48);
    }

    private static function at(string $offset = '+0 seconds'): DateTimeImmutable
    {
        return (new DateTimeImmutable('2026-12-23T12:00:00.000Z'))->modify($offset);
    }

    /** @param callable(): mixed $operation */
    private function assertOwnershipRefused(callable $operation, string $what): void
    {
        try {
            $operation();
        } catch (LeaseOwnershipException) {
            $this->addToAssertionCount(1);

            return;
        }
        self::fail($what . ' must be refused as a lost lease.');
    }

    /** @param callable(): QueueDriverInterface $connect */
    private function scenarioLeaseOwnershipRenewalAndRecovery(callable $connect, string $queue, string $label): void
    {
        $workerA = $connect();
        $workerB = $connect();
        $message = new Message('audit.job', ['n' => 1], $queue);
        $workerA->enqueue(Envelope::initial($message, self::at()));
        $leaseA = $workerA->reserve($queue, self::token('a'), self::at(), self::at('+10 seconds'));
        self::assertNotNull($leaseA, $label);
        self::assertSame(1, $leaseA->envelope->attempt, $label);
        self::assertNull($workerB->reserve($queue, self::token('b'), self::at(), self::at('+10 seconds')), $label . ': double reservation');

        $forged = new Lease($leaseA->envelope, self::token('f'), $leaseA->expiresAt);
        $failure = new FailureRecord(1, self::at('+1 second'), \RuntimeException::class);
        $this->assertOwnershipRefused(fn () => $workerB->acknowledge($forged, self::at('+1 second')), $label . ': ACK with a wrong token');
        $this->assertOwnershipRefused(fn () => $workerB->renew($forged, self::at('+1 minute'), self::at('+1 second')), $label . ': renew with a wrong token');
        $this->assertOwnershipRefused(fn () => $workerB->release($forged, self::at(), $failure, self::at('+1 second')), $label . ': release with a wrong token');
        $this->assertOwnershipRefused(fn () => $workerB->fail($forged, $failure, self::at('+1 second')), $label . ': dead-letter with a wrong token');

        $renewed = $workerA->renew($leaseA, self::at('+30 seconds'), self::at('+5 seconds'));
        self::assertEquals(self::at('+30 seconds'), $renewed->expiresAt, $label);
        $same = $workerA->renew($renewed, self::at('+30 seconds'), self::at('+6 seconds'));
        self::assertEquals(self::at('+30 seconds'), $same->expiresAt, $label . ': renewal to the stored deadline');
        self::assertSame(0, $workerB->recoverExpired(self::at('+10 seconds'), 5), $label . ': a renewed lease is not recovered at its old deadline');
        self::assertNull($workerB->reserve($queue, self::token('b'), self::at('+10 seconds'), self::at('+1 minute')), $label);

        $this->assertOwnershipRefused(fn () => $workerA->acknowledge($renewed, self::at('+30 seconds')), $label . ': ACK after expiry');
        $this->assertOwnershipRefused(fn () => $workerA->renew($renewed, self::at('+2 minutes'), self::at('+30 seconds')), $label . ': renew after expiry');

        self::assertSame(1, $workerB->recoverExpired(self::at('+30 seconds'), 5), $label . ': expired lease recovery');
        self::assertSame(0, $workerA->recoverExpired(self::at('+30 seconds'), 5), $label . ': recovery is not repeated');
        $leaseB = $workerB->reserve($queue, self::token('b'), self::at('+30 seconds'), self::at('+90 seconds'));
        self::assertSame($message->id, $leaseB?->envelope->message->id, $label);
        self::assertSame(2, $leaseB->envelope->attempt, $label . ': the redelivery counts as a new attempt');
        // Worker A's clock lags behind: its old lease would still look valid to it, yet ownership moved to B.
        $this->assertOwnershipRefused(fn () => $workerA->acknowledge($renewed, self::at('+20 seconds')), $label . ': ACK after recovery by another worker');
        $this->assertOwnershipRefused(fn () => $workerA->release($renewed, self::at(), $failure, self::at('+20 seconds')), $label . ': release after recovery');
        $this->assertOwnershipRefused(fn () => $workerA->fail($renewed, $failure, self::at('+20 seconds')), $label . ': dead-letter after recovery');
        $workerB->acknowledge($leaseB, self::at('+31 seconds'));
        self::assertNull($workerA->reserve($queue, self::token('c'), self::at('+2 minutes'), self::at('+3 minutes')), $label . ': acknowledged for good');
    }

    /** @param callable(): QueueDriverInterface $connect */
    private function scenarioConcurrentDeadLetterAndRetry(callable $connect, string $queue, string $label): void
    {
        $workerA = $connect();
        $workerB = $connect();
        $message = new Message('audit.job', [], $queue);
        $workerA->enqueue(Envelope::initial($message, self::at()));
        $lease = $workerA->reserve($queue, self::token('a'), self::at(), self::at('+10 seconds'));
        self::assertNotNull($lease, $label);
        self::assertSame(1, $workerB->recoverExpired(self::at('+10 seconds'), 1), $label . ': exhausted lease goes to the dead letter');
        $failure = new FailureRecord(1, self::at('+5 seconds'), \RuntimeException::class);
        $this->assertOwnershipRefused(fn () => $workerA->fail($lease, $failure, self::at('+5 seconds')), $label . ': second dead-letter of the same delivery');
        $this->assertOwnershipRefused(fn () => $workerA->release($lease, self::at(), $failure, self::at('+5 seconds')), $label . ': release of a dead message');
        $failed = $workerA->listFailed($queue);
        self::assertCount(1, $failed, $label);
        self::assertSame(LeaseExpiredException::class, $failed[0]->failure->type, $label);
        self::assertSame(1, $failed[0]->failure->attempt, $label);
        self::assertSame(1, $failed[0]->envelope->attempt, $label);

        $results = [$workerA->retryFailed($message->id, self::at('+1 minute'), $queue), $workerB->retryFailed($message->id, self::at('+1 minute'), $queue)];
        self::assertSame([true, false], $results, $label . ': exactly one manual retry wins');
        self::assertSame([], $workerB->listFailed($queue), $label);
        self::assertNull($workerB->reserve($queue, self::token('b'), self::at('+59 seconds'), self::at('+2 minutes')), $label . ': retry honours its time');
        $retried = $workerB->reserve($queue, self::token('b'), self::at('+1 minute'), self::at('+2 minutes'));
        self::assertSame(1, $retried?->envelope->attempt, $label . ': a manual retry resets the attempt count');
        $workerB->acknowledge($retried, self::at('+1 minute'));
    }

    /** @param callable(): QueueDriverInterface $connect */
    private function scenarioPayloadFidelityAcrossTransitions(callable $connect, string $queue, string $label): void
    {
        $driver = $connect();
        $payload = ['max' => PHP_INT_MAX, 'min' => PHP_INT_MIN, 'beyond_double' => 9_007_199_254_740_993, 'tenth' => 0.1,
            'huge' => 1.0e300, 'one' => 1.0, 'third' => 1 / 3, 'text' => "a\u{00e7}\u{00e3}o \u{1F600} \"quoted\" \\slash",
            'digits' => '12345678901234567890', 'empty' => [], 'list' => [1, 2, 3], 'null' => null, 'bool' => false];
        $metadata = ['trace' => 'trace-1', 'sequence' => PHP_INT_MAX - 1];
        $message = new Message('audit.precision', $payload, $queue, 5, null, $metadata);
        $driver->enqueue(Envelope::initial($message, self::at()));
        $first = $driver->reserve($queue, self::token('a'), self::at(), self::at('+10 seconds'));
        self::assertSame($payload, $first?->envelope->message->payload, $label . ': after reservation');
        self::assertSame($metadata, $first->envelope->message->metadata, $label);
        $driver->release($first, self::at('+20 seconds'), new FailureRecord(1, self::at('+1 second'), \RuntimeException::class), self::at('+1 second'));
        self::assertNull($driver->reserve($queue, self::token('b'), self::at('+19 seconds'), self::at('+1 minute')), $label . ': backoff honoured');
        $second = $driver->reserve($queue, self::token('b'), self::at('+20 seconds'), self::at('+30 seconds'));
        self::assertSame(2, $second?->envelope->attempt, $label);
        self::assertSame($payload, $second->envelope->message->payload, $label . ': after release');
        self::assertEquals(self::at('+20 seconds'), $second->envelope->availableAt, $label . ': availability follows the retry');
        self::assertSame(1, $driver->recoverExpired(self::at('+30 seconds'), 5), $label);
        $third = $driver->reserve($queue, self::token('c'), self::at('+30 seconds'), self::at('+40 seconds'));
        self::assertSame(3, $third?->envelope->attempt, $label);
        self::assertSame($payload, $third->envelope->message->payload, $label . ': after recovery');
        $driver->fail($third, new FailureRecord(3, self::at('+31 seconds'), \RuntimeException::class), self::at('+31 seconds'));
        $failed = $driver->listFailed($queue);
        self::assertCount(1, $failed, $label);
        self::assertSame($payload, $failed[0]->envelope->message->payload, $label . ': in the dead letter');
        self::assertSame(3, $failed[0]->envelope->attempt, $label);
        self::assertSame(3, $failed[0]->failure->attempt, $label);
        self::assertEquals(self::at('+31 seconds'), $failed[0]->failure->failedAt, $label);
        self::assertTrue($driver->retryFailed($message->id, self::at('+1 minute'), $queue), $label);
        $fourth = $driver->reserve($queue, self::token('d'), self::at('+1 minute'), self::at('+2 minutes'));
        self::assertSame($payload, $fourth?->envelope->message->payload, $label . ': after manual retry');
        self::assertSame(5, $fourth->envelope->message->priority, $label);
        self::assertEquals(self::at(), $fourth->envelope->createdAt, $label);
        $driver->acknowledge($fourth, self::at('+1 minute'));
    }

    /** @param callable(): QueueDriverInterface $connect */
    private function scenarioIdempotencyAndDuplicates(callable $connect, string $queue, string $label): void
    {
        $driver = $connect();
        $other = $connect();
        $first = new Message('audit.job', ['n' => 1], $queue, 0, null, [], null, 'order-77');
        $retry = new Message('audit.job', ['n' => 2], $queue, 0, null, [], null, 'order-77');
        self::assertFalse($driver->enqueue(Envelope::initial($first, self::at()))->duplicate, $label);
        $pending = $other->enqueue(Envelope::initial($retry, self::at()));
        self::assertTrue($pending->duplicate, $label . ': duplicate while pending');
        self::assertSame($first->id, $pending->messageId, $label);
        try {
            $other->enqueue(Envelope::initial(new Message('audit.job', [], $queue, 0, null, [], null, null, $first->id), self::at()));
            self::fail($label . ': a second message with the same ID must be refused.');
        } catch (QueueDriverException) {
            $this->addToAssertionCount(1);
        }
        $lease = $driver->reserve($queue, self::token('a'), self::at(), self::at('+10 seconds'));
        self::assertTrue($other->enqueue(Envelope::initial($retry, self::at()))->duplicate, $label . ': duplicate while leased');
        self::assertNotNull($lease);
        $driver->fail($lease, new FailureRecord(1, self::at(), \RuntimeException::class), self::at());
        self::assertTrue($other->enqueue(Envelope::initial($retry, self::at()))->duplicate, $label . ': duplicate while dead-lettered');
        self::assertTrue($driver->retryFailed($first->id, self::at(), $queue));
        $again = $driver->reserve($queue, self::token('b'), self::at(), self::at('+10 seconds'));
        self::assertSame(['n' => 1], $again?->envelope->message->payload, $label . ': the first payload is the one kept');
        $driver->acknowledge($again, self::at());
        // Enqueue idempotency lasts while the message exists: after the ACK the key may be used again.
        self::assertFalse($other->enqueue(Envelope::initial($retry, self::at()))->duplicate, $label . ': key released after ACK');
        $last = $other->reserve($queue, self::token('c'), self::at(), self::at('+10 seconds'));
        self::assertNotNull($last);
        $other->acknowledge($last, self::at());
    }

    /**
     * @param callable(): QueueDriverInterface $connect
     * @param callable(string, string): void $overwritePayload stores raw text as the payload of a message ID
     */
    private function scenarioQuarantineOfCorruptMessages(callable $connect, callable $overwritePayload, string $queue, string $label): void
    {
        $driver = $connect();
        $poison = new Message('audit.job', ['n' => 'poison'], $queue, 9);
        $tampered = new Message('audit.job', ['n' => 'tampered'], $queue, 8);
        $good = new Message('audit.job', ['n' => 'good'], $queue, 0);
        foreach ([$poison, $tampered, $good] as $message) {
            $driver->enqueue(Envelope::initial($message, self::at()));
        }
        $overwritePayload($poison->id, '{"message":');
        $foreign = (new \GouveaTech\Queues\Codec\EnvelopeCodec())->encode(Envelope::initial(new Message('audit.other', [], $queue), self::at()));
        $overwritePayload($tampered->id, $foreign);

        $lease = $driver->reserve($queue, self::token('a'), self::at(), self::at('+10 seconds'));
        self::assertSame($good->id, $lease?->envelope->message->id, $label . ': corrupt rows must not block valid messages');
        $driver->acknowledge($lease, self::at());
        self::assertNull($driver->reserve($queue, self::token('b'), self::at(), self::at('+10 seconds')), $label . ': corrupt rows are never delivered');
        self::assertSame([], $driver->listFailed($queue), $label . ': quarantine is separate from the dead letter');

        $leasedThenCorrupted = new Message('audit.job', ['n' => 'late'], $queue);
        $driver->enqueue(Envelope::initial($leasedThenCorrupted, self::at()));
        self::assertNotNull($driver->reserve($queue, self::token('c'), self::at(), self::at('+10 seconds')));
        $overwritePayload($leasedThenCorrupted->id, 'not json');
        self::assertSame(1, $driver->recoverExpired(self::at('+10 seconds'), 5), $label . ': recovery never decodes payloads');
        self::assertNull($driver->reserve($queue, self::token('d'), self::at('+10 seconds'), self::at('+20 seconds')), $label);
        $healthy = new Message('audit.job', ['n' => 'after'], $queue);
        $driver->enqueue(Envelope::initial($healthy, self::at()));
        $after = $driver->reserve($queue, self::token('e'), self::at('+10 seconds'), self::at('+20 seconds'));
        self::assertSame($healthy->id, $after?->envelope->message->id, $label);
        $driver->acknowledge($after, self::at('+10 seconds'));
    }

    /** @param callable(): QueueDriverInterface $connect */
    private function scenarioHostileQueueNames(callable $connect, string $label): void
    {
        $driver = $connect();
        foreach (['', '../etc', "a\nb", 'a b', '{tag}', 'a:b', '*', str_repeat('q', 64), "\u{00e7}", '-leading'] as $name) {
            foreach ([
                fn () => $driver->reserve($name, self::token('a'), self::at(), self::at('+1 second')),
                fn () => $driver->listFailed($name),
                fn () => $driver->retryFailed('00000000-0000-4000-8000-000000000000', self::at(), $name),
            ] as $operation) {
                try {
                    $operation();
                    self::fail($label . ': hostile queue name accepted: ' . json_encode($name));
                } catch (InvalidMessageException) {
                    $this->addToAssertionCount(1);
                }
            }
            try {
                new Message('audit.job', [], $name);
                self::fail($label . ': hostile queue name accepted by Message: ' . json_encode($name));
            } catch (InvalidMessageException) {
                $this->addToAssertionCount(1);
            }
        }
    }

    /**
     * A reservation must not touch a transaction the caller opened on the same connection, and enqueue
     * inside it must follow its commit or rollback (a duplicate key must not abort it on PostgreSQL).
     *
     * @param callable(): PDO $openPdo
     */
    private function scenarioCallerTransaction(callable $openPdo, string $prefix, string $queue, string $label): void
    {
        $pdo = $openPdo();
        $driver = new PdoQueueDriver($pdo, $prefix);
        $observer = new PdoQueueDriver($openPdo(), $prefix);
        $existing = new Message('audit.job', ['n' => 0], $queue, 0, null, [], null, 'caller-key');
        $driver->enqueue(Envelope::initial($existing, self::at()));

        $pdo->beginTransaction();
        $inside = new Message('audit.job', ['n' => 1], $queue, 9);
        $driver->enqueue(Envelope::initial($inside, self::at()));
        $duplicate = $driver->enqueue(Envelope::initial(new Message('audit.job', [], $queue, 0, null, [], null, 'caller-key'), self::at()));
        self::assertTrue($duplicate->duplicate, $label);
        try {
            $driver->reserve($queue, self::token('a'), self::at(), self::at('+10 seconds'));
            self::fail($label . ': reservation inside a caller transaction must be refused.');
        } catch (QueueDriverException $failure) {
            self::assertStringContainsString('open transaction', $failure->getMessage(), $label);
        }
        self::assertTrue($pdo->inTransaction(), $label . ': the caller transaction must survive');
        $pdo->commit();
        $visible = $observer->reserve($queue, self::token('b'), self::at(), self::at('+10 seconds'), $inside->id);
        self::assertSame($inside->id, $visible?->envelope->message->id, $label . ': committed with the caller');
        $observer->acknowledge($visible, self::at());

        $pdo->beginTransaction();
        $rolledBack = new Message('audit.job', ['n' => 2], $queue, 9);
        $driver->enqueue(Envelope::initial($rolledBack, self::at()));
        $pdo->rollBack();
        self::assertNull($observer->reserve($queue, self::token('c'), self::at(), self::at('+10 seconds'), $rolledBack->id), $label . ': rolled back with the caller');
        $left = $observer->reserve($queue, self::token('d'), self::at(), self::at('+10 seconds'));
        self::assertSame($existing->id, $left?->envelope->message->id, $label);
        $observer->acknowledge($left, self::at());
    }

    /**
     * Real processes drain one queue together: every message is delivered exactly once to some worker while no
     * lease expires, and no worker ever sees another worker's reservation.
     *
     * @param array<string, string> $environment
     */
    private function scenarioProcessesDrainWithoutDuplicates(QueueDriverInterface $driver, array $environment, string $queue, string $label,
        int $workers = 4, int $messages = 60): void
    {
        $ids = [];
        for ($index = 0; $index < $messages; $index++) {
            $message = new Message('audit.job', ['n' => $index], $queue, $index % 10);
            $driver->enqueue(Envelope::initial($message, self::at()));
            $ids[] = $message->id;
        }
        $outputs = ProcessWorkers::run($environment + ['GTQ_QUEUE' => $queue], 'drain', $workers);
        $delivered = [];
        foreach ($outputs as $output) {
            foreach (preg_split('/\R/', trim($output)) ?: [] as $line) {
                if ($line !== '') {
                    $delivered[] = $line;
                }
            }
        }
        sort($ids);
        $unique = array_values(array_unique($delivered));
        sort($unique);
        self::assertCount(count($delivered), $unique, $label . ': a message was delivered twice');
        self::assertSame($ids, $unique, $label . ': every message is delivered');
        self::assertNull($driver->reserve($queue, self::token('z'), self::at(), self::at('+1 minute')), $label);
    }

    /**
     * A worker killed while it holds a lease, or in the middle of the reservation transaction, never loses the
     * message: the lease expires and another worker gets it; an interrupted transaction leaves no trace.
     *
     * @param array<string, string> $environment
     */
    private function scenarioKilledWorkers(QueueDriverInterface $driver, array $environment, string $queue, string $label, bool $stall): void
    {
        $held = new Message('audit.job', ['n' => 'held'], $queue, 9);
        $driver->enqueue(Envelope::initial($held, self::at()));
        $reserved = ProcessWorkers::startAndKill($environment + ['GTQ_QUEUE' => $queue], 'hold', 'held:');
        self::assertSame('held:' . $held->id, $reserved, $label . ': the killed worker had reserved the message');
        self::assertNull($driver->reserve($queue, self::token('a'), self::at(), self::at('+1 minute')), $label . ': still leased after the kill');
        self::assertSame(1, $driver->recoverExpired(self::at('+1 second'), 5), $label);
        $redelivered = $driver->reserve($queue, self::token('a'), self::at('+1 second'), self::at('+1 minute'));
        self::assertSame($held->id, $redelivered?->envelope->message->id, $label . ': redelivered after the crash');
        self::assertSame(2, $redelivered->envelope->attempt, $label);
        $driver->acknowledge($redelivered, self::at('+1 second'));

        if (!$stall) {
            return;
        }
        $interrupted = new Message('audit.job', ['n' => 'interrupted'], $queue, 9);
        $driver->enqueue(Envelope::initial($interrupted, self::at()));
        self::assertSame('stalled', ProcessWorkers::startAndKill($environment + ['GTQ_QUEUE' => $queue], 'stall', 'stalled'), $label);
        $lease = null;
        $deadline = microtime(true) + 20;
        // The database rolls the killed transaction back once it sees the connection close.
        while ($lease === null && microtime(true) < $deadline) {
            try {
                $lease = $driver->reserve($queue, self::token('b'), self::at(), self::at('+1 minute'));
            } catch (QueueDriverException) {
                $lease = null;
            }
            if ($lease === null) {
                usleep(50_000);
            }
        }
        self::assertSame($interrupted->id, $lease?->envelope->message->id, $label . ': an interrupted reservation leaves the message ready');
        self::assertSame(1, $lease->envelope->attempt, $label . ': the interrupted attempt was not counted');
        $driver->acknowledge($lease, self::at());
    }

    private static function failureMessage(Throwable $failure): string
    {
        return get_class($failure) . ': ' . $failure->getMessage();
    }
}
