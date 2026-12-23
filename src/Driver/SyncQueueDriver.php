<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Driver;

use DateTimeImmutable;
use GouveaTech\Queues\Contract\QueueDriverInterface;
use GouveaTech\Queues\DriverMode;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\EnqueueResult;
use GouveaTech\Queues\Exception\LeaseExpiredException;
use GouveaTech\Queues\Exception\LeaseOwnershipException;
use GouveaTech\Queues\Exception\QueueDriverException;
use GouveaTech\Queues\FailedMessage;
use GouveaTech\Queues\FailureRecord;
use GouveaTech\Queues\Lease;
use GouveaTech\Queues\IdempotencyKey;
use GouveaTech\Queues\QueueNames;
use GouveaTech\Queues\Timestamp;

/** Process-local, non-durable queue intended for development and deterministic tests. */
final class SyncQueueDriver implements QueueDriverInterface
{
    /** @var array<string, array{envelope: Envelope, status: string, token: ?string, expires: ?int, failure: ?FailureRecord}> */
    private array $records = [];

    /** @var array<string, string> */
    private array $idempotency = [];

    public function mode(): DriverMode
    {
        return DriverMode::INLINE;
    }

    public function enqueue(Envelope $envelope): EnqueueResult
    {
        $message = $envelope->message;
        $fingerprint = IdempotencyKey::fingerprint($message);
        $idem = $fingerprint === null ? null : $message->queue . ':' . $fingerprint;
        if ($idem !== null && isset($this->idempotency[$idem])) {
            return new EnqueueResult($this->idempotency[$idem], true);
        }
        if (isset($this->records[$message->id])) {
            throw new QueueDriverException('A message with this ID already exists in the synchronous queue.');
        }
        $this->records[$message->id] = ['envelope' => $envelope, 'status' => 'ready', 'token' => null, 'expires' => null, 'failure' => null];
        if ($idem !== null) {
            $this->idempotency[$idem] = $message->id;
        }

        return new EnqueueResult($message->id, false);
    }

    public function reserve(string $queue, string $ownerToken, DateTimeImmutable $now, DateTimeImmutable $leaseUntil, ?string $messageId = null): ?Lease
    {
        QueueNames::assertValid($queue);
        $nowMs = Timestamp::toMilliseconds($now);
        if (Timestamp::toMilliseconds($leaseUntil) <= $nowMs || preg_match('/\A[a-f0-9]{48}\z/D', $ownerToken) !== 1) {
            throw new QueueDriverException('Lease reservation parameters are invalid.');
        }
        $candidates = [];
        foreach ($this->records as $id => $record) {
            $envelope = $record['envelope'];
            if ($record['status'] !== 'ready' || $envelope->message->queue !== $queue
                || Timestamp::toMilliseconds($envelope->availableAt) > $nowMs || ($messageId !== null && $id !== $messageId)) {
                continue;
            }
            $candidates[] = $id;
        }
        usort($candidates, function (string $left, string $right): int {
            $a = $this->records[$left]['envelope'];
            $b = $this->records[$right]['envelope'];
            return ($b->message->priority <=> $a->message->priority)
                ?: (Timestamp::toMilliseconds($a->availableAt) <=> Timestamp::toMilliseconds($b->availableAt))
                ?: (Timestamp::toMilliseconds($a->createdAt) <=> Timestamp::toMilliseconds($b->createdAt))
                ?: strcmp($left, $right);
        });
        $id = $candidates[0] ?? null;
        if ($id === null) {
            return null;
        }
        $record = $this->records[$id];
        $reserved = $record['envelope']->reservedAt($now);
        $this->records[$id] = ['envelope' => $reserved, 'status' => 'leased', 'token' => $ownerToken,
            'expires' => Timestamp::toMilliseconds($leaseUntil), 'failure' => $record['failure']];

        return new Lease($reserved, $ownerToken, $leaseUntil);
    }

    public function acknowledge(Lease $lease, DateTimeImmutable $now): void
    {
        $record = $this->ownedRecord($lease, $now);
        $id = $lease->envelope->message->id;
        $fingerprint = IdempotencyKey::fingerprint($record['envelope']->message);
        if ($fingerprint !== null) {
            unset($this->idempotency[$record['envelope']->message->queue . ':' . $fingerprint]);
        }
        unset($this->records[$id]);
    }

    public function renew(Lease $lease, DateTimeImmutable $leaseUntil, DateTimeImmutable $now): Lease
    {
        $record = $this->ownedRecord($lease, $now);
        $untilMs = Timestamp::toMilliseconds($leaseUntil);
        if ($untilMs <= Timestamp::toMilliseconds($now)) {
            throw new QueueDriverException('A renewed lease must end after the current time.');
        }
        $record['expires'] = $untilMs;
        $this->records[$lease->envelope->message->id] = $record;

        return new Lease($lease->envelope, $lease->tokenForDriver(), $leaseUntil);
    }

    public function release(Lease $lease, DateTimeImmutable $availableAt, FailureRecord $failure, DateTimeImmutable $now): void
    {
        $record = $this->ownedRecord($lease, $now);
        $id = $lease->envelope->message->id;
        $this->records[$id] = ['envelope' => $record['envelope']->rescheduled($availableAt, $record['envelope']->attempt),
            'status' => 'ready', 'token' => null, 'expires' => null, 'failure' => $failure];
    }

    public function fail(Lease $lease, FailureRecord $failure, DateTimeImmutable $now): void
    {
        $record = $this->ownedRecord($lease, $now);
        $id = $lease->envelope->message->id;
        $this->records[$id] = ['envelope' => $record['envelope'], 'status' => 'failed', 'token' => null, 'expires' => null, 'failure' => $failure];
    }

    public function recoverExpired(DateTimeImmutable $now, int $maxAttempts): int
    {
        if ($maxAttempts < 1 || $maxAttempts > 100) {
            throw new QueueDriverException('Maximum attempts must be between 1 and 100.');
        }
        $nowMs = Timestamp::toMilliseconds($now);
        $recovered = 0;
        foreach ($this->records as $id => $record) {
            if ($record['status'] !== 'leased' || $record['expires'] === null || $record['expires'] > $nowMs) {
                continue;
            }
            $failure = new FailureRecord($record['envelope']->attempt, $now, LeaseExpiredException::class);
            $status = $record['envelope']->attempt >= $maxAttempts ? 'failed' : 'ready';
            $envelope = $status === 'ready' ? $record['envelope']->rescheduled($now, $record['envelope']->attempt) : $record['envelope'];
            $this->records[$id] = ['envelope' => $envelope, 'status' => $status, 'token' => null, 'expires' => null, 'failure' => $failure];
            $recovered++;
        }

        return $recovered;
    }

    public function listFailed(string $queue = 'default', int $limit = 100): array
    {
        QueueNames::assertValid($queue);
        if ($limit < 1 || $limit > 1_000) {
            throw new QueueDriverException('Failed message limit must be between 1 and 1000.');
        }
        $items = [];
        foreach ($this->records as $record) {
            if ($record['status'] === 'failed' && $record['envelope']->message->queue === $queue && $record['failure'] !== null) {
                $items[] = new FailedMessage($record['envelope'], $record['failure']);
            }
        }
        usort($items, static fn (FailedMessage $a, FailedMessage $b): int => Timestamp::toMilliseconds($b->failure->failedAt) <=> Timestamp::toMilliseconds($a->failure->failedAt));

        return array_slice($items, 0, $limit);
    }

    public function retryFailed(string $messageId, DateTimeImmutable $availableAt, string $queue = 'default'): bool
    {
        QueueNames::assertValid($queue);
        $record = $this->records[$messageId] ?? null;
        if ($record === null || $record['status'] !== 'failed' || $record['envelope']->message->queue !== $queue) {
            return false;
        }
        $this->records[$messageId] = ['envelope' => $record['envelope']->rescheduled($availableAt, 0),
            'status' => 'ready', 'token' => null, 'expires' => null, 'failure' => null];

        return true;
    }

    /** @return array{envelope: Envelope, status: string, token: ?string, expires: ?int, failure: ?FailureRecord} */
    private function ownedRecord(Lease $lease, DateTimeImmutable $now): array
    {
        $record = $this->records[$lease->envelope->message->id] ?? null;
        $nowMs = Timestamp::toMilliseconds($now);
        if ($record === null || $record['status'] !== 'leased' || $record['token'] !== $lease->tokenForDriver()
            || $record['expires'] === null || $record['expires'] <= $nowMs) {
            throw new LeaseOwnershipException('Lease is expired or no longer owned by this delivery.');
        }

        return $record;
    }
}
