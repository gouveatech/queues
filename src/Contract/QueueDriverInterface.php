<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

use DateTimeImmutable;
use GouveaTech\Queues\DriverMode;
use GouveaTech\Queues\Envelope;
use GouveaTech\Queues\EnqueueResult;
use GouveaTech\Queues\FailureRecord;
use GouveaTech\Queues\Lease;

interface QueueDriverInterface extends FailedQueueInterface
{
    public function mode(): DriverMode;

    public function enqueue(Envelope $envelope): EnqueueResult;

    public function reserve(
        string $queue,
        string $ownerToken,
        DateTimeImmutable $now,
        DateTimeImmutable $leaseUntil,
        ?string $messageId = null,
    ): ?Lease;

    public function acknowledge(Lease $lease, DateTimeImmutable $now): void;

    /**
     * Extend a lease that is still owned and unexpired, so a handler that needs longer than the lease is not
     * delivered again while it runs. Throws LeaseOwnershipException when the lease expired or was recovered.
     */
    public function renew(Lease $lease, DateTimeImmutable $leaseUntil, DateTimeImmutable $now): Lease;

    public function release(Lease $lease, DateTimeImmutable $availableAt, FailureRecord $failure, DateTimeImmutable $now): void;

    public function fail(Lease $lease, FailureRecord $failure, DateTimeImmutable $now): void;

    /** Requeue expired leases, moving exhausted jobs to the dead-letter state. */
    public function recoverExpired(DateTimeImmutable $now, int $maxAttempts): int;
}
