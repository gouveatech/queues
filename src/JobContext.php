<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use Closure;
use DateTimeImmutable;
use GouveaTech\Queues\Exception\QueueException;

final class JobContext
{
    /** @param (Closure(int): DateTimeImmutable)|null $leaseRenewer */
    public function __construct(public readonly Envelope $envelope, private readonly ?Closure $leaseRenewer = null)
    {
    }

    /**
     * Extend this delivery's lease by $seconds from now and return the new deadline. Long handlers call it
     * periodically; it throws LeaseOwnershipException once the lease was lost, and the handler should stop.
     */
    public function renewLease(int $seconds): DateTimeImmutable
    {
        if ($this->leaseRenewer === null) {
            throw new QueueException('This job context has no renewable lease.');
        }

        return ($this->leaseRenewer)($seconds);
    }

    public function messageId(): string
    {
        return $this->envelope->message->id;
    }

    public function queue(): string
    {
        return $this->envelope->message->queue;
    }

    public function attempt(): int
    {
        return $this->envelope->attempt;
    }

    public function tenant(): ?TenantIdentity
    {
        return $this->envelope->message->tenant;
    }

    public function createdAt(): DateTimeImmutable
    {
        return $this->envelope->createdAt;
    }

    /** @return array<string|int, mixed> */
    public function metadata(): array
    {
        return $this->envelope->message->metadata;
    }
}
