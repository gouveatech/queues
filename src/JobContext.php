<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateTimeImmutable;

final class JobContext
{
    public function __construct(public readonly Envelope $envelope)
    {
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
