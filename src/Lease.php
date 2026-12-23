<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateTimeImmutable;
use GouveaTech\Queues\Exception\InvalidMessageException;
use GouveaTech\Queues\Exception\QueueException;

/** Opaque, short-lived ownership proof for one reserved delivery. */
final class Lease
{
    public function __construct(
        public readonly Envelope $envelope,
        private readonly string $ownerToken,
        public readonly DateTimeImmutable $expiresAt,
    ) {
        if (preg_match('/\A[a-f0-9]{48}\z/D', $ownerToken) !== 1) {
            throw new InvalidMessageException('Lease owner token is invalid.');
        }
    }

    /** The token is for driver calls only and must never be logged or serialized. */
    public function tokenForDriver(): string
    {
        return $this->ownerToken;
    }

    /** @return array<string, string> */
    public function __debugInfo(): array
    {
        return ['messageId' => $this->envelope->message->id, 'expiresAt' => $this->expiresAt->format(DATE_ATOM), 'ownerToken' => '[redacted]'];
    }

    /** @return never */
    public function __serialize(): array
    {
        throw new QueueException('Lease ownership tokens cannot be serialized.');
    }
}
