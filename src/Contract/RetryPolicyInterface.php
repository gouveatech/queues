<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

use DateTimeImmutable;
use Throwable;
use GouveaTech\Queues\Envelope;

interface RetryPolicyInterface
{
    public function maxAttempts(): int;

    /** Return null when the failure is terminal. */
    public function retryAt(Envelope $envelope, Throwable $failure, DateTimeImmutable $failedAt): ?DateTimeImmutable;
}
