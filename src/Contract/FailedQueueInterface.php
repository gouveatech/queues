<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

use DateTimeImmutable;
use GouveaTech\Queues\FailedMessage;

interface FailedQueueInterface
{
    /** @return list<FailedMessage> */
    public function listFailed(string $queue = 'default', int $limit = 100): array;

    /** Requeue a dead-letter message and reset its attempt counter. */
    public function retryFailed(string $messageId, DateTimeImmutable $availableAt, string $queue = 'default'): bool;
}
