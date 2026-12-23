<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use GouveaTech\Queues\Exception\InvalidMessageException;

final class QueueNames
{
    public static function assertValid(string $queue): void
    {
        if (preg_match('/\A[A-Za-z0-9][A-Za-z0-9._-]{0,62}\z/D', $queue) !== 1) {
            throw new InvalidMessageException('Queue name must use 1 to 63 safe ASCII characters.');
        }
    }
}
