<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateTimeImmutable;
use DateTimeZone;
use GouveaTech\Queues\Exception\InvalidMessageException;

final class Timestamp
{
    public static function toMilliseconds(DateTimeImmutable $value): int
    {
        return ((int) $value->format('U') * 1_000) + (int) substr($value->format('u'), 0, 3);
    }

    public static function fromMilliseconds(int $value): DateTimeImmutable
    {
        if ($value < 0) {
            throw new InvalidMessageException('Message timestamps must be non-negative.');
        }
        $seconds = intdiv($value, 1_000);
        $microseconds = ($value % 1_000) * 1_000;

        return DateTimeImmutable::createFromFormat('U.u', sprintf('%d.%06d', $seconds, $microseconds), new DateTimeZone('UTC'))
            ?: throw new InvalidMessageException('Message timestamp is invalid.');
    }
}
