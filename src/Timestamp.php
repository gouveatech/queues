<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateTimeImmutable;
use DateTimeZone;
use GouveaTech\Queues\Exception\InvalidMessageException;

/** Millisecond UTC timestamps stored by drivers, limited to 1970-01-01 .. 9999-12-31 so every stored value decodes. */
final class Timestamp
{
    public const MAX_MILLISECONDS = 253_402_300_799_999;

    public static function toMilliseconds(DateTimeImmutable $value): int
    {
        $milliseconds = ((int) $value->format('U') * 1_000) + (int) substr($value->format('u'), 0, 3);
        if ($milliseconds < 0 || $milliseconds > self::MAX_MILLISECONDS) {
            throw new InvalidMessageException('Queue timestamps must fall between 1970-01-01 and 9999-12-31 UTC.');
        }

        return $milliseconds;
    }

    public static function fromMilliseconds(int $value): DateTimeImmutable
    {
        if ($value < 0 || $value > self::MAX_MILLISECONDS) {
            throw new InvalidMessageException('Queue timestamps must fall between 1970-01-01 and 9999-12-31 UTC.');
        }
        $seconds = intdiv($value, 1_000);
        $microseconds = ($value % 1_000) * 1_000;

        return DateTimeImmutable::createFromFormat('U.u', sprintf('%d.%06d', $seconds, $microseconds), new DateTimeZone('UTC'))
            ?: throw new InvalidMessageException('Message timestamp is invalid.');
    }
}
