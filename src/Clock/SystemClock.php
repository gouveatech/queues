<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Clock;

use DateTimeImmutable;
use DateTimeZone;
use GouveaTech\Queues\Contract\ClockInterface;

final class SystemClock implements ClockInterface
{
    public function now(): DateTimeImmutable
    {
        return new DateTimeImmutable('now', new DateTimeZone('UTC'));
    }
}
