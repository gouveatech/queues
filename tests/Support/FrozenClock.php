<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Support;

use DateTimeImmutable;
use GouveaTech\Queues\Contract\ClockInterface;

final class FrozenClock implements ClockInterface
{
    public function __construct(private DateTimeImmutable $time)
    {
    }

    public function now(): DateTimeImmutable
    {
        return $this->time;
    }

    public function advance(string $interval): void
    {
        $this->time = $this->time->modify($interval);
    }
}
