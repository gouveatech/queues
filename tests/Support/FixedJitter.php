<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Tests\Support;

use GouveaTech\Queues\Contract\JitterSourceInterface;

final class FixedJitter implements JitterSourceInterface
{
    public function __construct(private readonly int $value = 0)
    {
    }

    public function offset(int $magnitude): int
    {
        return max(-$magnitude, min($magnitude, $this->value));
    }
}
