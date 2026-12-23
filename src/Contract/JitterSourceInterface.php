<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

interface JitterSourceInterface
{
    /** Return an integer between -$magnitude and +$magnitude, inclusive. */
    public function offset(int $magnitude): int;
}
