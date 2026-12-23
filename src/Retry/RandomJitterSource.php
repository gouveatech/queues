<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Retry;

use GouveaTech\Queues\Contract\JitterSourceInterface;

final class RandomJitterSource implements JitterSourceInterface
{
    public function offset(int $magnitude): int
    {
        if ($magnitude <= 0) {
            return 0;
        }

        return random_int(-$magnitude, $magnitude);
    }
}
