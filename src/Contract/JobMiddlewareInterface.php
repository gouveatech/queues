<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

use Closure;
use GouveaTech\Queues\JobContext;

interface JobMiddlewareInterface
{
    /** @param Closure(): void $next */
    public function process(JobContext $context, Closure $next): void;
}
