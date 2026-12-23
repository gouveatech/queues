<?php

declare(strict_types=1);

namespace GouveaTech\Queues\Contract;

use GouveaTech\Queues\JobContext;

interface JobHandlerInterface
{
    /** @param array<string|int, mixed> $payload */
    public function handle(JobContext $context, array $payload): void;
}
