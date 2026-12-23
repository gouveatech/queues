<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

final class EnqueueResult
{
    public function __construct(public readonly string $messageId, public readonly bool $duplicate)
    {
    }
}
