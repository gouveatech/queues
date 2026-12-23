<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateTimeImmutable;

final class ProcessingResult
{
    public function __construct(
        public readonly string $messageId,
        public readonly ProcessingStatus $status,
        public readonly int $attempt,
        public readonly ?DateTimeImmutable $retryAt = null,
        public readonly ?string $failureType = null,
    ) {
    }
}
