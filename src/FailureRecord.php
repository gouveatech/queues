<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

use DateTimeImmutable;
use GouveaTech\Queues\Exception\InvalidMessageException;

/** Safe failure metadata; exception messages and payloads are intentionally omitted. */
final class FailureRecord
{
    public readonly string $type;

    public function __construct(
        public readonly int $attempt,
        public readonly DateTimeImmutable $failedAt,
        string $type,
    ) {
        if ($attempt < 1 || preg_match('/\A[A-Za-z_][A-Za-z0-9_\\\\]{0,190}\z/D', $type) !== 1) {
            throw new InvalidMessageException('Failure metadata is invalid.');
        }
        $this->type = $type;
    }
}
