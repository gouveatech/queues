<?php

declare(strict_types=1);

namespace GouveaTech\Queues;

final class DispatchReceipt
{
    public function __construct(
        public readonly string $messageId,
        public readonly bool $duplicate,
        public readonly ?ProcessingResult $inlineResult = null,
    ) {
    }
}
